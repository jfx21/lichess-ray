# Analiza zbioru Lichess Open Database przy użyciu Ray Framework

Potok przetwarzania rozproszonego dla partii szachowych z Lichess Open Database (pliki `.pgn.zst`, licencja CC0) zrealizowany w oparciu o framework Ray oraz zestaw benchmarków skalowania (E1–E8) uruchamianych natywnie, w Podman / Docker Compose oraz na klastrze HPC PLGrid (Ares/Helios).

## Architektura

1. **Import (`src/importer.py`)** – pobieranie archiwów `.pgn.zst`, weryfikacja SHA256, strumieniowa dekompresja `zstandard`, podział na shardy po N partii na granicach partii oraz generacja przenośnego `manifest.json` (ścieżki shardów są rozwiązywane względem katalogu manifestu, więc te same dane działają lokalnie, pod `/data` w kontenerach i w `$SCRATCH` na klastrze HPC).
2. **Transformacja (`src/parser.py`, `src/aggregators.py`, `src/pipeline.py`)** – przetwarzanie map-reduce na zadaniach `@ray.remote` z kontrolą przepływu (`ray.wait`), współdzieloną konfiguracją (`ray.put`) i wyborem strategii agregacji (driver, agregaty częściowe, idempotentny aktor, redukcja drzewiasta).
3. **Składowanie** – tabele cech partii w formacie Parquet (`pyarrow`), agregaty w JSON, logi pomiarów i metryk w CSV oraz ślady `ray.timeline()`.
4. **Prezentacja (`notebooks/analysis_and_scaling.ipynb`)** – 6 zapytań analitycznych oraz wykresy $S(p)$, $E(p)$ i miary Karpa-Flatta.

## Struktura projektu

```text
lichess-ray/
├── pyproject.toml
├── Dockerfile.arm64
├── Dockerfile.amd64
├── docker-compose.yml
├── docker-compose.test.yml
├── config/
│   └── datasets.yaml
├── slurm/
│   ├── setup_env.sh
│   └── run_ray_plgrid.sbatch
├── src/
│   ├── __init__.py
│   ├── importer.py
│   ├── parser.py
│   ├── aggregators.py
│   ├── baselines.py
│   ├── pipeline.py
│   └── metrics.py
├── experiments/
│   └── run_benchmarks.py
├── notebooks/
│   └── analysis_and_scaling.ipynb
└── data/
    ├── raw/
    ├── shards/
    └── outputs/
```

## Wymagania i instalacja lokalna (`uv`)

Wersja Pythona (3.11) oraz pakietu `ray[default]==2.40.0` musi być spójna między środowiskiem lokalnym, obrazem kontenera i środowiskiem na klastrze PLGrid.

```bash
uv python pin 3.11
uv sync --extra analysis --extra dev
```

## Przygotowanie danych

Pliki źródłowe pochodzą z `https://database.lichess.org/` (zbiory miesięczne: `2013-01`, `2015-01`, `2016-01`, `2017-01`, `2018-01` oraz pakiet `2018-01`–`2018-06` dla testów wielowęzłowych).

Pobranie i podział zbioru na shardy:

```bash
uv run python -m src.importer \
  --month 2016-01 \
  --raw-dir data/raw \
  --output-dir data/shards/2016-01 \
  --games-per-shard 10000
```

## Uruchamianie

### 1. Lokalnie (natywnie)

```bash
uv run python experiments/run_benchmarks.py \
  --experiment E1 \
  --manifest data/shards/2016-01/manifest.json \
  --output-dir data/outputs/e1_native \
  --runs 3 \
  --warmup 1
```

### 2. Lokalnie w Podman / Docker Compose

Projekt udostępnia dwa obrazy wieloarchitekturowe:
- `Dockerfile.arm64` – natywny obraz dla Apple Silicon / Podman (domyślny w `docker-compose.yml`).
- `Dockerfile.amd64` – obraz dla hostów `x86_64` oraz eksportu do Apptainera.

Przed uruchomieniem w Podmanie na macOS upewnij się, że maszyna wirtualna ma odpowiednią ilość pamięci RAM (np. 6 GiB do lekkich testów lub 16–24 GiB do pełnych benchmarków) oraz że kontener może zapisywać do katalogu wyników:

```bash
mkdir -p data/outputs
chmod -R a+rwX data/outputs
```

Budowa natywnego obrazu `arm64` (bez emulacji QEMU) i uruchomienie klastra:

```bash
podman build --platform linux/arm64 -f Dockerfile.arm64 -t lichess-ray:arm64 .
podman compose up -d --scale ray-worker=4
podman compose exec ray-head ray status
```

Ray Dashboard jest dostępny pod adresem `http://localhost:8265`.

Uruchomienie eksperymentu wewnątrz klastra (zmienna `RAY_ADDRESS=auto` podpina driver do działającego `ray-head`):

```bash
podman compose exec -e RAY_ADDRESS=auto ray-head \
  python experiments/run_benchmarks.py \
    --experiment E2 \
    --label podman_4w \
    --workers 8 \
    --manifest /data/shards/2016-01/manifest.json \
    --output-dir /data/outputs/e2_podman_4w \
    --runs 3 \
    --warmup 1
```

Dla lekkich testów funkcjonalnych na maszynie z 16 GB RAM użyj nadpisania `docker-compose.test.yml` (ogranicza `shm_size`, object store do 256 MB oraz workery do 1 CPU / 1,5 GB RAM):

```bash
podman compose -f docker-compose.yml -f docker-compose.test.yml up -d --scale ray-worker=2
podman compose -f docker-compose.yml -f docker-compose.test.yml exec -e RAY_ADDRESS=auto ray-head \
  python experiments/run_benchmarks.py \
    --experiment E2 \
    --label podman_smoke \
    --workers 2 \
    --manifest /data/shards/2013-01/manifest.json \
    --output-dir /data/outputs/smoke_podman \
    --runs 1 \
    --warmup 0
```

Zatrzymanie klastra:

```bash
podman compose down
```

Budowa obrazu `x86_64` i eksport archiwum OCI (np. pod Apptainer):

```bash
podman build --platform linux/amd64 -f Dockerfile.amd64 -t lichess-ray:amd64 .
podman save --format oci-archive -o lichess-ray-amd64.tar lichess-ray:amd64
```

### 3. Klaster PLGrid (SLURM)
Utwórz katalog na logi SLURM oraz jednorazowo zbuduj środowisko wirtualne w `$SCRATCH`:

```bash
mkdir -p logs
chmod +x slurm/setup_env.sh
./slurm/setup_env.sh
```

3. Przygotuj dane w `$SCRATCH/lichess_data` (dla dużych miesięcy uruchom `src.importer` w ramach alokacji `srun`/`sbatch`, nie na węźle dostępowym):

```bash
source "${SCRATCH}/venvs/lichess-ray/bin/activate"
python -m src.importer \
  --month 2013-01 \
  --raw-dir "${SCRATCH}/lichess_data/raw" \
  --output-dir "${SCRATCH}/lichess_data/shards/2013-01" \
  --games-per-shard 10000
```

4. Szybki test weryfikacyjny na 1 węźle:

```bash
sbatch --nodes=1 --time=00:15:00 \
  --export="ALL,EXPERIMENT=E2,DATASET=2013-01,RUNS=1,WARMUP=0" \
  slurm/run_ray_plgrid.sbatch
```

5. Seria skalowania silnego (1, 2 i 4 węzły) ze wspólnym katalogiem wyników `summary.csv`:

```bash
SHARED_OUT="${SCRATCH}/lichess_outputs/e2_2018_01"
for n in 1 2 4; do
  sbatch --nodes="${n}" \
    --export="ALL,EXPERIMENT=E2,DATASET=2018-01,RUNS=3,WARMUP=1,OUT_DIR=${SHARED_OUT}" \
    slurm/run_ray_plgrid.sbatch
done
```

Najważniejsze zmienne sterujące przekazywane przez `--export`:
- `EXPERIMENT`, `DATASET`, `MODE`, `AGG`, `RUNS`, `WARMUP` – konfiguracja benchmarku.
- `OUT_DIR`, `DATA_DIR`, `MANIFEST` – ścieżki wyjścia i danych wejściowych w `$SCRATCH`.
- `DEDICATED_HEAD` – `0` (domyślnie: wszystkie węzły liczą, w tym węzeł `head`) lub `1` (dedykowany `head` z `--num-cpus=0`, przydatny przy alokacji $N+1$ węzłów).
- `MAX_IN_FLIGHT` – limit równoległych zadań w locie (domyślnie `2 * liczba_przydzielonych_CPU`).

Sprawdzenie zużycia zasobów po zakończeniu zadania:

```bash
sacct -j <JOB_ID> --format=JobID,NodeList,Elapsed,TotalCPU,MaxRSS,State
```

## Zestaw eksperymentów (E1–E8)

| ID | Zakres badania | Porównywane warianty |
| --- | --- | --- |
| E1 | Narzut i zysk z Raya | pojedynczy proces, `multiprocessing.Pool`, Ray natywnie |
| E2 | Skalowanie silne | 1–14 procesów natywnie, 1–6×2 CPU Podman/Docker, 1–4 węzły PLGrid |
| E3 | Skalowanie słabe i rozmiarem danych | `2013-01`–`2017-01`, pakiet `2018-01`–`2018-06` na PLGrid |
| E4 | Granularność zadań | 1 tys., 10 tys., 100 tys. partii na shard |
| E5 | Strategia wejścia | shardy na dysku vs strumień z drivera (`ray.put`) |
| E6 | Strategia agregacji | driver, agregaty częściowe, aktor, redukcja drzewiasta |
| E7 | Profil obciążenia | parser lekki (`re`) vs pełny (`python-chess`) |
| E8 | Pamięć i odporność na awarie | ograniczony object store (spilling), `podman kill` / `docker kill` workera |

## Metryki i metodyka

- Każdy wariant poprzedzony jest 1 przebiegiem rozruchowym (`warm-up`) wyłączonym ze statystyk.
- Z min. 3 powtórzeń raportowana jest mediana oraz odchylenie standardowe (lub IQR).
- Obliczane miary skalowania: przyspieszenie $S(p) = T(1)/T(p)$, efektywność $E(p) = S(p)/p$ oraz miara Karpa-Flatta $e = (1/S - 1/p)/(1 - 1/p)$.
- Ślady wykonania zapisywane są przez `ray.timeline()`.
