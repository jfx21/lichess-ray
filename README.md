# Analiza zbioru Lichess Open Database przy użyciu Ray Framework

Potok przetwarzania rozproszonego dla partii szachowych z Lichess Open Database (pliki `.pgn.zst`, licencja CC0) zrealizowany w oparciu o framework Ray oraz zestaw benchmarków skalowania (E1–E8) uruchamianych natywnie, w Docker Compose i na klastrze HPC PLGrid (Ares/Helios).

## Architektura

1. **Import (`src/importer.py`)** – pobieranie archiwów `.pgn.zst`, weryfikacja SHA256, strumieniowa dekompresja `zstandard`, podział na shardy po N partii na granicach partii oraz generacja `manifest.json`.
2. **Transformacja (`src/parser.py`, `src/aggregators.py`, `src/pipeline.py`)** – przetwarzanie map-reduce na zadaniach `@ray.remote` z kontrolą przepływu (`ray.wait`), współdzieloną konfiguracją (`ray.put`) i wyborem strategii agregacji (driver, agregaty częściowe, idempotentny aktor, redukcja drzewiasta).
3. **Składowanie** – tabele cech partii w formacie Parquet (`pyarrow`), agregaty w JSON, logi pomiarów i metryk w CSV.
4. **Prezentacja (`notebooks/analysis_and_scaling.ipynb`)** – 6 zapytań analitycznych oraz wykresy $S(p)$, $E(p)$ i miary Karpa-Flatta.

## Struktura projektu

```text
lichess-ray/
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml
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

Wersja Pythona (3.11) oraz pakietu `ray[default]` musi być spójna między środowiskiem lokalnym, obrazem Docker i środowiskiem na klastrze PLGrid.

```bash
uv python pin 3.11
uv sync --extra analysis --extra dev
```

## Przygotowanie danych

Pliki źródłowe pochodzą z `https://database.lichess.org/` (zbiory miesięczne: `2013-01`, `2015-01`, `2016-01`, `2017-01`, `2018-01` oraz pakiet `2018-01`–`2018-06` dla testów wielowęzłowych).

Przykładowe przygotowanie shardów:

```bash
uv run python -m src.importer \
  --input data/raw/lichess_db_standard_rated_2016-01.pgn.zst \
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

### 2. Lokalnie w Docker Compose

Klaster składa się z kontenera `ray-head` (`--num-cpus=0`) oraz skalowalnej liczby replik `ray-worker` po 2 CPU.

```bash
docker compose build
docker compose up -d --scale ray-worker=4
```

Ray Dashboard jest dostępny pod adresem `http://localhost:8265`.

Uruchomienie eksperymentu wewnątrz klastra:

```bash
docker compose exec ray-head python experiments/run_benchmarks.py \
  --experiment E2 \
  --manifest /data/shards/2016-01/manifest.json \
  --output-dir /data/outputs/e2_docker_4w \
  --runs 3 \
  --warmup 1
```

Zatrzymanie klastra:

```bash
docker compose down
```

### 3. Klaster PLGrid (SLURM)

Jednorazowa konfiguracja środowiska w `$SCRATCH`:

```bash
./slurm/setup_env.sh
```

Zlecenie zadania obliczeniowego:

```bash
sbatch slurm/run_ray_plgrid.sbatch
```

Sprawdzenie zużycia zasobów po zakończeniu zadania:

```bash
sacct -j <JOB_ID> --format=JobID,NodeList,Elapsed,TotalCPU,MaxRSS,State
```

## Zestaw eksperymentów (E1–E8)

| ID | Zakres badania | Porównywane warianty |
| --- | --- | --- |
| E1 | Narzut i zysk z Raya | pojedynczy proces, `multiprocessing.Pool`, Ray natywnie |
| E2 | Skalowanie silne | 1–14 procesów natywnie, 1–6×2 CPU Docker, 1–4 węzły PLGrid |
| E3 | Skalowanie słabe i rozmiarem danych | `2013-01`–`2017-01`, pakiet `2018-01`–`2018-06` na PLGrid |
| E4 | Granularność zadań | 1 tys., 10 tys., 100 tys. partii na shard |
| E5 | Strategia wejścia | shardy na dysku vs strumień z drivera (`ray.put`) |
| E6 | Strategia agregacji | driver, agregaty częściowe, aktor, redukcja drzewiasta |
| E7 | Profil obciążenia | parser lekki (`re`) vs pełny (`python-chess`) |
| E8 | Pamięć i odporność na awarie | ograniczony object store (spilling), `docker kill` workera |

## Metryki i metodyka

* Każdy wariant poprzedzony jest 1 przebiegiem rozruchowym (`warm-up`) wyłączonym ze statystyk.
* Z min. 3 powtórzeń raportowana jest mediana oraz odchylenie standardowe (lub IQR).
* Obliczane miary skalowania: przyspieszenie $S(p) = T(1)/T(p)$, efektywność $E(p) = S(p)/p$ oraz miara Karpa-Flatta $e = (1/S - 1/p)/(1 - 1/p)$.
* Ślady wykonania zapisywane są przez `ray.timeline()`.
