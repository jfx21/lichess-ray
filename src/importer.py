import hashlib
import io
import json
from pathlib import Path
import zstandard as zstd
import argparse
import requests
import yaml


def verify_sha256(file_path: Path, expected_hash: str) -> bool:
    digest = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest().lower() == expected_hash.lower()


def shard_pgn_zst(
    zst_path: Path,
    output_dir: Path,
    games_per_shard: int,
) -> Path:
    output_dir.mkdir(parents=True, exist_ok=True)
    dctx = zstd.ZstdDecompressor()
    manifest = {
        "source": str(zst_path),
        "games_per_shard": games_per_shard,
        "shards": [],
    }

    shard_idx = 0
    games_in_shard = 0
    in_movetext = False
    out_file = None
    shard_path = None

    def open_next_shard():
        nonlocal shard_idx, games_in_shard, out_file, shard_path
        if out_file is not None:
            out_file.close()
            manifest["shards"].append(
                {
                    "shard_id": shard_path.stem,
                    "path": str(shard_path),
                    "games": games_in_shard,
                    "bytes": shard_path.stat().st_size,
                }
            )
        shard_path = output_dir / f"shard_{shard_idx:05d}.pgn"
        out_file = shard_path.open("w", encoding="utf-8", buffering=4 * 1024 * 1024)
        shard_idx += 1
        games_in_shard = 0

    open_next_shard()

    with zst_path.open("rb") as raw_in:
        with dctx.stream_reader(raw_in) as reader:
            text_stream = io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
            for line in text_stream:
                if line.startswith("[Event ") and in_movetext:
                    games_in_shard += 1
                    in_movetext = False
                    if games_in_shard >= games_per_shard:
                        open_next_shard()
                elif not line.startswith("[") and line.strip():
                    in_movetext = True
                out_file.write(line)

    if in_movetext:
        games_in_shard += 1

    if out_file is not None:
        out_file.close()
        if games_in_shard > 0:
            manifest["shards"].append(
                {
                    "shard_id": shard_path.stem,
                    "path": str(shard_path),
                    "games": games_in_shard,
                    "bytes": shard_path.stat().st_size,
                }
            )
        else:
            shard_path.unlink(missing_ok=True)

    manifest_path = output_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest_path


def fetch_sha256sums(url: str) -> dict[str, str]:
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    sums: dict[str, str] = {}
    for line in resp.text.splitlines():
        parts = line.strip().split()
        if len(parts) == 2:
            digest, filename = parts
            sums[filename.lstrip("*")] = digest.lower()
    return sums


def download_file(url: str, dest_path: Path) -> Path:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_suffix(dest_path.suffix + ".part")
    with requests.get(url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        with tmp_path.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=8 * 1024 * 1024):
                if chunk:
                    f.write(chunk)
    tmp_path.replace(dest_path)
    return dest_path


def download_and_verify_month(
    month: str,
    config_path: Path,
    raw_dir: Path,
) -> Path:
    cfg = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if month not in cfg["datasets"]:
        raise ValueError(f"Nieznany miesiąc w konfiguracji: {month}")

    filename = cfg["datasets"][month]["filename"]
    file_url = f"{cfg['base_url'].rstrip('/')}/{filename}"
    dest_path = raw_dir / filename
    sums = fetch_sha256sums(cfg["sha256sums_url"])
    expected_hash = sums.get(filename)

    if not dest_path.exists():
        download_file(file_url, dest_path)

    if expected_hash and not verify_sha256(dest_path, expected_hash):
        dest_path.unlink(missing_ok=True)
        raise ValueError(f"Niezgodna suma SHA256 dla pliku {filename}")

    return dest_path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="")
    parser.add_argument("--config", default="config/datasets.yaml")
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--input", default="")
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--games-per-shard", type=int, default=10000)
    args = parser.parse_args()

    if args.input:
        zst_path = Path(args.input)
    elif args.month:
        zst_path = download_and_verify_month(
            month=args.month,
            config_path=Path(args.config),
            raw_dir=Path(args.raw_dir),
        )
    else:
        raise ValueError("Podaj --month lub --input")

    manifest_path = shard_pgn_zst(
        zst_path=zst_path,
        output_dir=Path(args.output_dir),
        games_per_shard=args.games_per_shard,
    )
    print(f"Manifest zapisany: {manifest_path}")


if __name__ == "__main__":
    main()