import hashlib
import io
import json
from pathlib import Path
import zstandard as zstd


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
