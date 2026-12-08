import hashlib
import json
from pathlib import Path
import zstandard as zstd

from src.importer import shard_pgn_zst, verify_sha256


def test_verify_sha256(tmp_path: Path) -> None:
    payload = b"lichess-test-payload"
    file_path = tmp_path / "sample.bin"
    file_path.write_bytes(payload)

    expected = hashlib.sha256(payload).hexdigest()
    assert verify_sha256(file_path, expected) is True
    assert verify_sha256(file_path, "0" * 64) is False


def test_shard_pgn_zst_splits_on_game_boundaries(tmp_path: Path, sample_pgn: str) -> None:
    zst_path = tmp_path / "sample.pgn.zst"
    cctx = zstd.ZstdCompressor()
    zst_path.write_bytes(cctx.compress(sample_pgn.encode("utf-8")))

    shards_dir = tmp_path / "shards"
    manifest_path = shard_pgn_zst(zst_path, shards_dir, games_per_shard=3)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert manifest["games_per_shard"] == 3
    assert len(manifest["shards"]) == 3
    assert [s["games"] for s in manifest["shards"]] == [3, 3, 1]

    reconstructed = ""
    for shard in manifest["shards"]:
        content = Path(shard["path"]).read_text(encoding="utf-8")
        assert content.startswith("[Event ")
        reconstructed += content

    assert reconstructed.count("[Event ") == 7
