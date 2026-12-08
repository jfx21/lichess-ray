import pytest

from src.parser import (
    classify_time_control,
    elo_bucket,
    parse_pgn_text_heavy,
    parse_pgn_text_light,
)


@pytest.mark.parametrize(
    ("tc", "expected"),
    [
        ("15+0", "ultrabullet"),
        ("29+0", "ultrabullet"),
        ("30+0", "bullet"),
        ("60+0", "bullet"),
        ("120+1", "bullet"),
        ("180+0", "blitz"),
        ("180+2", "blitz"),
        ("300+3", "blitz"),
        ("600+0", "rapid"),
        ("900+10", "rapid"),
        ("1800+0", "classical"),
        ("-", "correspondence"),
        ("", "correspondence"),
        ("invalid", "unknown"),
    ],
)
def test_classify_time_control(tc: str, expected: str) -> None:
    assert classify_time_control(tc) == expected


@pytest.mark.parametrize(
    ("elo", "expected"),
    [
        (950, 800),
        (1000, 1000),
        (1599, 1400),
        (1600, 1600),
        (2020, 2000),
    ],
)
def test_elo_bucket(elo: int, expected: int) -> None:
    assert elo_bucket(elo) == expected


def test_light_and_heavy_parsers_match(sample_pgn: str) -> None:
    agg_light, table_light = parse_pgn_text_light(sample_pgn)
    agg_heavy, table_heavy = parse_pgn_text_heavy(sample_pgn)

    assert agg_light == agg_heavy
    assert table_light.num_rows == 4
    assert table_heavy.num_rows == 4
    assert table_light.to_pylist() == table_heavy.to_pylist()


def test_filtering_and_terminations(sample_pgn: str) -> None:
    agg, table = parse_pgn_text_light(sample_pgn)
    rows = table.to_pylist()

    assert len(rows) == 4
    assert [r["termination"] for r in rows] == [
        "checkmate",
        "timeout",
        "draw",
        "resignation",
    ]
    assert [r["plies"] for r in rows] == [7, 4, 4, 6]
    assert [r["speed"] for r in rows] == ["blitz", "bullet", "rapid", "classical"]
    assert agg["terminations"][("blitz", "checkmate")] == 1
    assert agg["terminations"][("bullet", "timeout")] == 1
    assert agg["terminations"][("rapid", "draw")] == 1
    assert agg["terminations"][("classical", "resignation")] == 1
