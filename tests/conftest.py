import pytest
import ray


SAMPLE_PGN = """[Event "Rated Blitz game"]
[UTCDate "2016.01.01"]
[UTCTime "12:00:00"]
[WhiteElo "1520"]
[BlackElo "1480"]
[Result "1-0"]
[ECO "C20"]
[TimeControl "180+2"]
[Termination "Normal"]

1. e4 { [%clk 0:03:00] } 1... e5 { [%clk 0:03:00] } 2. Qh5 Nc6 3. Bc4 Nf6 4. Qxf7# 1-0

[Event "Rated Bullet game"]
[UTCDate "2016.01.01"]
[UTCTime "13:15:00"]
[WhiteElo "1850"]
[BlackElo "1810"]
[Result "0-1"]
[ECO "B20"]
[TimeControl "60+0"]
[Termination "Time forfeit"]

1. e4 c5 2. Nf3 d6 0-1

[Event "Rated Rapid game"]
[UTCDate "2016.01.01"]
[UTCTime "14:30:00"]
[WhiteElo "2010"]
[BlackElo "2030"]
[Result "1/2-1/2"]
[ECO "D00"]
[TimeControl "600+0"]
[Termination "Normal"]

1. d4 d5 2. c4 e6 1/2-1/2

[Event "Rated Classical game"]
[UTCDate "2016.01.01"]
[UTCTime "15:00:00"]
[WhiteElo "1650"]
[BlackElo "1610"]
[Result "1-0"]
[ECO "C50"]
[TimeControl "1800+0"]
[Termination "Normal"]

1. e4 e5 2. Nf3 Nc6 3. Bc4 Bc5 1-0

[Event "Rated Blitz game"]
[UTCDate "2016.01.01"]
[UTCTime "16:00:00"]
[WhiteTitle "BOT"]
[WhiteElo "2400"]
[BlackElo "2350"]
[Result "1-0"]
[ECO "C65"]
[TimeControl "180+0"]
[Termination "Normal"]

1. e4 e5 2. Nf3 Nc6 1-0

[Event "Rated Blitz game"]
[UTCDate "2016.01.01"]
[UTCTime "16:10:00"]
[WhiteElo "?"]
[BlackElo "1500"]
[Result "0-1"]
[ECO "A00"]
[TimeControl "180+0"]
[Termination "Normal"]

1. g4 d5 0-1

[Event "Rated Blitz game"]
[UTCDate "2016.01.01"]
[UTCTime "16:20:00"]
[WhiteElo "1500"]
[BlackElo "1500"]
[Result "*"]
[ECO "A00"]
[TimeControl "180+0"]
[Termination "Abandoned"]

1. e4 *
"""


@pytest.fixture(scope="session")
def sample_pgn() -> str:
    return SAMPLE_PGN


@pytest.fixture(scope="module")
def ray_cluster():
    if not ray.is_initialized():
        ray.init(num_cpus=2, include_dashboard=False, ignore_reinit_error=True)
    yield
    if ray.is_initialized():
        ray.shutdown()
