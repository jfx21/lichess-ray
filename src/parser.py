from collections import defaultdict
import io
import re
from typing import Any
import chess.pgn
import pyarrow as pa

HEADER_RE = re.compile(r'^\[(\w+)\s+"(.*)"\]$')
MOVE_NUM_RE = re.compile(r"\d+\.")
SAN_TOKEN_RE = re.compile(r"(?:[KQRBN]?[a-h]?[1-8]?x?[a-h][1-8](?:=[QRBN])?|O-O(?:-O)?)[+#]?")
VALID_RESULTS = {"1-0", "0-1", "1/2-1/2"}


def classify_time_control(tc: str) -> str:
    if not tc or tc == "-":
        return "correspondence"
    parts = tc.split("+")
    if len(parts) != 2:
        return "unknown"
    try:
        base = int(parts[0])
        inc = int(parts[1])
    except ValueError:
        return "unknown"
    estimated = base + 40 * inc
    if estimated < 29:
        return "ultrabullet"
    if estimated < 180:
        return "bullet"
    if estimated < 480:
        return "blitz"
    if estimated < 1500:
        return "rapid"
    return "classical"


def elo_bucket(elo: int, step: int = 200) -> int:
    return (elo // step) * step


def normalize_termination(term: str, result: str, has_mate: bool) -> str:
    if term == "Time forfeit":
        return "timeout"
    if term == "Normal":
        if result == "1/2-1/2":
            return "draw"
        return "checkmate" if has_mate else "resignation"
    return "other"


def extract_game_record(headers: dict[str, str], plies: int, has_mate: bool) -> dict[str, Any] | None:
    if headers.get("WhiteTitle") == "BOT" or headers.get("BlackTitle") == "BOT":
        return None
    result = headers.get("Result", "")
    if result not in VALID_RESULTS:
        return None
    term = headers.get("Termination", "")
    if term not in {"Normal", "Time forfeit"}:
        return None
    try:
        w_elo = int(headers.get("WhiteElo", ""))
        b_elo = int(headers.get("BlackElo", ""))
    except ValueError:
        return None

    speed = classify_time_control(headers.get("TimeControl", ""))
    if speed == "unknown":
        return None

    avg_elo = (w_elo + b_elo) // 2
    utc_time = headers.get("UTCTime", "00:00:00")
    hour = int(utc_time[:2]) if len(utc_time) >= 2 and utc_time[:2].isdigit() else -1

    return {
        "utc_date": headers.get("UTCDate", ""),
        "utc_hour": hour,
        "white_elo": w_elo,
        "black_elo": b_elo,
        "elo_diff": w_elo - b_elo,
        "elo_bucket": elo_bucket(avg_elo),
        "speed": speed,
        "result": result,
        "eco": headers.get("ECO", "Unknown"),
        "termination": normalize_termination(term, result, has_mate),
        "plies": plies,
    }


def accumulate_record(agg: dict[str, dict], rec: dict[str, Any]) -> None:
    res_key = (rec["speed"], rec["elo_bucket"], rec["result"])
    agg["results"][res_key] += 1

    eco_key = (rec["elo_bucket"], rec["eco"], rec["result"])
    agg["openings"][eco_key] += 1

    term_key = (rec["speed"], rec["termination"])
    agg["terminations"][term_key] += 1


def empty_aggregates() -> dict[str, dict]:
    return {
        "results": defaultdict(int),
        "openings": defaultdict(int),
        "terminations": defaultdict(int),
    }


def finalize_aggregates(agg: dict[str, dict]) -> dict[str, dict]:
    return {k: dict(v) for k, v in agg.items()}


def parse_pgn_text_light(text: str) -> tuple[dict[str, dict], pa.Table]:
    agg = empty_aggregates()
    rows: list[dict[str, Any]] = []
    headers: dict[str, str] = {}
    movetext_parts: list[str] = []
    in_moves = False

    def flush():
        if not headers:
            return
        moves_str = " ".join(movetext_parts)
        cleaned = re.sub(r"\{[^}]*\}", "", moves_str)
        plies = len(SAN_TOKEN_RE.findall(cleaned))
        has_mate = "#" in cleaned
        rec = extract_game_record(headers, plies, has_mate)
        if rec is not None:
            accumulate_record(agg, rec)
            rows.append(rec)

    for line in text.splitlines():
        if line.startswith("["):
            if in_moves:
                flush()
                headers = {}
                movetext_parts = []
                in_moves = False
            m = HEADER_RE.match(line)
            if m:
                headers[m.group(1)] = m.group(2)
        elif line.strip():
            in_moves = True
            movetext_parts.append(line.strip())

    flush()
    table = pa.Table.from_pylist(rows) if rows else pa.table({})
    return finalize_aggregates(agg), table


def parse_pgn_text_heavy(text: str) -> tuple[dict[str, dict], pa.Table]:
    agg = empty_aggregates()
    rows: list[dict[str, Any]] = []
    stream = io.StringIO(text)

    while True:
        game = chess.pgn.read_game(stream)
        if game is None:
            break
        headers = dict(game.headers)
        board = game.board()
        plies = 0
        for move in game.mainline_moves():
            board.push(move)
            plies += 1
        rec = extract_game_record(headers, plies, board.is_checkmate())
        if rec is not None:
            accumulate_record(agg, rec)
            rows.append(rec)

    table = pa.Table.from_pylist(rows) if rows else pa.table({})
    return finalize_aggregates(agg), table
