"""
late_repeats_001.py

Purpose
    Find board positions at ply MIN_PLY (30) or later that occur in 2+
    different games, across many months of the classical extract
    (classical_YYYY-MM.zip in the "classical" release). Games are replayed
    from their PGN with python-chess. Designed for GitHub Actions (see
    late_repeats.yml), in two passes so that only small files move between
    jobs:

    Pass 1 (mode "hash", one job per month)
        Replay every game; for each game keep the 8-byte fingerprint of each
        position at ply >= MIN_PLY (each position once per game).
        Writes hashes_YYYY-MM.npy + hashes_YYYY-MM_stats.json.
    Find (mode "find", one job)
        Sort all months' fingerprints together; keep the ones that occur in
        MIN_GAMES+ games. Writes repeated.npy + find_stats.json.
    Pass 2 (mode "rows", one job per month)
        Replay again; write a row only for positions whose fingerprint is in
        repeated.npy. Writes rows_YYYY-MM.csv (month,game_id,ply,fen).
    Final (mode "final", one job)
        Combine all rows_*.csv and count by the real FEN (so a fingerprint
        clash can never produce a false repeat). Writes
        late_repeats_<first>_<last>.csv and late_repeats_<first>_<last>_stats.txt.

Output CSV (header row; sorted by game_count, highest first)
    fen         4-part FEN (placement, side to move, castling, en passant
                only when a capture is possible) - the Lichess form
    game_count  number of distinct games containing the position at ply >= MIN_PLY
    low_ply     earliest ply it was seen at
    high_ply    latest ply it was seen at
    game_ids    up to MAX_IDS Lichess game ids (lichess.org/<id>), separated
                by spaces, oldest month first

Game rules (same as pgn_fens_002.py, except the first saved ply)
    - Only games with at least MIN_GAME_PLIES (30) plies from the normal start.
    - Positions counted from ply MIN_PLY (30) onward.
    - A game stops (that position and the rest are not counted) at the first of:
        * either side has fewer than MIN_PIECES (4) pieces, pawns and king included;
        * the 50-move rule (half-move clock reaches 100);
        * ply MAX_PLY (200) has been counted.

Fingerprint
    First 8 bytes of blake2b(fen), as an unsigned 64-bit number. The same
    FEN gives the same fingerprint in every job.

Settings by environment variable (defaults in brackets)
    LR_MODE        hash | find | rows | final
    LR_PGN         the month's .pgn                    (hash, rows)
    LR_IN_DIR      folder with the previous step's files (find, final)
    LR_REPEATED    path of repeated.npy                (rows)
    LR_OUT_DIR     [lr_out]
    LR_MIN_PLY     [30]
    LR_MIN_GAMES   [2]
    LR_MAX_IDS     [100]
    LR_WORKERS     [number of CPU cores] processes replaying at once

Needs
    pip install chess numpy duckdb

Version history
    001  2026-12-13  First version.
"""

# =============================================================================
# SETTINGS (MIN_PLY, MIN_GAMES, MAX_IDS can be overridden as above)
# =============================================================================
MIN_GAME_PLIES = 30
MIN_PIECES = 4
FIFTY_MOVE_PLIES = 100
MAX_PLY = 200
TOP_N = 30
CHUNK_GAMES = 500       # games handed to a worker process at a time

# =============================================================================
# CODE
# =============================================================================
import glob
import hashlib
import io
import json
import os
import re
import sys
import time
from multiprocessing import Pool

import numpy as np

MIN_PLY = int(os.environ.get("LR_MIN_PLY") or 30)
MIN_GAMES = int(os.environ.get("LR_MIN_GAMES") or 2)
MAX_IDS = int(os.environ.get("LR_MAX_IDS") or 100)
WORKERS = int(os.environ.get("LR_WORKERS") or os.cpu_count() or 1)
OUT_DIR = os.environ.get("LR_OUT_DIR") or "lr_out"
RE_MONTH = re.compile(r"(\d{4}-\d{2})")
STAT_KEYS = ["games", "parse_errors", "skipped_setup", "skipped_short", "skipped_no_id",
             "games_used", "stop_pieces", "stop_fifty", "stop_max_ply", "stop_game_end", "pairs"]


def month_of(path):
    m = RE_MONTH.search(os.path.basename(path))
    return m.group(1) if m else "unknown"


def fingerprint(fen):
    return int.from_bytes(hashlib.blake2b(fen.encode("ascii"), digest_size=8).digest(), "big")


def game_texts(path):
    """The raw text of each game in a PGN file (a game starts at '[Event ')."""
    games, buf = [], []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("[Event ") and buf:
                games.append("".join(buf))
                buf = []
            buf.append(line)
    if buf and any(s.strip() for s in buf):
        games.append("".join(buf))
    return games


def replay(text):
    """Return (status, game_id, [(ply, fen), ...]) for one game.
    status is 'used' or the reason it was skipped, plus the stop reason."""
    import chess
    import chess.pgn
    try:
        game = chess.pgn.read_game(io.StringIO(text))
    except Exception:
        return "parse_errors", None, [], None
    if game is None or game.errors:
        return "parse_errors", None, [], None
    if "FEN" in game.headers or game.headers.get("SetUp") == "1":
        return "skipped_setup", None, [], None
    moves = list(game.mainline_moves())
    if len(moves) < MIN_GAME_PLIES:
        return "skipped_short", None, [], None
    site = game.headers.get("Site", "")
    gid = site.rstrip("/").rsplit("/", 1)[-1] if site else ""
    if not gid or gid == "?":
        return "skipped_no_id", None, [], None
    board = chess.Board()
    out, stop = [], "stop_game_end"
    for ply, move in enumerate(moves, start=1):
        board.push(move)
        if (chess.popcount(board.occupied_co[chess.WHITE]) < MIN_PIECES or
                chess.popcount(board.occupied_co[chess.BLACK]) < MIN_PIECES):
            stop = "stop_pieces"
            break
        if board.halfmove_clock >= FIFTY_MOVE_PLIES:
            stop = "stop_fifty"
            break
        if ply >= MIN_PLY:
            out.append((ply, board.epd()))
        if ply >= MAX_PLY:
            stop = "stop_max_ply"
            break
    return "used", gid, out, stop


# ---- worker functions (run in separate processes) --------------------------
_REPEATED = None


def _init_rows(repeated_path):
    global _REPEATED
    _REPEATED = set(np.load(repeated_path).tolist())


def _hash_chunk(texts):
    st = dict.fromkeys(STAT_KEYS, 0)
    fps = []
    for text in texts:
        st["games"] += 1
        status, gid, pos, stop = replay(text)
        st["games_used" if status == "used" else status] += 1
        if status != "used":
            continue
        st[stop] += 1
        per_game = {fingerprint(fen) for _, fen in pos}      # each position once per game
        fps.extend(per_game)
    st["pairs"] = len(fps)
    return np.array(fps, dtype=np.uint64), st


def _rows_chunk(texts):
    st = dict.fromkeys(STAT_KEYS, 0)
    rows = []
    for text in texts:
        st["games"] += 1
        status, gid, pos, stop = replay(text)
        st["games_used" if status == "used" else status] += 1
        if status != "used":
            continue
        st[stop] += 1
        for ply, fen in pos:
            if fingerprint(fen) in _REPEATED:
                rows.append((gid, ply, fen))
    st["pairs"] = len(rows)
    return rows, st


def add_stats(total, st):
    for k, v in st.items():
        total[k] = total.get(k, 0) + v


def chunks(seq, n):
    return [seq[i:i + n] for i in range(0, len(seq), n)]


# ---- modes -----------------------------------------------------------------
def mode_hash(pgn):
    start = time.time()
    month = month_of(pgn)
    texts = game_texts(pgn)
    print(f"{month}: {len(texts):,} games, {WORKERS} worker(s)", flush=True)
    total, parts = {}, []
    with Pool(WORKERS) as pool:
        for i, (fps, st) in enumerate(pool.imap(_hash_chunk, chunks(texts, CHUNK_GAMES)), start=1):
            parts.append(fps)
            add_stats(total, st)
            if i % 20 == 0:
                print(f"[{time.time() - start:7.1f} s] {total['games']:,} games", flush=True)
    fps = np.concatenate(parts) if parts else np.zeros(0, np.uint64)
    np.save(os.path.join(OUT_DIR, f"hashes_{month}.npy"), fps)
    total.update(month=month, seconds=round(time.time() - start, 1), min_ply=MIN_PLY)
    with open(os.path.join(OUT_DIR, f"hashes_{month}_stats.json"), "w") as f:
        json.dump(total, f, indent=1)
    print(json.dumps(total, indent=1))
    print(f"Total elapsed time: {total['seconds']} s")


def mode_find(in_dir):
    start = time.time()
    files = sorted(glob.glob(os.path.join(in_dir, "**", "hashes_*.npy"), recursive=True))
    if not files:
        sys.exit(f"no hashes_*.npy under {in_dir}")
    sizes = [np.load(f, mmap_mode="r").shape[0] for f in files]
    allfp = np.empty(sum(sizes), dtype=np.uint64)
    pos = 0
    for f, n in zip(files, sizes):
        allfp[pos:pos + n] = np.load(f)
        pos += n
    print(f"[{time.time() - start:6.1f} s] loaded {len(files)} months, {len(allfp):,} (position, game) pairs", flush=True)
    allfp.sort()
    print(f"[{time.time() - start:6.1f} s] sorted", flush=True)
    # the array is sorted, so equal fingerprints sit together: find where each run starts
    new = np.empty(len(allfp), dtype=bool)
    if len(allfp):
        new[0] = True
        np.not_equal(allfp[1:], allfp[:-1], out=new[1:])
    starts = np.flatnonzero(new)
    del new
    counts = np.diff(np.append(starts, len(allfp)))
    repeated = allfp[starts[counts >= MIN_GAMES]].copy()
    vals = starts                                      # only its length is used below
    del allfp
    np.save(os.path.join(OUT_DIR, "repeated.npy"), repeated)
    st = {"months": len(files), "pairs": int(sum(sizes)), "distinct": int(len(vals)),
          "repeated": int(len(repeated)), "min_games": MIN_GAMES, "min_ply": MIN_PLY,
          "seconds": round(time.time() - start, 1)}
    with open(os.path.join(OUT_DIR, "find_stats.json"), "w") as f:
        json.dump(st, f, indent=1)
    print(json.dumps(st, indent=1))


def mode_rows(pgn, repeated_path):
    start = time.time()
    if not os.path.isfile(repeated_path):
        sys.exit(f"repeated positions file not found: {repeated_path}")
    month = month_of(pgn)
    texts = game_texts(pgn)
    print(f"{month}: {len(texts):,} games, {WORKERS} worker(s)", flush=True)
    total = {}
    path = os.path.join(OUT_DIR, f"rows_{month}.csv")
    with open(path, "w", encoding="ascii", newline="") as out, \
            Pool(WORKERS, initializer=_init_rows, initargs=(repeated_path,)) as pool:
        out.write("month,game_id,ply,fen\n")
        for rows, st in pool.imap(_rows_chunk, chunks(texts, CHUNK_GAMES)):
            out.writelines(f"{month},{g},{p},{fen}\n" for g, p, fen in rows)
            add_stats(total, st)
    total.update(month=month, seconds=round(time.time() - start, 1))
    print(json.dumps(total, indent=1))
    print(f"Total elapsed time: {total['seconds']} s")


def mode_final(in_dir):
    import duckdb
    start = time.time()
    files = sorted(glob.glob(os.path.join(in_dir, "**", "rows_*.csv"), recursive=True))
    if not files:
        sys.exit(f"no rows_*.csv under {in_dir}")
    months = sorted(month_of(f) for f in files)
    tag = f"{months[0]}_{months[-1]}"
    out_csv = os.path.join(OUT_DIR, f"late_repeats_{tag}.csv")
    out_stats = os.path.join(OUT_DIR, f"late_repeats_{tag}_stats.txt")

    def load(pattern):
        found = sorted(glob.glob(os.path.join(in_dir, "**", pattern), recursive=True))
        return [json.load(open(p)) for p in found]

    hash_stats = load("hashes_*_stats.json")
    find_stats = (load("find_stats.json") or [{}])[0]

    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    file_list = "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    con.execute(f"""CREATE TABLE r AS SELECT * FROM read_csv({file_list}, header = true, delim = ',',
                    columns = {{'month': 'VARCHAR', 'game_id': 'VARCHAR', 'ply': 'SMALLINT',
                               'fen': 'VARCHAR'}})""")
    con.execute("""CREATE TABLE g AS
                   SELECT fen, game_id, min(month) AS month, min(ply) AS lo, max(ply) AS hi
                   FROM r GROUP BY fen, game_id""")
    con.execute(f"""CREATE TABLE p AS
                    SELECT fen, count(*) AS game_count, min(lo) AS low_ply, max(hi) AS high_ply,
                           array_to_string(list_slice(list(game_id ORDER BY month, game_id), 1, {MAX_IDS}), ' ')
                               AS game_ids
                    FROM g GROUP BY fen HAVING count(*) >= {MIN_GAMES}""")
    con.execute(f"""COPY (SELECT fen, game_count, low_ply, high_ply, game_ids FROM p
                          ORDER BY game_count DESC, fen)
                    TO '{out_csv}' (HEADER, DELIMITER ',')""")

    npos, rows = con.execute("SELECT count(*), coalesce(sum(game_count), 0) FROM p").fetchone()
    buckets = con.execute("""
        SELECT CASE WHEN game_count = 2 THEN '2' WHEN game_count = 3 THEN '3'
                    WHEN game_count < 8 THEN '4-7' WHEN game_count < 16 THEN '8-15'
                    WHEN game_count < 64 THEN '16-63' ELSE '64+' END AS b, count(*)
        FROM p GROUP BY b""").fetchall()
    order = ["2", "3", "4-7", "8-15", "16-63", "64+"]
    buckets.sort(key=lambda r: order.index(r[0]))
    plyb = con.execute("""
        SELECT CASE WHEN low_ply < 40 THEN '30-39' WHEN low_ply < 50 THEN '40-49'
                    WHEN low_ply < 60 THEN '50-59' WHEN low_ply < 80 THEN '60-79'
                    ELSE '80+' END AS b, count(*)
        FROM p GROUP BY b""").fetchall()
    porder = ["30-39", "40-49", "50-59", "60-79", "80+"]
    plyb.sort(key=lambda r: porder.index(r[0]) if r[0] in porder else 99)
    top = con.execute(f"""SELECT fen, game_count, low_ply, high_ply FROM p
                          ORDER BY game_count DESC, fen LIMIT {TOP_N}""").fetchall()

    def tot(key):
        return sum(s.get(key, 0) for s in hash_stats)

    lines = [
        f"late_repeats_001.py final  {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Months: {months[0]} .. {months[-1]}  ({len(files)} months in pass 2, "
        f"{len(hash_stats)} in pass 1)",
        f"Rules: games >= {MIN_GAME_PLIES} plies; positions at ply >= {MIN_PLY}; stop when a side has "
        f"< {MIN_PIECES} pieces, at the 50-move rule, or after ply {MAX_PLY}; "
        f"repeat = {MIN_GAMES}+ distinct games; up to {MAX_IDS} game ids listed",
        "",
        f"Games in the PGNs:          {tot('games'):,}",
        f"  parse errors:             {tot('parse_errors'):,}",
        f"  skipped (set-up start):   {tot('skipped_setup'):,}",
        f"  skipped (< {MIN_GAME_PLIES} plies):     {tot('skipped_short'):,}",
        f"  skipped (no game id):     {tot('skipped_no_id'):,}",
        f"  games used:               {tot('games_used'):,}",
        f"How used games ended (for this purpose):",
        f"  side under {MIN_PIECES} pieces:       {tot('stop_pieces'):,}",
        f"  50-move rule:             {tot('stop_fifty'):,}",
        f"  reached ply {MAX_PLY}:          {tot('stop_max_ply'):,}",
        f"  game ended first:         {tot('stop_game_end'):,}",
        "",
        f"(position, game) pairs at ply >= {MIN_PLY}: {find_stats.get('pairs', 0):,}",
        f"Distinct positions:         {find_stats.get('distinct', 0):,}",
        f"Positions in {MIN_GAMES}+ games:      {npos:,}   <- written to {os.path.basename(out_csv)}",
        "",
        "Repeated positions by number of games:",
    ]
    lines += [f"  {b:>6} games: {n:,}" for b, n in buckets]
    lines += ["", "Repeated positions by earliest ply:"]
    lines += [f"  ply {b:>6}: {n:,}" for b, n in plyb]
    lines += ["", f"Top {len(top)} (fen | games | low ply | high ply):"]
    lines += [f"  {i:2}. {r[0]} | {r[1]} | {r[2]} | {r[3]}" for i, r in enumerate(top, start=1)]
    slow = max((s.get("seconds", 0) for s in hash_stats), default=0)
    lines += ["", f"Slowest pass-1 month: {slow:,.1f} s   find: {find_stats.get('seconds', 0):,.1f} s   "
                  f"final: {time.time() - start:,.1f} s"]
    with open(out_stats, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    mode = os.environ.get("LR_MODE", "")
    if mode == "hash":
        mode_hash(os.environ["LR_PGN"])
    elif mode == "find":
        mode_find(os.environ["LR_IN_DIR"])
    elif mode == "rows":
        mode_rows(os.environ["LR_PGN"], os.environ["LR_REPEATED"])
    elif mode == "final":
        mode_final(os.environ["LR_IN_DIR"])
    else:
        sys.exit("set LR_MODE to hash, find, rows or final")


if __name__ == "__main__":
    main()
