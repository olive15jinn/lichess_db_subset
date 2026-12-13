"""
pgn_fens_002.py

Purpose
    Turn the games of one month's classical extract (classical_YYYY-MM.zip
    from the "classical" release) into one row per position:
        game_id, moves_hash, ply, fen
    so repeated positions across games can be counted. Designed for GitHub
    Actions (see pgn_fens.yml): many PART jobs replay games at the same time,
    then one JOIN job combines their files and counts repeats. Also runs on
    any PC.

Columns
    game_id     Lichess game id from the Site header (lichess.org/abcd1234 ->
                abcd1234). Unique per game.
    moves_hash  8-byte hash (blake2b) of the game's moves as UCI text
                ("e2e4 e7e5 g1f3 ..."), stored as a signed 64-bit number.
                Identical move sequences get the same hash, so duplicate
                games share it. Not unique per game.
    ply         half-move number of the position (ply 12 = after Black's
                6th move).
    fen         4-part FEN: placement, side to move, castling, en passant
                (en passant only when a capture is actually possible) - the
                form Lichess uses, with no move counters.

Rules
    - Only games with at least MIN_GAME_PLIES (30) plies, from the normal
      start position (games with a SetUp/FEN header are skipped).
    - Positions are saved from ply FIRST_PLY (12) onward.
    - A game is stopped (that position and the rest are not saved) at the
      first of:
        * either side has fewer than MIN_PIECES (4) pieces, pawns and king
          included;
        * the 50-move rule: 100 plies with no capture or pawn move
          (half-move clock reaches 100);
        * ply MAX_PLY (200) has been saved.

Modes (environment variables)
    PART mode:  PF_PGN=<file.pgn> PF_PART=k PF_PARTS=N [PF_OUT_DIR=pf_out]
        Game number i (1-based, in file order) is handled by part
        ((i - 1) mod N) + 1, so the work splits evenly without cutting the
        file. Writes <out>/fens_<YYYY-MM>_partKKofNN.csv and a
        matching _stats.json.
    JOIN mode:  PF_JOIN_DIR=<folder with the part files> [PF_OUT_DIR=pf_out]
        Combines all part files into <out>/fens_<YYYY-MM>.csv (sorted by
        fen, then game_id, ply) and writes fens_<YYYY-MM>_stats.txt: games,
        rows, distinct positions, positions in 2+ games, duplicate move
        sequences, and the top 30 positions by number of distinct games.

Needs
    pip install chess duckdb

Files are CSV with a header row: game_id,moves_hash,ply,fen
(FENs contain spaces but no commas, so no quoting is needed.)

Version history
    001  2026-12-13  First version (Parquet output).
    002  2026-12-13  CSV instead of Parquet, for the part files and the joined file.
"""

# =============================================================================
# SETTINGS
# =============================================================================
MIN_GAME_PLIES = 30     # skip games shorter than this
FIRST_PLY = 12          # save positions from this ply onward
MIN_PIECES = 4          # stop a game when either side has fewer than this (pawns, king included)
FIFTY_MOVE_PLIES = 100  # stop when the half-move clock reaches this (50-move rule)
MAX_PLY = 200           # stop after this ply
TOP_N = 30              # positions listed in the join stats
PROGRESS_EVERY = 5_000  # progress line every N own games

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

RE_MONTH = re.compile(r"(\d{4}-\d{2})")


def month_of(path):
    m = RE_MONTH.search(os.path.basename(path))
    return m.group(1) if m else "unknown"


def iter_game_texts(path):
    """Yield the raw text of each game in a PGN file. A game starts at a line
    beginning with '[Event '."""
    buf = []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("[Event ") and buf:
                yield "".join(buf)
                buf = []
            buf.append(line)
    if buf and any(s.strip() for s in buf):
        yield "".join(buf)


def moves_hash(ucis):
    digest = hashlib.blake2b(" ".join(ucis).encode("ascii"), digest_size=8).digest()
    return int.from_bytes(digest, "big", signed=True)


def run_part(pgn_path, part, parts, out_dir):
    import chess
    import chess.pgn

    start = time.time()
    month = month_of(pgn_path)
    tag = f"{month}_part{part:02d}of{parts:02d}"
    os.makedirs(out_dir, exist_ok=True)

    ids, hashes, plies, fens = [], [], [], []
    st = {"month": month, "part": part, "parts": parts, "games_in_file": 0,
          "own_games": 0, "parse_errors": 0, "skipped_setup": 0, "skipped_short": 0,
          "skipped_no_id": 0, "games_used": 0, "rows": 0,
          "stop_pieces": 0, "stop_fifty": 0, "stop_max_ply": 0, "stop_game_end": 0}

    for i, text in enumerate(iter_game_texts(pgn_path), start=1):
        st["games_in_file"] = i
        if (i - 1) % parts != part - 1:
            continue
        st["own_games"] += 1
        if st["own_games"] % PROGRESS_EVERY == 0:
            el = time.time() - start
            print(f"[{el:7.1f} s] part {part}/{parts}: {st['own_games']:,} games, "
                  f"{st['rows']:,} rows ({st['own_games'] / el:,.0f} games/s)", flush=True)
        try:
            game = chess.pgn.read_game(io.StringIO(text))
        except Exception:
            st["parse_errors"] += 1
            continue
        if game is None or game.errors:
            st["parse_errors"] += 1
            continue
        if "FEN" in game.headers or game.headers.get("SetUp") == "1":
            st["skipped_setup"] += 1
            continue
        moves = list(game.mainline_moves())
        if len(moves) < MIN_GAME_PLIES:
            st["skipped_short"] += 1
            continue
        site = game.headers.get("Site", "")
        gid = site.rstrip("/").rsplit("/", 1)[-1] if site else ""
        if not gid or gid == "?":
            st["skipped_no_id"] += 1
            continue

        h = moves_hash([m.uci() for m in moves])
        board = chess.Board()
        stop = "stop_game_end"
        for ply, move in enumerate(moves, start=1):
            board.push(move)
            if (chess.popcount(board.occupied_co[chess.WHITE]) < MIN_PIECES or
                    chess.popcount(board.occupied_co[chess.BLACK]) < MIN_PIECES):
                stop = "stop_pieces"
                break
            if board.halfmove_clock >= FIFTY_MOVE_PLIES:
                stop = "stop_fifty"
                break
            if ply >= FIRST_PLY:
                ids.append(gid)
                hashes.append(h)
                plies.append(ply)
                fens.append(board.epd())   # 4 parts; en passant only if legal
            if ply >= MAX_PLY:
                stop = "stop_max_ply"
                break
        st[stop] += 1
        st["games_used"] += 1
        st["rows"] = len(ids)

    with open(os.path.join(out_dir, f"fens_{tag}.csv"), "w", encoding="ascii", newline="") as f:
        f.write("game_id,moves_hash,ply,fen\n")
        f.writelines(f"{g},{h},{p},{e}\n" for g, h, p, e in zip(ids, hashes, plies, fens))
    st["seconds"] = round(time.time() - start, 1)
    with open(os.path.join(out_dir, f"fens_{tag}_stats.json"), "w") as f:
        json.dump(st, f, indent=1)
    print(json.dumps(st, indent=1), flush=True)
    print(f"Total elapsed time: {st['seconds']} s", flush=True)


def run_join(join_dir, out_dir):
    import duckdb

    start = time.time()
    files = sorted(glob.glob(os.path.join(join_dir, "**", "fens_*_part*of*.csv"), recursive=True))
    stats_files = sorted(glob.glob(os.path.join(join_dir, "**", "fens_*_part*of*_stats.json"), recursive=True))
    if not files:
        sys.exit(f"no part files found under {join_dir}")
    parts = [json.load(open(p)) for p in stats_files]
    month = parts[0]["month"] if parts else month_of(files[0])
    expected = parts[0]["parts"] if parts else len(files)
    os.makedirs(out_dir, exist_ok=True)
    out_csv = os.path.join(out_dir, f"fens_{month}.csv")
    out_stats = os.path.join(out_dir, f"fens_{month}_stats.txt")

    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false")
    file_list = "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    con.execute(f"""CREATE TABLE f AS SELECT * FROM read_csv({file_list}, header = true, delim = ',',
                    columns = {{'game_id': 'VARCHAR', 'moves_hash': 'BIGINT',
                               'ply': 'SMALLINT', 'fen': 'VARCHAR'}})""")
    con.execute(f"""COPY (SELECT * FROM f ORDER BY fen, game_id, ply)
                    TO '{out_csv}' (HEADER, DELIMITER ',')""")

    rows, games, distinct = con.execute(
        "SELECT count(*), count(DISTINCT game_id), count(DISTINCT fen) FROM f").fetchone()
    con.execute("""CREATE TABLE pos AS
                   SELECT fen, count(DISTINCT game_id) AS games, min(ply) AS min_ply,
                          max(ply) AS max_ply
                   FROM f GROUP BY fen""")
    buckets = con.execute("""
        SELECT CASE WHEN games = 1 THEN '1' WHEN games = 2 THEN '2' WHEN games = 3 THEN '3'
                    WHEN games < 8 THEN '4-7' WHEN games < 16 THEN '8-15'
                    WHEN games < 64 THEN '16-63' ELSE '64+' END AS b, count(*)
        FROM pos GROUP BY b""").fetchall()
    order = ["1", "2", "3", "4-7", "8-15", "16-63", "64+"]
    buckets.sort(key=lambda r: order.index(r[0]))
    multi = con.execute("SELECT count(*) FROM pos WHERE games >= 2").fetchone()[0]
    dup_seq, dup_games = con.execute("""
        SELECT count(*), coalesce(sum(n), 0) FROM (
            SELECT moves_hash, count(DISTINCT game_id) AS n FROM f
            GROUP BY moves_hash HAVING count(DISTINCT game_id) >= 2)""").fetchone()
    top = con.execute(f"""SELECT fen, games, min_ply, max_ply FROM pos
                          ORDER BY games DESC, fen LIMIT {TOP_N}""").fetchall()

    def total(key):
        return sum(p.get(key, 0) for p in parts)

    lines = [
        f"pgn_fens_002.py join  {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Month: {month}   part files: {len(files)} of {expected}"
        + ("" if len(files) == expected else "   <- SOME PARTS MISSING"),
        f"Rules: games >= {MIN_GAME_PLIES} plies; save ply >= {FIRST_PLY}; stop when a side has "
        f"< {MIN_PIECES} pieces, at the 50-move rule, or after ply {MAX_PLY}",
        "",
        f"Games in the PGN:          {max((p['games_in_file'] for p in parts), default=0):,}",
        f"  parse errors:            {total('parse_errors'):,}",
        f"  skipped (set-up start):  {total('skipped_setup'):,}",
        f"  skipped (< {MIN_GAME_PLIES} plies):    {total('skipped_short'):,}",
        f"  skipped (no game id):    {total('skipped_no_id'):,}",
        f"  games used:              {total('games_used'):,}",
        f"How used games ended (for this purpose):",
        f"  side under {MIN_PIECES} pieces:      {total('stop_pieces'):,}",
        f"  50-move rule:            {total('stop_fifty'):,}",
        f"  reached ply {MAX_PLY}:         {total('stop_max_ply'):,}",
        f"  game ended first:        {total('stop_game_end'):,}",
        "",
        f"Rows (game, ply, fen):     {rows:,}",
        f"Games with rows:           {games:,}",
        f"Distinct positions:        {distinct:,}",
        f"Positions in 2+ games:     {multi:,}",
        f"Duplicate move sequences:  {dup_seq:,} (covering {dup_games:,} games)",
        "",
        "Positions by number of distinct games:",
    ]
    lines += [f"  {b:>6} games: {n:,}" for b, n in buckets]
    lines += ["", f"Top {len(top)} positions (fen | games | min ply | max ply):"]
    lines += [f"  {i:2}. {r[0]} | {r[1]} | {r[2]} | {r[3]}" for i, r in enumerate(top, start=1)]
    slowest = max((p["seconds"] for p in parts), default=0)
    lines += ["", f"Slowest part: {slowest:,.1f} s   join: {time.time() - start:,.1f} s"]

    with open(out_stats, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)


def main():
    out_dir = os.environ.get("PF_OUT_DIR") or "pf_out"
    if os.environ.get("PF_JOIN_DIR"):
        run_join(os.environ["PF_JOIN_DIR"], out_dir)
        return
    pgn = os.environ.get("PF_PGN")
    if not pgn:
        sys.exit("set PF_PGN (part mode) or PF_JOIN_DIR (join mode)")
    part = int(os.environ.get("PF_PART") or 1)
    parts = int(os.environ.get("PF_PARTS") or 1)
    if not 1 <= part <= parts:
        sys.exit("PF_PART must be between 1 and PF_PARTS")
    run_part(pgn, part, parts, out_dir)


if __name__ == "__main__":
    main()
