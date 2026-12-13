"""
similar_boards_001.py

Purpose
    Test run: find board positions that are SIMILAR (not identical) within one
    month of the classical extract (classical_YYYY-MM.zip), to discover common
    board themes. Designed for GitHub Actions (see similar_boards.yml); also
    runs on any PC.

Which positions take part
    - Games with at least MIN_GAME_PLIES (30) plies from the normal start.
    - Positions at ply MIN_PLY (30) or later.
    - A game stops at the first of: either side has fewer than MIN_PIECES (6)
      pieces (pawns and king included), the 50-move rule, or ply MAX_PLY (200).
    - Only positions where the two sides' piece counts differ by at most
      MAX_SIDE_DIFF (1) are kept (the game itself carries on).
    - Identical positions are merged first (same 4-part FEN); each distinct
      position is compared once and keeps its game count.
    - A match is ignored if it occurs only in the seed's own game(s): within
      one game, the position a couple of plies later is nearly always
      "similar", which is not a theme shared across games.

Similar means ALL of
    1. Same material: the same side to move and, for each side, the same
       number of queens, rooks, bishops, knights and pawns.
    2. Pieces: at least PIECE_PCT (80%) of the pieces stand on the same
       squares (same piece, same colour, same square), out of the total number
       of pieces on the board (equal in both, because the material is equal).
    3. Attack pairs: at least ATTACK_PCT (80%) of the attack pairs are the same.
       An attack pair is (square of a piece, occupied square it attacks), so
       it covers attacks on enemy pieces AND defences of own pieces. No
       x-rays; pins are ignored (raw attacks). Shared pairs are divided by the
       larger of the two positions' pair counts.
    (Stockfish scores come in a later step.)

Seeds
    Comparing every position with every other position is the "explosion",
    so this test searches from a sample: all eligible positions from
    SEED_PCT (1%) of the games, chosen by a fixed hash of the game id (the
    same games every run). Each seed is compared against EVERY position of
    the month in its material group, so a common theme is found in full from
    any one of its seeds.

Modes (environment variable SB_MODE)
    prep   SB_PGN=<month .pgn>  -> sb_prep/prep_YYYY-MM.npz + fens + stats
           Replays the month once, merges identical positions, sorts them by
           material group, picks the seeds.
    part   SB_PREP_DIR=<prep folder> SB_PART=k SB_PARTS=N
           -> similar_seeds_YYYY-MM_partKKofNN.csv, similar_pairs_..._partKKofNN.csv
           Searches from seeds number k, k+N, k+2N, ...
    join   SB_IN_DIR=<folder with part files + prep stats>
           -> similar_seeds_YYYY-MM.csv, similar_pairs_YYYY-MM.csv,
              similar_YYYY-MM_stats.txt

Output CSVs
    similar_seeds   one row per seed, sorted by similar_positions (highest first):
        seed_fen, seed_games, seed_game_id, seed_ply, group_size,
        piece_candidates (passed test 2, not counting own-game positions),
        similar_positions (passed 2 and 3),
        similar_occurrences (game count summed over the similar positions)
    similar_pairs   up to MAX_LIST rows per seed (best matches first):
        seed_fen, match_fen, piece_pct, attack_pct, match_games,
        match_game_id, match_ply
    game ids are Lichess ids (lichess.org/<id>); one example game is given
    per position, with the ply it occurred at there.

Settings by environment variable (defaults in brackets)
    SB_SEED_PCT [1]  SB_PIECE_PCT [80]  SB_ATTACK_PCT [80]  SB_MIN_PLY [30]
    SB_MIN_PIECES [6]  SB_MAX_SIDE_DIFF [1]  SB_MAX_LIST [100]
    SB_WORKERS [CPU cores]  SB_OUT_DIR [sb_out]

Needs
    pip install chess numpy

Version history
    001  2026-12-13  First version.
"""

# =============================================================================
# SETTINGS (most can be overridden by the environment variables above)
# =============================================================================
MIN_GAME_PLIES = 30
FIFTY_MOVE_PLIES = 100
MAX_PLY = 200
CHUNK_GAMES = 500
TOP_N = 30

# =============================================================================
# CODE
# =============================================================================
import glob
import gzip
import hashlib
import io
import json
import math
import os
import re
import sys
import time
from functools import lru_cache
from multiprocessing import Pool

import numpy as np

SEED_PCT = float(os.environ.get("SB_SEED_PCT") or 1)
PIECE_PCT = float(os.environ.get("SB_PIECE_PCT") or 80)
ATTACK_PCT = float(os.environ.get("SB_ATTACK_PCT") or 80)
MIN_PLY = int(os.environ.get("SB_MIN_PLY") or 30)
MIN_PIECES = int(os.environ.get("SB_MIN_PIECES") or 6)
MAX_SIDE_DIFF = int(os.environ.get("SB_MAX_SIDE_DIFF") or 1)
MAX_LIST = int(os.environ.get("SB_MAX_LIST") or 100)
WORKERS = int(os.environ.get("SB_WORKERS") or os.cpu_count() or 1)
OUT_DIR = os.environ.get("SB_OUT_DIR") or "sb_out"
RE_MONTH = re.compile(r"(\d{4}-\d{2})")


def month_of(path):
    m = RE_MONTH.search(os.path.basename(path))
    return m.group(1) if m else "unknown"


def game_texts(path):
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


def is_seed_game(gid):
    h = int.from_bytes(hashlib.blake2b(gid.encode(), digest_size=8).digest(), "big")
    return (h % 1_000_000) < SEED_PCT * 10_000


# ---- prep -------------------------------------------------------------------
def _prep_chunk(texts):
    import chess
    import chess.pgn
    st = {"games": 0, "parse_errors": 0, "skipped_setup": 0, "skipped_short": 0,
          "skipped_no_id": 0, "games_used": 0, "positions": 0}
    out = []          # (gid, ply, epd, board_bytes, material_key)
    for text in texts:
        st["games"] += 1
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
        st["games_used"] += 1
        board = chess.Board()
        for ply, move in enumerate(moves, start=1):
            board.push(move)
            w = chess.popcount(board.occupied_co[chess.WHITE])
            b = chess.popcount(board.occupied_co[chess.BLACK])
            if w < MIN_PIECES or b < MIN_PIECES or board.halfmove_clock >= FIFTY_MOVE_PLIES:
                break
            if ply >= MIN_PLY and abs(w - b) <= MAX_SIDE_DIFF:
                arr = bytearray(64)
                for sq, pc in board.piece_map().items():
                    arr[sq] = pc.piece_type + (0 if pc.color else 6)     # 1-6 white, 7-12 black
                key = (int(board.turn),) + tuple(
                    chess.popcount(board.pieces_mask(t, c))
                    for c in (chess.WHITE, chess.BLACK)
                    for t in (chess.PAWN, chess.KNIGHT, chess.BISHOP, chess.ROOK, chess.QUEEN))
                out.append((gid, ply, board.epd(), bytes(arr), key))
                st["positions"] += 1
            if ply >= MAX_PLY:
                break
    return out, st


def mode_prep(pgn):
    start = time.time()
    month = month_of(pgn)
    texts = game_texts(pgn)
    print(f"{month}: {len(texts):,} games, {WORKERS} worker(s)", flush=True)
    index = {}                      # epd -> position number
    fens, boards, keys, games, ex_gid, ex_ply, seed_flag = [], [], [], [], [], [], []
    pos_games = []                  # position number -> list of game numbers it occurs in
    game_no = {}                    # Lichess id -> game number
    seed_games = set()
    total = {}
    chunks = [texts[i:i + CHUNK_GAMES] for i in range(0, len(texts), CHUNK_GAMES)]
    with Pool(WORKERS) as pool:
        for n, (rows, st) in enumerate(pool.imap(_prep_chunk, chunks), start=1):
            for k, v in st.items():
                total[k] = total.get(k, 0) + v
            for gid, ply, epd, arr, key in rows:
                gno = game_no.setdefault(gid, len(game_no))
                seed = is_seed_game(gid)
                if seed:
                    seed_games.add(gid)
                i = index.get(epd)
                if i is None:
                    i = index[epd] = len(fens)
                    fens.append(epd)
                    boards.append(arr)
                    keys.append(key)
                    games.append(0)
                    ex_gid.append(gid)
                    ex_ply.append(ply)
                    seed_flag.append(False)
                    pos_games.append([])
                if not pos_games[i] or pos_games[i][-1] != gno:
                    pos_games[i].append(gno)
                    games[i] += 1
                if seed:
                    seed_flag[i] = True
            if n % 20 == 0:
                print(f"[{time.time() - start:7.1f} s] {total['games']:,} games, "
                      f"{len(fens):,} distinct positions", flush=True)
    del index, game_no

    # material groups, then sort everything by group so each group is one slice
    group_of_key = {}
    gid_arr = np.array([group_of_key.setdefault(k, len(group_of_key)) for k in keys], np.int32)
    order = np.argsort(gid_arr, kind="stable")
    n = len(fens)
    board_arr = np.frombuffer(b"".join(boards), np.uint8).reshape(n, 64)[order]
    gid_sorted = gid_arr[order]
    starts = np.flatnonzero(np.r_[True, gid_sorted[1:] != gid_sorted[:-1]]) if n else np.zeros(0, int)
    ends = np.r_[starts[1:], n]
    group_start = np.repeat(starts, ends - starts).astype(np.int64)
    group_end = np.repeat(ends, ends - starts).astype(np.int64)
    pieces = (board_arr != 0).sum(axis=1).astype(np.int16)
    pg_len = np.array([len(pos_games[i]) for i in order], np.int64)
    pg_ptr = np.r_[0, np.cumsum(pg_len)].astype(np.int64)
    pg_games = np.fromiter((g for i in order for g in pos_games[i]), np.int32, count=int(pg_ptr[-1]))

    os.makedirs(OUT_DIR, exist_ok=True)
    np.savez_compressed(
        os.path.join(OUT_DIR, f"prep_{month}.npz"),
        boards=board_arr, group_start=group_start, group_end=group_end, pieces=pieces,
        games=np.array(games, np.int32)[order], ex_ply=np.array(ex_ply, np.int16)[order],
        seed=np.array(seed_flag, bool)[order], pg_ptr=pg_ptr, pg_games=pg_games)
    with gzip.open(os.path.join(OUT_DIR, f"prep_{month}_text.txt.gz"), "wt", encoding="ascii") as f:
        for i in order:
            f.write(f"{fens[i]}\t{ex_gid[i]}\n")

    sizes = ends - starts
    total.update(month=month, distinct_positions=int(n), material_groups=int(len(starts)),
                 largest_groups=sorted(map(int, sizes), reverse=True)[:20],
                 seed_games=len(seed_games), seed_positions=int(np.sum(seed_flag)),
                 seed_pct=SEED_PCT, prep_seconds=round(time.time() - start, 1))
    with open(os.path.join(OUT_DIR, f"prep_{month}_stats.json"), "w") as f:
        json.dump(total, f, indent=1)
    print(json.dumps(total, indent=1))
    print(f"Total elapsed time: {total['prep_seconds']} s")


# ---- part -------------------------------------------------------------------
P = {}          # loaded prep data, shared with worker processes (fork)


def load_prep(prep_dir):
    npz = glob.glob(os.path.join(prep_dir, "**", "prep_*.npz"), recursive=True)
    txt = glob.glob(os.path.join(prep_dir, "**", "prep_*_text.txt.gz"), recursive=True)
    if not npz or not txt:
        sys.exit(f"prep files not found under {prep_dir}")
    d = np.load(npz[0])
    for k in d.files:
        P[k] = d[k]
    fens, gids = [], []
    with gzip.open(txt[0], "rt", encoding="ascii") as f:
        for line in f:
            a, b = line.rstrip("\n").split("\t")
            fens.append(a)
            gids.append(b)
    P["fens"], P["gids"], P["month"] = fens, gids, month_of(npz[0])


@lru_cache(maxsize=300_000)
def attack_pairs(i):
    import chess
    board = chess.Board(P["fens"][i])
    occ = board.occupied
    pairs = set()
    for sq in chess.scan_forward(occ):
        for t in chess.scan_forward(board.attacks_mask(sq) & occ):
            pairs.add(sq * 64 + t)
    return frozenset(pairs)


def search(i):
    """Compare seed i with every position in its material group."""
    s, e = int(P["group_start"][i]), int(P["group_end"][i])
    seed_board = P["boards"][i]
    n_pieces = int(P["pieces"][i])
    need = math.ceil(n_pieces * PIECE_PCT / 100 - 1e-9)
    same = ((P["boards"][s:e] == seed_board) & (seed_board != 0)).sum(axis=1)
    cand = np.flatnonzero(same >= need) + s
    cand = cand[cand != i]
    ptr, pg = P["pg_ptr"], P["pg_games"]
    own = set(pg[ptr[i]:ptr[i + 1]].tolist())
    a = attack_pairs(i)
    matches = []
    own_skipped = 0
    for j in cand.tolist():
        if own.issuperset(pg[ptr[j]:ptr[j + 1]].tolist()):
            own_skipped += 1
            continue
        b = attack_pairs(j)
        big = max(len(a), len(b))
        apct = 100.0 * len(a & b) / big if big else 100.0
        if apct >= ATTACK_PCT - 1e-9:
            matches.append((j, 100.0 * int(same[j - s]) / n_pieces, apct))
    return i, e - s, len(cand) - own_skipped, matches


def mode_part(prep_dir, part, parts):
    start = time.time()
    load_prep(prep_dir)
    month = P["month"]
    seeds = np.flatnonzero(P["seed"])
    mine = seeds[part - 1::parts].tolist()
    print(f"{month}: {len(P['fens']):,} positions, {len(seeds):,} seeds, this part {len(mine):,}, "
          f"{WORKERS} worker(s)", flush=True)
    tag = f"{month}_part{part:02d}of{parts:02d}"
    os.makedirs(OUT_DIR, exist_ok=True)
    fens, gids, games, ply = P["fens"], P["gids"], P["games"], P["ex_ply"]
    with open(os.path.join(OUT_DIR, f"similar_seeds_{tag}.csv"), "w", encoding="ascii", newline="") as fs, \
            open(os.path.join(OUT_DIR, f"similar_pairs_{tag}.csv"), "w", encoding="ascii", newline="") as fp, \
            Pool(WORKERS) as pool:
        fs.write("seed_fen,seed_games,seed_game_id,seed_ply,group_size,piece_candidates,"
                 "similar_positions,similar_occurrences\n")
        fp.write("seed_fen,match_fen,piece_pct,attack_pct,match_games,match_game_id,match_ply\n")
        for n, (i, gsize, ncand, matches) in enumerate(pool.imap_unordered(search, mine, chunksize=20), 1):
            occ = sum(int(games[j]) for j, _, _ in matches)
            fs.write(f"{fens[i]},{games[i]},{gids[i]},{ply[i]},{gsize},{ncand},{len(matches)},{occ}\n")
            matches.sort(key=lambda m: (-(m[1] + m[2]), -int(games[m[0]])))
            for j, ppct, apct in matches[:MAX_LIST]:
                fp.write(f"{fens[i]},{fens[j]},{ppct:.1f},{apct:.1f},{games[j]},{gids[j]},{ply[j]}\n")
            if n % 500 == 0:
                print(f"[{time.time() - start:7.1f} s] {n:,} of {len(mine):,} seeds", flush=True)
    st = {"month": month, "part": part, "parts": parts, "seeds": len(mine),
          "seconds": round(time.time() - start, 1)}
    with open(os.path.join(OUT_DIR, f"similar_part_{tag}_stats.json"), "w") as f:
        json.dump(st, f)
    print(json.dumps(st))
    print(f"Total elapsed time: {st['seconds']} s")


# ---- join -------------------------------------------------------------------
def mode_join(in_dir):
    start = time.time()
    seed_files = sorted(glob.glob(os.path.join(in_dir, "**", "similar_seeds_*_part*.csv"), recursive=True))
    pair_files = sorted(glob.glob(os.path.join(in_dir, "**", "similar_pairs_*_part*.csv"), recursive=True))
    part_stats = [json.load(open(p)) for p in
                  sorted(glob.glob(os.path.join(in_dir, "**", "similar_part_*_stats.json"), recursive=True))]
    prep_stats = [json.load(open(p)) for p in
                  glob.glob(os.path.join(in_dir, "**", "prep_*_stats.json"), recursive=True)]
    if not seed_files:
        sys.exit(f"no part files under {in_dir}")
    month = month_of(seed_files[0])
    expected = part_stats[0]["parts"] if part_stats else len(seed_files)
    prep = prep_stats[0] if prep_stats else {}
    os.makedirs(OUT_DIR, exist_ok=True)

    header, rows = None, []
    for p in seed_files:
        with open(p, encoding="ascii") as f:
            header = f.readline()
            for line in f:
                parts_ = line.rstrip("\n").split(",")
                rows.append((int(parts_[6]), int(parts_[7]), line))
    rows.sort(key=lambda r: (-r[0], -r[1], r[2]))
    with open(os.path.join(OUT_DIR, f"similar_seeds_{month}.csv"), "w", encoding="ascii", newline="") as f:
        f.write(header)
        f.writelines(r[2] for r in rows)

    npairs = 0
    with open(os.path.join(OUT_DIR, f"similar_pairs_{month}.csv"), "w", encoding="ascii", newline="") as out:
        for k, p in enumerate(pair_files):
            with open(p, encoding="ascii") as f:
                h = f.readline()
                if k == 0:
                    out.write(h)
                for line in f:
                    out.write(line)
                    npairs += 1

    counts = [r[0] for r in rows]
    bands = [("0", 0, 0), ("1-9", 1, 9), ("10-99", 10, 99), ("100-999", 100, 999), ("1000+", 1000, 10**12)]
    lines = [
        f"similar_boards_001.py join  {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Month: {month}   part files: {len(seed_files)} of {expected}"
        + ("" if len(seed_files) == expected else "   <- SOME PARTS MISSING"),
        f"Rules: ply >= {MIN_PLY}; stop when a side has < {MIN_PIECES} pieces, at the 50-move rule, "
        f"or after ply {MAX_PLY}; side piece counts differ by <= {MAX_SIDE_DIFF}; same material and "
        f"side to move; >= {PIECE_PCT:g}% pieces on the same squares; >= {ATTACK_PCT:g}% same attack pairs",
        "",
        f"Games in the PGN:          {prep.get('games', 0):,}",
        f"  games used:              {prep.get('games_used', 0):,}",
        f"Eligible positions:        {prep.get('positions', 0):,}",
        f"Distinct positions:        {prep.get('distinct_positions', 0):,}",
        f"Material groups:           {prep.get('material_groups', 0):,}",
        f"  largest 20 groups:       {', '.join(f'{x:,}' for x in prep.get('largest_groups', []))}",
        f"Seed games ({prep.get('seed_pct', SEED_PCT):g}%):         {prep.get('seed_games', 0):,}",
        f"Seed positions (distinct): {len(rows):,}",
        f"Similar pairs listed:      {npairs:,} (up to {MAX_LIST} per seed)",
        "",
        "Seeds by number of similar positions found:",
    ]
    for name, lo, hi in bands:
        lines.append(f"  {name:>8}: {sum(1 for c in counts if lo <= c <= hi):,}")
    lines += ["", f"Top {TOP_N} seeds (seed fen | similar positions | occurrences | group size | seed games):"]
    for k, (c, occ, line) in enumerate(rows[:TOP_N], start=1):
        f_ = line.rstrip("\n").split(",")
        lines.append(f"  {k:2}. {f_[0]} | {c:,} | {occ:,} | {int(f_[4]):,} | {f_[1]}")
    slow = max((s["seconds"] for s in part_stats), default=0)
    lines += ["", f"Prep: {prep.get('prep_seconds', 0):,.1f} s   slowest part: {slow:,.1f} s   "
                  f"join: {time.time() - start:,.1f} s"]
    with open(os.path.join(OUT_DIR, f"similar_{month}_stats.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)


def main():
    mode = os.environ.get("SB_MODE", "")
    os.makedirs(OUT_DIR, exist_ok=True)
    if mode == "prep":
        mode_prep(os.environ["SB_PGN"])
    elif mode == "part":
        part, parts = int(os.environ.get("SB_PART") or 1), int(os.environ.get("SB_PARTS") or 1)
        if not 1 <= part <= parts:
            sys.exit("SB_PART must be between 1 and SB_PARTS")
        mode_part(os.environ["SB_PREP_DIR"], part, parts)
    elif mode == "join":
        mode_join(os.environ["SB_IN_DIR"])
    else:
        sys.exit("set SB_MODE to prep, part or join")


if __name__ == "__main__":
    main()
