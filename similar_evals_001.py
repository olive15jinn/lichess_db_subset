"""
similar_evals_001.py

Purpose
    Add Stockfish scores to a similar-boards result (similar_YYYY-MM.zip made
    by similar_boards_001.py) and mark which similar pairs also have similar
    scores. Designed for GitHub Actions (see similar_evals.yml); also runs on
    any PC that has Stockfish.

Steps
    part   Read similar_pairs_YYYY-MM.csv, take the distinct positions (seed and
           match FENs), keep this part's share (every N-th in sorted order),
           score each with Stockfish, write evals_YYYY-MM_partKKofNN.csv.
    join   Combine the part files with the pairs and seeds CSVs and write
           similar_eval_pairs_YYYY-MM.csv, similar_eval_seeds_YYYY-MM.csv and
           similar_eval_YYYY-MM_stats.txt.

Stockfish settings
    - Fixed depth SE_DEPTH (16 plies = about 8 moves by each side, nominal:
      Stockfish prunes weak lines and follows forcing lines further).
    - Safety cap SE_MAX_NODES (5,000,000): a position that hasn't finished its
      depth by then stops early; the depth actually reached is recorded, so
      those cases can be excluded.
    - One thread per engine, hash cleared before every position (a new game
      for each), so the same position always gets the same score.

Scores
    Centipawns (1/100 pawn) from WHITE's point of view, like Lichess: +35 =
    White better by 0.35 pawns. A forced mate is given as mate in N instead
    (positive = White mates, negative = Black mates).

Similar score (column eval_similar = yes/no)
    yes if both positions have ordinary scores within SE_CP_DIFF (50)
    centipawns of each other, or both are forced mates for the same side.
    A mate against an ordinary score = no.

Output
    similar_eval_pairs   every column of similar_pairs, plus:
        seed_cp, seed_mate, match_cp, match_mate, cp_diff, eval_similar
    similar_eval_seeds   every column of similar_seeds, plus:
        seed_cp, seed_mate, eval_similar_positions (similar positions whose
        score is also similar), sorted by eval_similar_positions
    evals (inside the stats run) per position:
        fen, cp, mate, depth, seldepth, nodes, capped

Settings by environment variable (defaults in brackets)
    SE_MODE         part | join
    SE_IN_DIR       folder holding the unzipped similar_YYYY-MM files
    SE_PARTS_DIR    folder holding the evals part files (join)
    SE_PART, SE_PARTS
    SE_STOCKFISH    path of the Stockfish program [stockfish]
    SE_DEPTH [16]   SE_MAX_NODES [5000000]   SE_CP_DIFF [50]
    SE_WORKERS [CPU cores]   SE_OUT_DIR [se_out]

Needs
    pip install chess    (and a Stockfish program)

Version history
    001  2026-12-13  First version.
"""

import csv
import glob
import json
import os
import re
import sys
import time
from multiprocessing import Pool

DEPTH = int(os.environ.get("SE_DEPTH") or 16)
MAX_NODES = int(os.environ.get("SE_MAX_NODES") or 5_000_000)
CP_DIFF = int(os.environ.get("SE_CP_DIFF") or 50)
WORKERS = int(os.environ.get("SE_WORKERS") or os.cpu_count() or 1)
STOCKFISH = os.environ.get("SE_STOCKFISH") or "stockfish"
OUT_DIR = os.environ.get("SE_OUT_DIR") or "se_out"
TOP_N = 30
RE_MONTH = re.compile(r"(\d{4}-\d{2})")


def month_of(path):
    m = RE_MONTH.search(os.path.basename(path))
    return m.group(1) if m else "unknown"


def find_one(folder, pattern):
    hits = sorted(glob.glob(os.path.join(folder, "**", pattern), recursive=True))
    if not hits:
        sys.exit(f"{pattern} not found under {folder}")
    return hits[0]


# ---- part -------------------------------------------------------------------
_ENGINE = None


def _start_engine():
    global _ENGINE
    import chess.engine
    _ENGINE = chess.engine.SimpleEngine.popen_uci(STOCKFISH)
    _ENGINE.configure({"Threads": 1, "Hash": 64})


def _score(fen):
    import chess
    import chess.engine
    board = chess.Board(fen)
    info = _ENGINE.analyse(board, chess.engine.Limit(depth=DEPTH, nodes=MAX_NODES), game=fen)
    score = info["score"].white()
    cp = score.score() if not score.is_mate() else None
    mate = score.mate() if score.is_mate() else None
    depth = int(info.get("depth", 0))
    return (fen, cp, mate, depth, int(info.get("seldepth", 0)), int(info.get("nodes", 0)),
            depth < DEPTH)


def mode_part(in_dir, part, parts):
    start = time.time()
    pairs = find_one(in_dir, "similar_pairs_*.csv")
    month = month_of(pairs)
    fens = set()
    with open(pairs, newline="", encoding="ascii") as f:
        for row in csv.DictReader(f):
            fens.add(row["seed_fen"])
            fens.add(row["match_fen"])
    allfens = sorted(fens)
    mine = allfens[part - 1::parts]
    print(f"{month}: {len(allfens):,} distinct positions, this part {len(mine):,}, "
          f"depth {DEPTH}, cap {MAX_NODES:,} nodes, {WORKERS} engine(s)", flush=True)
    import chess.engine
    eng = chess.engine.SimpleEngine.popen_uci(STOCKFISH)
    engine_name = eng.id.get("name", "unknown")
    eng.quit()
    print(f"engine: {engine_name}", flush=True)
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, f"evals_{month}_part{part:02d}of{parts:02d}.csv")
    done = capped = 0
    with open(path, "w", newline="", encoding="ascii") as out, \
            Pool(WORKERS, initializer=_start_engine) as pool:
        out.write("fen,cp,mate,depth,seldepth,nodes,capped\n")
        for fen, cp, mate, depth, seld, nodes, cap in pool.imap_unordered(_score, mine, chunksize=8):
            out.write(f"{fen},{'' if cp is None else cp},{'' if mate is None else mate},"
                      f"{depth},{seld},{nodes},{'yes' if cap else 'no'}\n")
            done += 1
            capped += cap
            if done % 1000 == 0:
                el = time.time() - start
                print(f"[{el:7.1f} s] {done:,} of {len(mine):,} ({done / el:.1f}/s)", flush=True)
    st = {"month": month, "part": part, "parts": parts, "positions": len(mine), "capped": capped,
          "engine": engine_name,
          "depth": DEPTH, "max_nodes": MAX_NODES, "seconds": round(time.time() - start, 1)}
    with open(os.path.join(OUT_DIR, f"evals_{month}_part{part:02d}of{parts:02d}_stats.json"), "w") as f:
        json.dump(st, f)
    print(json.dumps(st))
    print(f"Total elapsed time: {st['seconds']} s")


# ---- join -------------------------------------------------------------------
def eval_similar(a, b):
    """a, b = (cp, mate); True if the scores count as similar."""
    (cpa, ma), (cpb, mb) = a, b
    if ma is not None or mb is not None:
        return ma is not None and mb is not None and (ma > 0) == (mb > 0)
    if cpa is None or cpb is None:
        return False
    return abs(cpa - cpb) <= CP_DIFF


def mode_join(in_dir, parts_dir):
    start = time.time()
    pairs_path = find_one(in_dir, "similar_pairs_*.csv")
    seeds_path = find_one(in_dir, "similar_seeds_*.csv")
    month = month_of(pairs_path)
    eval_files = sorted(glob.glob(os.path.join(parts_dir, "**", "evals_*_part*.csv"), recursive=True))
    part_stats = [json.load(open(p)) for p in
                  sorted(glob.glob(os.path.join(parts_dir, "**", "evals_*_part*_stats.json"), recursive=True))]
    expected = part_stats[0]["parts"] if part_stats else len(eval_files)

    ev = {}
    depth_hist, capped = {}, 0
    for p in eval_files:
        with open(p, newline="", encoding="ascii") as f:
            for r in csv.DictReader(f):
                cp = int(r["cp"]) if r["cp"] else None
                mate = int(r["mate"]) if r["mate"] else None
                ev[r["fen"]] = (cp, mate)
                d = int(r["depth"])
                depth_hist[d] = depth_hist.get(d, 0) + 1
                capped += r["capped"] == "yes"

    os.makedirs(OUT_DIR, exist_ok=True)
    out_pairs = os.path.join(OUT_DIR, f"similar_eval_pairs_{month}.csv")
    out_seeds = os.path.join(OUT_DIR, f"similar_eval_seeds_{month}.csv")
    missing = npairs = nsim = 0
    sim_count = {}
    diffs = []
    with open(pairs_path, newline="", encoding="ascii") as f, \
            open(out_pairs, "w", newline="", encoding="ascii") as out:
        rd = csv.reader(f)
        head = next(rd)
        si, mi = head.index("seed_fen"), head.index("match_fen")
        wr = csv.writer(out, lineterminator="\n")
        wr.writerow(head + ["seed_cp", "seed_mate", "match_cp", "match_mate", "cp_diff", "eval_similar"])
        for row in rd:
            npairs += 1
            a, b = ev.get(row[si]), ev.get(row[mi])
            if a is None or b is None:
                missing += 1
                wr.writerow(row + ["", "", "", "", "", ""])
                continue
            diff = abs(a[0] - b[0]) if a[0] is not None and b[0] is not None else ""
            if diff != "":
                diffs.append(diff)
            ok = eval_similar(a, b)
            if ok:
                nsim += 1
                sim_count[row[si]] = sim_count.get(row[si], 0) + 1
            wr.writerow(row + ["" if a[0] is None else a[0], "" if a[1] is None else a[1],
                               "" if b[0] is None else b[0], "" if b[1] is None else b[1],
                               diff, "yes" if ok else "no"])

    seeds = []
    with open(seeds_path, newline="", encoding="ascii") as f:
        rd = csv.reader(f)
        shead = next(rd)
        fi, pi = shead.index("seed_fen"), shead.index("similar_positions")
        for row in rd:
            a = ev.get(row[fi], (None, None))
            seeds.append((sim_count.get(row[fi], 0), int(row[pi]), row, a))
    seeds.sort(key=lambda s: (-s[0], -s[1], s[2][fi]))
    with open(out_seeds, "w", newline="", encoding="ascii") as out:
        wr = csv.writer(out, lineterminator="\n")
        wr.writerow(shead + ["seed_cp", "seed_mate", "eval_similar_positions"])
        for c, _, row, a in seeds:
            wr.writerow(row + ["" if a[0] is None else a[0], "" if a[1] is None else a[1], c])

    with_matches = [s for s in seeds if s[1] > 0]
    bands = [("0", 0, 0), ("1-9", 1, 9), ("10-99", 10, 99), ("100+", 100, 10**12)]
    diffs.sort()

    def pct(q):
        return diffs[min(len(diffs) - 1, int(q * len(diffs)))] if diffs else 0

    lines = [
        f"similar_evals_001.py join  {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Month: {month}   eval part files: {len(eval_files)} of {expected}"
        + ("" if len(eval_files) == expected else "   <- SOME PARTS MISSING"),
        f"Engine: {', '.join(sorted({s.get('engine', '?') for s in part_stats})) or '?'}",
        f"Stockfish: depth {DEPTH}, cap {MAX_NODES:,} nodes, 1 thread, hash cleared per position; "
        f"similar score = within {CP_DIFF} centipawns, or both mates for the same side",
        "",
        f"Positions scored:          {len(ev):,}",
        f"  stopped by the node cap: {capped:,}",
        "  depth reached:           " + ", ".join(f"{d}: {n:,}" for d, n in sorted(depth_hist.items())),
        "",
        f"Similar pairs (board tests):        {npairs:,}",
        f"  missing a score:                  {missing:,}",
        f"  score also similar (eval_similar): {nsim:,}  ({100.0 * nsim / npairs if npairs else 0:.1f}%)",
        f"  score difference, centipawns:     median {pct(0.5)}, 75% {pct(0.75)}, 90% {pct(0.9)}",
        "",
        "Seeds that had board matches, by number of matches whose score is also similar:",
    ]
    for name, lo, hi in bands:
        lines.append(f"  {name:>6}: {sum(1 for s in with_matches if lo <= s[0] <= hi):,}")
    lines += ["", f"Top {TOP_N} seeds (seed fen | score-similar matches | board matches | seed score):"]
    for k, (c, n, row, a) in enumerate(seeds[:TOP_N], start=1):
        sc = f"M{a[1]}" if a[1] is not None else (f"{a[0]:+d}" if a[0] is not None else "?")
        lines.append(f"  {k:2}. {row[fi]} | {c} | {n} | {sc}")
    slow = max((s["seconds"] for s in part_stats), default=0)
    lines += ["", f"Slowest eval part: {slow:,.1f} s   join: {time.time() - start:,.1f} s"]
    with open(os.path.join(OUT_DIR, f"similar_eval_{month}_stats.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)


def main():
    mode = os.environ.get("SE_MODE", "")
    if mode == "part":
        part, parts = int(os.environ.get("SE_PART") or 1), int(os.environ.get("SE_PARTS") or 1)
        if not 1 <= part <= parts:
            sys.exit("SE_PART must be between 1 and SE_PARTS")
        mode_part(os.environ["SE_IN_DIR"], part, parts)
    elif mode == "join":
        mode_join(os.environ["SE_IN_DIR"], os.environ["SE_PARTS_DIR"])
    else:
        sys.exit("set SE_MODE to part or join")


if __name__ == "__main__":
    main()
