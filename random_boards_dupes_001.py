"""
random_boards_dupes_001.py

Purpose
    Test run: find board positions that repeat in the Hugging Face dataset
    lapp0/100M_random_chess_boards, after filtering to positions at ply N or
    later with at least M pieces per side (pawns included). Keep positions
    that appear at least K times. Designed to run on GitHub Actions (see
    random_boards_dupes.yml) so the 4.5 GB download never touches the laptop;
    it also runs on any PC.

About the source data (checked 2026-12-13)
    - 100,000,054 rows, 19 Parquet files under data/, about 4.5 GB.
    - The games were played by a computer choosing random legal moves; one
      board was sampled from each game.
    - Columns: fen (string), n_moves, term_n_moves, term_reason,
      term_white_wins (each a LIST, one entry per time that exact FEN was
      sampled).
    - n_moves = plies from the start of that game to the sampled board.
    - The FENs are full 6-part FENs, including the half-move clock and the
      move number, e.g. "... b - - 3 61". The dataset merged identical FENs,
      but the same board at a different move number is a different FEN there.

What "count" means here
    The FEN is cut to its first 4 parts (placement, side to move, castling,
    en passant), the same form Lichess uses, so the same position at
    different move numbers is counted together. Each list entry is one
    sampling from one random game, so count = number of games in which this
    position was the sampled board (and was at ply >= MIN_PLY).

Steps
    1. Download the 19 Parquet files (skipped if RB_DATA_DIR already has them).
    2. With DuckDB: cut each FEN to 4 parts, count pieces per side from the
       placement, keep boards with >= MIN_PIECES per side, expand the
       n_moves list to one row per sampling, keep plies >= MIN_PLY, then
       GROUP BY position HAVING count >= MIN_COUNT.
    3. Also count, for context, repeats with NO filters at all.
    4. Write rb_out/random_boards_dupes_<settings>.csv (sorted by count, highest
       first) and rb_out/random_boards_dupes_<settings>_stats.txt.

Settings (environment variables, defaults in brackets)
    RB_MIN_COUNT   [4]   keep positions appearing at least this many times
    RB_MIN_PLY     [12]  only samplings at this ply or later
    RB_MIN_PIECES  [6]   pieces per side, pawns included, at least this many
    RB_DATA_DIR    []    folder that already holds the Parquet files (skip download)
    RB_OUT_DIR     [rb_out]
    RB_MEMORY      [12GB] DuckDB memory limit (it spills to disk beyond this)

Output CSV columns
    position      4-part FEN
    count         times sampled (see above)
    min_ply, max_ply   earliest and latest ply it was sampled at
    white_pieces, black_pieces

Run locally
    pip install duckdb huggingface_hub
    python random_boards_dupes_001.py

Version history
    001  2026-12-13  First version.
"""

import glob
import os
import sys
import time

import duckdb

REPO_ID = "lapp0/100M_random_chess_boards"

MIN_COUNT = int(os.environ.get("RB_MIN_COUNT") or 4)
MIN_PLY = int(os.environ.get("RB_MIN_PLY") or 12)
MIN_PIECES = int(os.environ.get("RB_MIN_PIECES") or 6)
DATA_DIR = os.environ.get("RB_DATA_DIR") or ""
OUT_DIR = os.environ.get("RB_OUT_DIR") or "rb_out"
MEMORY = os.environ.get("RB_MEMORY") or "12GB"


def log(msg, start):
    print(f"[{time.time() - start:8.1f} s] {msg}", flush=True)


def download(start):
    from huggingface_hub import snapshot_download
    target = "rb_data"
    log(f"downloading {REPO_ID} Parquet files to {target}/ ...", start)
    snapshot_download(repo_id=REPO_ID, repo_type="dataset",
                      allow_patterns=["data/*.parquet"], local_dir=target)
    return os.path.join(target, "data")


def main():
    start = time.time()
    data_dir = DATA_DIR or download(start)
    files = sorted(glob.glob(os.path.join(data_dir, "*.parquet")))
    if not files:
        sys.exit(f"no .parquet files in {data_dir}")
    total_mb = sum(os.path.getsize(f) for f in files) / 1e6
    log(f"{len(files)} Parquet files, {total_mb:,.0f} MB", start)

    os.makedirs(OUT_DIR, exist_ok=True)
    tag = f"c{MIN_COUNT}_ply{MIN_PLY}_pc{MIN_PIECES}"
    csv_path = os.path.join(OUT_DIR, f"random_boards_dupes_{tag}.csv")
    stats_path = os.path.join(OUT_DIR, f"random_boards_dupes_{tag}_stats.txt")

    con = duckdb.connect(os.path.join(OUT_DIR, "work.duckdb"))
    con.execute(f"SET memory_limit = '{MEMORY}'")
    con.execute(f"SET temp_directory = '{os.path.join(OUT_DIR, 'tmp')}'")
    con.execute("SET preserve_insertion_order = false")
    file_list = "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"

    # 1. one row per source row: 4-part position, pieces per side, sampling list
    log("step 1: cutting FENs to 4 parts and counting pieces ...", start)
    con.execute(f"""
        CREATE OR REPLACE TABLE boards AS
        SELECT
            split_part(fen, ' ', 1) || ' ' || split_part(fen, ' ', 2) || ' ' ||
            split_part(fen, ' ', 3) || ' ' || split_part(fen, ' ', 4)            AS position,
            length(regexp_replace(split_part(fen, ' ', 1), '[^PNBRQK]', '', 'g')) AS white_pieces,
            length(regexp_replace(split_part(fen, ' ', 1), '[^pnbrqk]', '', 'g')) AS black_pieces,
            n_moves
        FROM read_parquet({file_list})
    """)
    rows, samplings = con.execute(
        "SELECT count(*), sum(len(n_moves)) FROM boards").fetchone()
    log(f"rows {rows:,}, samplings {samplings:,}", start)

    # 2. context: repeats with no filters
    log("step 2: repeats with no filters (for context) ...", start)
    nf_distinct, nf_keep = con.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE n >= {MIN_COUNT})
        FROM (SELECT position, sum(len(n_moves)) AS n FROM boards GROUP BY position)
    """).fetchone()
    log(f"no filters: {nf_distinct:,} distinct positions, {nf_keep:,} with count >= {MIN_COUNT}", start)

    # 3. filtered: pieces, then one row per sampling, then ply
    log(f"step 3: filtering (>= {MIN_PIECES} pieces per side, ply >= {MIN_PLY}) and grouping ...", start)
    con.execute(f"""
        CREATE OR REPLACE TABLE samples AS
        SELECT position, white_pieces, black_pieces, unnest(n_moves) AS ply
        FROM boards
        WHERE white_pieces >= {MIN_PIECES} AND black_pieces >= {MIN_PIECES}
    """)
    pieces_ok = con.execute("SELECT count(*) FROM samples").fetchone()[0]
    con.execute(f"""
        CREATE OR REPLACE TABLE grouped AS
        SELECT position, count(*) AS count, min(ply) AS min_ply, max(ply) AS max_ply,
               any_value(white_pieces) AS white_pieces, any_value(black_pieces) AS black_pieces
        FROM samples
        WHERE ply >= {MIN_PLY}
        GROUP BY position
    """)
    both_ok, distinct_ok = con.execute(
        "SELECT sum(count), count(*) FROM grouped").fetchone()
    both_ok = both_ok or 0

    buckets = con.execute("""
        SELECT CASE WHEN count = 1 THEN '1'
                    WHEN count = 2 THEN '2'
                    WHEN count = 3 THEN '3'
                    WHEN count < 8 THEN '4-7'
                    WHEN count < 16 THEN '8-15'
                    WHEN count < 64 THEN '16-63'
                    ELSE '64+' END AS bucket,
               count(*) AS positions
        FROM grouped GROUP BY bucket
    """).fetchall()
    order = ["1", "2", "3", "4-7", "8-15", "16-63", "64+"]
    buckets = sorted(buckets, key=lambda b: order.index(b[0]))

    kept = con.execute(f"SELECT count(*) FROM grouped WHERE count >= {MIN_COUNT}").fetchone()[0]
    log(f"filtered: {distinct_ok:,} distinct positions, {kept:,} with count >= {MIN_COUNT}", start)

    # 4. outputs
    con.execute(f"""
        COPY (SELECT position, count, min_ply, max_ply, white_pieces, black_pieces
              FROM grouped WHERE count >= {MIN_COUNT}
              ORDER BY count DESC, position)
        TO '{csv_path}' (HEADER, DELIMITER ',')
    """)
    top = con.execute(f"""
        SELECT position, count, min_ply, max_ply, white_pieces, black_pieces
        FROM grouped WHERE count >= {MIN_COUNT}
        ORDER BY count DESC, position LIMIT 30
    """).fetchall()

    lines = [
        f"random_boards_dupes_001.py  {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Source: huggingface.co/datasets/{REPO_ID}",
        f"Settings: count >= {MIN_COUNT}, ply >= {MIN_PLY}, pieces per side >= {MIN_PIECES} (pawns included)",
        "",
        f"Source rows (distinct full 6-part FENs): {rows:,}",
        f"Samplings (list entries = random games): {samplings:,}",
        "",
        "No filters (FEN cut to 4 parts):",
        f"  distinct positions: {nf_distinct:,}",
        f"  positions with count >= {MIN_COUNT}: {nf_keep:,}",
        "",
        "With filters:",
        f"  samplings with >= {MIN_PIECES} pieces per side: {pieces_ok:,}",
        f"  ... and at ply >= {MIN_PLY}: {both_ok:,}",
        f"  distinct positions: {distinct_ok:,}",
        f"  positions with count >= {MIN_COUNT}: {kept:,}   <- written to {os.path.basename(csv_path)}",
        "",
        "Filtered positions by count:",
    ]
    for bucket, n in buckets:
        lines.append(f"  count {bucket:>6}: {n:,}")
    lines.append("")
    lines.append(f"Top {len(top)} (position | count | min_ply | max_ply | white | black):")
    for i, row in enumerate(top, start=1):
        lines.append(f"  {i:2}. {row[0]} | {row[1]} | {row[2]} | {row[3]} | {row[4]} | {row[5]}")
    lines.append("")
    lines.append(f"Total elapsed time: {time.time() - start:,.1f} s")

    with open(stats_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)

    con.close()
    os.remove(os.path.join(OUT_DIR, "work.duckdb"))


if __name__ == "__main__":
    main()
