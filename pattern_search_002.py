"""
pattern_search_002.py

Purpose
    Second pass of the GitHub "Pattern search" workflow (pattern_search.yml).
    CQLi has already searched every month's PGN with a query file
    (patterns/<name>.cql) and written the games that matched, marking each
    matching position with the comment {CQLMATCH}. This script:
      1. replays those games and checks each marked position against the exact
         Python rules for the pattern (if the pattern has Python rules; if not,
         every CQL-marked position is accepted);
      2. applies optional header filters CQL can't do (e.g. Lichess titles);
      3. keeps each game's emptiest matching position;
      4. ranks them (fewest pieces in total, then fewest on the bigger side);
      5. writes a CSV of ALL of them, picture sheets of the top N (4 boards
         per sheet), and stats. Top N only limits the pictures, never the CSV.

Why two passes
    CQLi is very fast, so it searches everything; its query can be a little
    looser than the exact rules so it never misses a real match. Python then
    only has to look at the few games CQLi found.

Patterns with Python rules (PATTERNS below)
    battery_diagonal
        1. a down-right diagonal of three squares in a-d / ranks 5-8: Black
           pawns on the first two, a Black pawn or bishop on the third
        2. Black king on g8 or h8 with Black pawns on at least two of f7, g7, h7
        3. two White rooks on the f, g or h file, nothing between them, below
           every Black piece on that file (aimed up the board)
        4. at most 20 pieces in total, the two sides within one piece of each other

Input / settings (environment variables, defaults in brackets)
    PS_PATTERN      pattern name, e.g. battery_diagonal
    PS_MATCH_DIR    folder with CQLi's output files matches_YYYY-MM.pgn
    PS_COUNTS       tab-separated file: month, games, cql_seconds  (optional)
    PS_TITLE        keep games where either player has this Lichess title,
                    e.g. GM (WhiteTitle / BlackTitle headers) [no filter]
    PS_MIN_ELO      keep games where both players are rated at least this [no filter]
    PS_TOP_N        boards drawn, 4 per sheet [5]  (the CSV always has every match)
    PS_MATCHSTRING  comment CQLi puts on matching positions [CQLMATCH]
    PS_OUT_DIR      [ps_out]

Output (in PS_OUT_DIR)
    pattern_<name>.csv        every qualifying game, emptiest first:
        rank, month, game_id, ply, move, total, white_n, black_n, fen,
        white, white_elo, white_title, black, black_elo, black_title,
        result, opening, url
    pattern_<name>_top_NN.png the top N boards, 4 per sheet (pattern squares
                              coloured; caption: pieces, move, side to move,
                              result, game id, month, opening)
    pattern_<name>_stats.txt  counts per month and overall

Needs
    pip install chess cairosvg pillow

Version history
    001  2026-12-15  First version.
    002  2026-12-16  Picture sheets of 4 boards each (as many as Top N needs);
                     captions show side to move and the game's result.
"""

import csv
import glob
import io
import os
import re
import sys
import time

import chess
import chess.pgn

PATTERN = os.environ.get("PS_PATTERN") or "battery_diagonal"
MATCH_DIR = os.environ.get("PS_MATCH_DIR") or "matches"
COUNTS = os.environ.get("PS_COUNTS") or ""
TITLE = (os.environ.get("PS_TITLE") or "").strip()
MIN_ELO = int(os.environ.get("PS_MIN_ELO") or 0)
TOP_N = int(os.environ.get("PS_TOP_N") or 5)
MATCHSTRING = os.environ.get("PS_MATCHSTRING") or "CQLMATCH"
OUT_DIR = os.environ.get("PS_OUT_DIR") or "ps_out"
RE_MONTH = re.compile(r"(\d{4}-\d{2})")


# =============================================================================
# Patterns: exact rules + which squares to colour on the picture
# =============================================================================
def _sq(f, r):
    return chess.square(f, r)


F7G7H7 = chess.SquareSet([chess.F7, chess.G7, chess.H7])
DIAGS = [[_sq(f, r), _sq(f + 1, r - 1), _sq(f + 2, r - 2)] for f in range(0, 2) for r in range(6, 8)]
COL_DIAG, COL_KING, COL_BAT = "#c38ae6", "#e9874f", "#5cc29b"


def battery_diagonal(b):
    """Return {square: colour} for the pattern's squares if it matches, else None."""
    w = chess.popcount(b.occupied_co[chess.WHITE])
    k_ = chess.popcount(b.occupied_co[chess.BLACK])
    if w + k_ > 20 or abs(w - k_) > 1:
        return None
    bp = b.pieces(chess.PAWN, chess.BLACK)
    king = b.king(chess.BLACK)
    if king not in (chess.G8, chess.H8) or len(bp & F7G7H7) < 2:
        return None
    pb = bp | b.pieces(chess.BISHOP, chess.BLACK)
    marks = {}
    for s1, s2, s3 in DIAGS:
        if s1 in bp and s2 in bp and s3 in pb:
            for s in (s1, s2, s3):
                marks[s] = COL_DIAG
            break
    if not marks:
        return None
    battery = False
    for f in (5, 6, 7):
        rooks = sorted(s for s in b.pieces(chess.ROOK, chess.WHITE) if chess.square_file(s) == f)
        if len(rooks) < 2:
            continue
        black_ranks = [chess.square_rank(s) for s in chess.SquareSet(b.occupied_co[chess.BLACK])
                       if chess.square_file(s) == f]
        lowest = min(black_ranks) if black_ranks else 8
        for lo, hi in zip(rooks, rooks[1:]):
            if not (chess.SquareSet(chess.between(lo, hi)) & chess.SquareSet(b.occupied)) \
                    and chess.square_rank(hi) < lowest:
                marks[lo] = marks[hi] = COL_BAT
                battery = True
    if not battery:
        return None
    for s in bp & F7G7H7:
        marks[s] = COL_KING
    marks[king] = COL_KING
    return marks


PATTERNS = {
    "battery_diagonal": (battery_diagonal,
                         [(COL_DIAG, "Black diagonal (pawns / bishop)"),
                          (COL_KING, "King + pawn cover"),
                          (COL_BAT, "White rook battery")]),
}


# =============================================================================
# Second pass
# =============================================================================
def month_of(path):
    m = RE_MONTH.search(os.path.basename(path))
    return m.group(1) if m else "unknown"


def game_texts(path):
    buf = []
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("[Event ") and buf:
                yield "".join(buf)
                buf = []
            buf.append(line)
    if buf and any(s.strip() for s in buf):
        yield "".join(buf)


def node_comment(node):
    """Comment text of a node; newer python-chess keeps a list (comments), older a string (comment)."""
    c = getattr(node, "comments", None)
    if c is not None:
        return " ".join(c)
    return getattr(node, "comment", "") or ""


def header_ok(h):
    if TITLE and TITLE not in (h.get("WhiteTitle", ""), h.get("BlackTitle", "")):
        return False
    if MIN_ELO:
        try:
            if int(h.get("WhiteElo", 0)) < MIN_ELO or int(h.get("BlackElo", 0)) < MIN_ELO:
                return False
        except ValueError:
            return False
    return True


def main():
    start = time.time()
    check, legend = PATTERNS.get(PATTERN, (None, []))
    files = sorted(glob.glob(os.path.join(MATCH_DIR, "**", "matches_*.pgn"), recursive=True))
    os.makedirs(OUT_DIR, exist_ok=True)
    per_month = {}
    rows = []
    for path in files:
        month = month_of(path)
        st = per_month.setdefault(month, {"cql_games": 0, "header_ok": 0, "confirmed": 0})
        for text in game_texts(path):
            st["cql_games"] += 1
            try:
                game = chess.pgn.read_game(io.StringIO(text))
            except Exception:
                continue
            if game is None:
                continue
            h = game.headers
            if not header_ok(h):
                continue
            st["header_ok"] += 1
            best = None
            node, ply = game, 0
            b = game.board()
            while True:
                if MATCHSTRING in node_comment(node):
                    marks = check(b) if check else {}
                    if marks is not None:
                        w = chess.popcount(b.occupied_co[chess.WHITE])
                        k = chess.popcount(b.occupied_co[chess.BLACK])
                        key = (w + k, max(w, k), ply)
                        if best is None or key < best[0]:
                            best = (key, ply, b.fen(), w, k)
                if not node.variations:
                    break
                node = node.variations[0]
                b.push(node.move)
                ply += 1
            if best is None:
                continue
            st["confirmed"] += 1
            (_, _, _), ply, fen, w, k = best
            site = h.get("Site", "")
            rows.append({
                "month": month, "game_id": site.rstrip("/").rsplit("/", 1)[-1], "ply": ply,
                "move": (ply + 1) // 2, "total": w + k, "white_n": w, "black_n": k, "fen": fen,
                "white": h.get("White", ""), "white_elo": h.get("WhiteElo", ""),
                "white_title": h.get("WhiteTitle", ""), "black": h.get("Black", ""),
                "black_elo": h.get("BlackElo", ""), "black_title": h.get("BlackTitle", ""),
                "result": h.get("Result", ""), "opening": h.get("Opening", ""), "url": site,
            })

    rows.sort(key=lambda r: (r["total"], max(r["white_n"], r["black_n"]), r["month"], r["game_id"]))
    cols = ["rank", "month", "game_id", "ply", "move", "total", "white_n", "black_n", "fen",
            "white", "white_elo", "white_title", "black", "black_elo", "black_title",
            "result", "opening", "url"]
    with open(os.path.join(OUT_DIR, f"pattern_{PATTERN}.csv"), "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
        wr.writeheader()
        for i, r in enumerate(rows, start=1):
            wr.writerow({"rank": i, **r})

    sheets = draw_sheets(rows[:TOP_N], legend)

    counts = {}
    if COUNTS and os.path.isfile(COUNTS):
        with open(COUNTS) as f:
            for line in f:
                p = line.rstrip("\n").split("\t")
                if len(p) >= 3 and RE_MONTH.fullmatch(p[0]):
                    counts[p[0]] = (int(p[1]), float(p[2]))
    by_total = {}
    for r in rows:
        by_total[r["total"]] = by_total.get(r["total"], 0) + 1
    months = sorted(set(counts) | set(per_month))
    games_all = sum(c[0] for c in counts.values())
    lines = [
        f"pattern_search_002.py  {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Pattern: {PATTERN}" + ("" if check else "   (no Python rules: every CQL match accepted)"),
        f"Header filters: title {TITLE or 'any'}, min Elo {MIN_ELO or 'any'}",
        f"Months: {months[0] if months else '-'} .. {months[-1] if months else '-'} ({len(months)})",
        "",
        f"Games searched by CQLi:        {games_all:,}",
        f"Games CQLi matched:            {sum(s['cql_games'] for s in per_month.values()):,}",
        f"  passing header filters:      {sum(s['header_ok'] for s in per_month.values()):,}",
        f"  confirmed by Python rules:   {len(rows):,}   <- in pattern_{PATTERN}.csv",
        "",
        "Confirmed games by total pieces (emptiest position per game):",
        "  " + ", ".join(f"{t}: {n:,}" for t, n in sorted(by_total.items())),
        "",
        "Per month (games searched | CQLi matches | confirmed | CQLi seconds):",
    ]
    for m in months:
        c = counts.get(m, (0, 0.0))
        s = per_month.get(m, {"cql_games": 0, "confirmed": 0})
        lines.append(f"  {m}: {c[0]:>8,} | {s['cql_games']:>6,} | {s['confirmed']:>6,} | {c[1]:>6.1f}")
    lines += ["", f"Top {min(TOP_N, len(rows))} (pictured on {sheets} sheet(s), "
                  f"pattern_{PATTERN}_top_01.png ...; 4 boards per sheet):"]
    for i, r in enumerate(rows[:TOP_N], start=1):
        side = "White" if r["fen"].split()[1] == "w" else "Black"
        lines.append(f"  {i}. {r['total']} pieces ({r['white_n']} W, {r['black_n']} B)  {r['month']}  "
                     f"move {r['move']}  {side} to move  {result_text(r['result'])}  {r['url']}  {r['fen']}")
    lines += ["", f"Python pass: {time.time() - start:.1f} s"]
    with open(os.path.join(OUT_DIR, f"pattern_{PATTERN}_stats.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


PER_SHEET = 4


def result_text(result):
    return {"1-0": "White won", "0-1": "Black won", "1/2-1/2": "Draw"}.get(result, "Result unknown")


def draw_sheets(rows, legend):
    """Picture sheets of the given rows: 4 boards per sheet (2 x 2), legend along the bottom.
    Writes pattern_<name>_top_01.png, _02.png, ...  Returns the number of sheets."""
    if not rows:
        return 0
    try:
        import cairosvg
        import chess.svg
        from PIL import Image, ImageDraw, ImageFont
    except Exception as e:
        print(f"pictures skipped: {e}", file=sys.stderr)
        return 0
    check, _ = PATTERNS.get(PATTERN, (None, []))
    try:
        font = ImageFont.truetype("DejaVuSans.ttf", 15)
    except Exception:
        try:
            font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 15)
        except Exception:
            font = ImageFont.load_default()
    size, cap, gap = 360, 76, 10
    legend_h = 44 if legend else 0
    n_sheets = (len(rows) + PER_SHEET - 1) // PER_SHEET
    for sheet_no in range(n_sheets):
        part = rows[sheet_no * PER_SHEET:(sheet_no + 1) * PER_SHEET]
        sheet = Image.new("RGB", (size * 2 + gap * 3, (size + cap) * 2 + gap + legend_h + gap), "white")
        d = ImageDraw.Draw(sheet)
        for i, r in enumerate(part):
            rank = sheet_no * PER_SHEET + i + 1
            b = chess.Board(r["fen"])
            marks = (check(b) if check else None) or {}
            svg = chess.svg.board(b, size=size, fill=marks, coordinates=True,
                                  colors={"square light": "#eeeeee", "square dark": "#b9b9b9"})
            im = Image.open(io.BytesIO(cairosvg.svg2png(bytestring=svg.encode()))).convert("RGB")
            x = gap + (i % 2) * (size + gap)
            y = gap + (i // 2) * (size + cap)
            sheet.paste(im, (x, y))
            to_move = "White to move" if b.turn else "Black to move"
            d.text((x + 4, y + size + 4), f"{rank}. {r['total']} pieces ({r['white_n']} W, {r['black_n']} B), "
                                         f"move {r['move']}", fill="black", font=font)
            d.text((x + 4, y + size + 24), f"{to_move}   {result_text(r['result'])} ({r['result']})",
                   fill="black", font=font)
            d.text((x + 4, y + size + 44), f"{r['game_id']}  {r['month']}  {r['opening'].split(':')[0][:22]}",
                   fill="#555555", font=font)
        if legend:
            x, y = gap + 4, gap + (size + cap) * 2 + 8
            for col, text in legend:
                d.rectangle([x, y, x + 22, y + 22], fill=col, outline="#888888")
                d.text((x + 30, y + 3), text, fill="black", font=font)
                x += 30 + int(d.textlength(text, font=font)) + 24
        sheet.save(os.path.join(OUT_DIR, f"pattern_{PATTERN}_top_{sheet_no + 1:02d}.png"))
    return n_sheets


if __name__ == "__main__":
    main()
