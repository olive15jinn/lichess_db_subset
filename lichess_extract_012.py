"""
lichess_extract_012.py

Changes in this version (vs 011):
  - PARTS: one month can be split into PARTS pieces that run at the same time
    on different machines (GitHub Actions), each reading about 1/PARTS of the
    monthly file. Set PART = k and PARTS = n to run piece k of n (1-based).
    PART = None (the default) = the whole month in one go, exactly like 011.
      * Piece k starts at the first compressed-block start ("frame") at or
        after k-1 n-ths of the file, and stops where piece k+1 starts, so the
        pieces meet exactly. Every block start used is checked by
        decompressing a little and seeing plain PGN text.
      * A game belongs to the piece in which its "[Event" line begins. A piece
        skips the game fragment it starts in (the previous piece finishes that
        game), and at its end reads a little past its boundary to finish its
        last game.
      * Each piece writes <prefix>_<YYYY-MM>_part<k>of<n>.zip holding its PGN,
        stats and a small _part.json (counts and where it started/stopped).
  - MERGE MODE: with MERGE_DIR set, the script doesn't download anything. It
    finds the piece zips under MERGE_DIR, checks that each month's pieces are
    all there and meet exactly (piece k's end = piece k+1's start), joins them
    in order into the normal <prefix>_<YYYY-MM>.zip (one .pgn + _stats.txt,
    same as 011) and adds up the stats. Months with a missing piece are listed
    and left alone.
  - Progress lines in a piece show progress through that piece.

Unchanged from 011: runs in Colab (saves to Google Drive), on your computer
or on GitHub Actions; any setting can be overridden with LX_<SETTING>; the
classical filter (rated, classical, higher Elo >= 1800, lower >= 1700, no
bots, no provisional ratings, no abandoned games, >= 20 plies); DAYS_LIMIT
test mode (whole month only, not with PARTS); checkpoint saves and resume.

How to run in Colab: paste this whole file into one cell, edit the settings
block, run the cell, approve the Google Drive prompts.
"""

# =============================================================================
# SETTINGS - edit these
# =============================================================================

START_MONTH = "2026-06"          # first month, YYYY-MM
END_MONTH   = "2026-06"          # last month, YYYY-MM (inclusive)

PART = None                      # piece number k (1..PARTS), or None = whole month
PARTS = 1                        # number of pieces the month is split into
MERGE_DIR = None                 # folder holding piece zips -> join them (no download)

DAYS_LIMIT = None                # TEST: read only days 1..N of each month, then estimate
                                 # the full month. None = the whole month. Not with PARTS > 1.

KEEP_CATEGORIES = ["classical"]   # any of: "bullet", "blitz", "rapid",
                                           # "classical", "correspondence"
MIN_ELO_HIGH = 1800              # the higher-rated player must be >= this
MIN_ELO_LOW = 1700               # the lower-rated player must be >= this
EXCLUDE_BOTS = True              # skip games with a BOT account
PROVISIONAL_DIFF = 40            # skip if either rating moved more than this in the game
                                 # (provisional ratings swing a lot); None = off
EXCLUDE_TERMINATIONS = ["Abandoned", "Rules infraction", "Unterminated"]
MIN_PLIES = 20                   # skip games shorter than this many half-moves

# Also counted in the test stats (not kept), so you can see what adding them would give:
TALLY_CATEGORIES = ["blitz", "rapid", "classical", "correspondence"]

DB_KB_PER_GAME = 10.3            # chessgames_v2 measured size per game, for the estimate

OUTPUT_PREFIX = "classical"      # files: <prefix>_<YYYY-MM>[_daysNN-NN].zip
WRITE_STATS = True               # include a small stats .txt in each zip

DRIVE_SUBFOLDER = "lichess_out"  # finished zips go to MyDrive/<this> (or ./<this> off Colab)
PARTS_SUBFOLDER = "in_progress"  # checkpoint saves + progress go to <DRIVE_SUBFOLDER>/<this>
WORK_DIR = None                  # scratch folder used while a finished month is zipped;
                                 # None = /content/lichess_work in Colab, ./lichess_work elsewhere

CHECKPOINT_MB = 1000             # save a checkpoint about every this many MB of download
SKIP_DONE_MONTHS = True          # skip a month (or piece) whose zip already exists
AUTO_DOWNLOAD = False            # also send each finished zip to your computer (Colab)

PROGRESS_EVERY = 100_000         # print a progress line every N games read

URL_TEMPLATE = "https://database.lichess.org/standard/lichess_db_standard_rated_{ym}.pgn.zst"

NETWORK_RETRIES = 20             # reconnect attempts per network drop
READ_CHUNK = 1 << 20             # 1 MB per read
BOUNDARY_SCAN_MB = 512           # give up if no block start is found this far past a split point

# =============================================================================
# CODE
# =============================================================================

import os
import ast


def _apply_env_overrides():
    """LX_<SETTING>=value overrides a setting above (used by GitHub Actions)."""
    text_settings = {"START_MONTH", "END_MONTH", "OUTPUT_PREFIX", "DRIVE_SUBFOLDER",
                     "PARTS_SUBFOLDER", "WORK_DIR", "URL_TEMPLATE", "MERGE_DIR"}
    g = globals()
    for name in list(g):
        if not name.isupper() or name.startswith("_"):
            continue
        raw = os.environ.get("LX_" + name)
        if raw is None or raw.strip() == "":
            continue
        raw = raw.strip()
        if raw == "None":
            value = None
        elif name in text_settings:
            value = raw
        else:
            try:
                value = ast.literal_eval(raw)
            except (ValueError, SyntaxError):
                raise SystemExit(f"LX_{name}={raw!r} isn't a valid value for {name}")
        g[name] = value
        print(f"setting from environment: {name} = {value!r}")


_apply_env_overrides()

import re
import sys
import glob
import json
import time
import base64
import shutil
import zipfile
import subprocess
from collections import Counter
from datetime import datetime, timezone

# zstandard decompresses the .zst dumps. Version 0.22+ is needed for the
# frame-by-frame reading that makes resuming and pieces possible.
try:
    import zstandard
    if tuple(int(x) for x in zstandard.__version__.split(".")[:2]) < (0, 22):
        raise ImportError
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "zstandard>=0.22"])
    import zstandard

# requests: streaming HTTP with Range support (preinstalled in Colab).
import requests

ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"        # first 4 bytes of every zstd frame
GAME_START = b"\n[Event "
PROGRESS_FORMAT = 2


def now():
    return time.strftime("%H:%M:%S")


class ResumableDownload:
    """File-like object over an HTTP download, starting at byte `start`,
    that reconnects after a network drop by asking the server for
    'bytes from position N onward'."""

    def __init__(self, url, start=0):
        self.url = url
        self.pos = start
        self.total = None
        self.session = requests.Session()
        self.resp = None
        self._connect()

    def _connect(self):
        headers = {"Range": f"bytes={self.pos}-"} if self.pos else {}
        r = self.session.get(self.url, headers=headers, stream=True, timeout=60)
        if r.status_code == 404:
            raise FileNotFoundError(f"Not published (404): {self.url}")
        r.raise_for_status()
        if self.pos and r.status_code != 206:
            raise IOError("Server ignored the resume request; can't continue mid-file.")
        if self.total is None:
            cr = r.headers.get("Content-Range")      # "bytes 123-999/1000" when resuming
            cl = r.headers.get("Content-Length")
            if cr and "/" in cr:
                self.total = int(cr.rsplit("/", 1)[1])
            elif cl:
                self.total = int(cl) + self.pos
        self.resp = r

    def read(self, n):
        attempt = 0
        while True:
            try:
                data = self.resp.raw.read(n)
                if not data and self.total is not None and self.pos < self.total:
                    raise IOError("connection ended early")
                self.pos += len(data)
                return data
            except Exception as e:
                attempt += 1
                if attempt > NETWORK_RETRIES:
                    raise
                wait = min(60, 2 ** attempt)
                print(f"   {now()}  network problem at byte {self.pos:,} ({e}); "
                      f"retry {attempt}/{NETWORK_RETRIES} in {wait}s")
                time.sleep(wait)
                try:
                    self.resp.close()
                except Exception:
                    pass
                try:
                    self._connect()
                except Exception as e2:
                    print(f"   reconnect failed: {e2}")

    def close(self):
        try:
            self.resp.close()
        except Exception:
            pass


def decompress_frames(src, dctx):
    """Read the compressed download frame by frame.
    Yields (text_bytes, next_frame_pos): next_frame_pos is the byte position
    where the next frame starts when this piece ends a frame (a safe restart
    point), otherwise None."""
    buf = bytearray()
    bufpos = src.pos                  # file position of buf[0]
    at_eof = False

    def fill(n):
        nonlocal at_eof
        while len(buf) < n and not at_eof:
            chunk = src.read(READ_CHUNK)
            if not chunk:
                at_eof = True
                break
            buf.extend(chunk)
        return len(buf) >= n

    while True:
        if not fill(4):
            if buf:
                raise IOError(f"stray bytes at end of file (byte {bufpos:,})")
            return
        magic = bytes(buf[:4])
        # "skippable" frames (extra info some compressors add) - jump over them
        if magic[1:] == b"\x2a\x4d\x18" and 0x50 <= magic[0] <= 0x5F:
            if not fill(8):
                raise IOError("file ends inside a skippable frame")
            size = int.from_bytes(buf[4:8], "little")
            if not fill(8 + size):
                raise IOError("file ends inside a skippable frame")
            del buf[:8 + size]
            bufpos += 8 + size
            continue
        if magic != ZSTD_MAGIC:
            raise IOError(f"no compressed-frame start at byte {bufpos:,}")
        dobj = dctx.decompressobj()
        while True:
            data = bytes(buf)
            out = dobj.decompress(data)
            if dobj.eof:
                consumed = len(data) - len(dobj.unused_data)
                del buf[:consumed]
                bufpos += consumed
                yield out, bufpos
                break
            bufpos += len(data)
            buf.clear()
            if out:
                yield out, None
            if not fill(1):
                raise IOError("file ends in the middle of a frame")


# --- pieces: finding where each piece starts ---------------------------------
def file_size(url):
    r = requests.head(url, allow_redirects=True, timeout=60)
    if r.status_code == 404:
        raise FileNotFoundError(f"Not published (404): {url}")
    r.raise_for_status()
    n = r.headers.get("Content-Length")
    if not n:
        raise IOError(f"server didn't say how big {url} is")
    return int(n)


def fetch_range(session, url, start, length):
    """Bytes start .. start+length-1 of the file (fewer at the end)."""
    for attempt in range(1, NETWORK_RETRIES + 1):
        try:
            r = session.get(url, headers={"Range": f"bytes={start}-{start + length - 1}"},
                            timeout=60)
            if r.status_code not in (200, 206):
                r.raise_for_status()
            if r.status_code == 200 and start:
                raise IOError("server ignored the byte-range request")
            return r.content
        except Exception as e:
            if attempt == NETWORK_RETRIES:
                raise
            print(f"   {now()}  network problem fetching bytes at {start:,} ({e}); retrying")
            time.sleep(min(60, 2 ** attempt))


def looks_like_pgn(text):
    """True for plain text (no control characters other than tab / newline / CR)."""
    sample = text[:65536]
    return bool(sample) and not any(b < 9 or (13 < b < 32) or b == 11 or b == 12 for b in sample)


def frame_start_at_or_after(url, pos, total):
    """Byte position of the first genuine zstd frame start at or after `pos`.
    A 4-byte frame marker can also turn up by chance inside compressed data,
    so each candidate is checked by decompressing from it and seeing PGN text."""
    if pos <= 0:
        return 0
    if pos >= total:
        return total
    session = requests.Session()
    window = 4 << 20                       # read 4 MB at a time
    check = 1 << 20                        # decompress up to 1 MB from a candidate
    base, buf = pos, b""
    searched_from = 0
    limit = BOUNDARY_SCAN_MB << 20
    while True:
        if len(buf) - searched_from < check + 4 and base + len(buf) < total:
            buf += fetch_range(session, url, base + len(buf), window)
            continue
        i = buf.find(ZSTD_MAGIC, searched_from)
        if i < 0 or (i > len(buf) - check and base + len(buf) < total):
            if base + len(buf) >= total:
                return total                 # no frame start before the end of the file
            if len(buf) > limit:
                raise IOError(f"no compressed-block start within {BOUNDARY_SCAN_MB} MB "
                              f"after byte {pos:,}")
            searched_from = max(searched_from, len(buf) - check - 4)
            buf += fetch_range(session, url, base + len(buf), window)
            continue
        try:
            dobj = zstandard.ZstdDecompressor(max_window_size=2 ** 31).decompressobj()
            out = dobj.decompress(buf[i:i + check])
            if len(out) >= 256 and looks_like_pgn(out):
                return base + i
        except zstandard.ZstdError:
            pass
        searched_from = i + 1


def piece_bounds(url, part, parts):
    """(start, end, total) for piece `part` of `parts`; end None = end of file."""
    total = file_size(url)
    start = frame_start_at_or_after(url, total * (part - 1) // parts, total)
    end = None if part == parts else frame_start_at_or_after(url, total * part // parts, total)
    if end is not None and end >= total:
        end = None
    if end is not None and end <= start:
        raise IOError(f"piece {part} of {parts} is empty (start {start:,}, end {end:,}) - "
                      f"use fewer pieces")
    return start, end, total


def first_game_start(text):
    """Index where the first complete game begins in text that starts at a
    piece's first block, or None if no game starts in it yet."""
    if text.startswith(GAME_START[1:]):
        return 0
    i = text.find(GAME_START)
    return None if i < 0 else i + 1


class GameSplitter:
    """Turns decompressed text into whole games. Text after the last
    '[Event ' is an unfinished game, held in .carry until more text arrives."""

    def __init__(self, carry=b""):
        self.carry = carry

    def feed(self, data):
        buf = self.carry + data
        idx = buf.rfind(GAME_START)
        if idx < 0:
            self.carry = buf
            return []
        complete, self.carry = buf[:idx], buf[idx + 1:]
        games = []
        for i, piece in enumerate(complete.split(GAME_START)):
            if i > 0:
                piece = GAME_START[1:] + piece
            if piece.strip():
                games.append(piece)
        return games

    def finish(self):
        last, self.carry = self.carry, b""
        return [last] if last.strip() else []


def finish_own_games(tail, own_len):
    """At a piece's end: tail = the unfinished text at the boundary (own_len
    bytes, all inside this piece) + text read past the boundary. Returns the
    games that BEGIN inside this piece, or None if more text is needed to see
    where the last of them ends."""
    starts = [0]
    j = tail.find(GAME_START)
    while j >= 0:
        if j + 1 < own_len:                  # another game begins inside this piece
            starts.append(j + 1)
            j = tail.find(GAME_START, j + 1)
            continue
        ends = [s - 1 for s in starts[1:]] + [j]
        return [bytes(tail[s:e]) for s, e in zip(starts, ends) if tail[s:e].strip()]
    return None


# --- movetext cleaning -------------------------------------------------------
RE_COMMENT = re.compile(r"\{[^}]*\}")
RE_CONTINUATION = re.compile(r"\b\d+\.\.\.")
RE_NAG = re.compile(r"\$\d+")
RE_MARKS = re.compile(r"(?<=\S)[!?]+")
RE_SPACES = re.compile(r"\s+")


def clean_movetext(text):
    text = RE_COMMENT.sub(" ", text)
    text = RE_CONTINUATION.sub(" ", text)
    text = RE_NAG.sub(" ", text)
    text = RE_MARKS.sub("", text)
    return RE_SPACES.sub(" ", text).strip()


def parse_headers(header_lines):
    h = {}
    for line in header_lines:
        sp = line.find(b" ")
        q1 = line.find(b'"')
        q2 = line.rfind(b'"')
        if sp > 1 and q1 != -1 and q2 > q1:
            h[line[1:sp]] = line[q1 + 1:q2]
    return h


def to_int(b):
    try:
        return int(b)
    except (TypeError, ValueError):
        return None


def months_between(start, end):
    y, m = int(start[:4]), int(start[5:7])
    ey, em = int(end[:4]), int(end[5:7])
    out = []
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def filters_text():
    return (f"rated; categories {KEEP_CATEGORIES}; higher Elo >= {MIN_ELO_HIGH}, "
            f"lower Elo >= {MIN_ELO_LOW}; bots {'excluded' if EXCLUDE_BOTS else 'allowed'}; "
            f"provisional: non-numeric Elo, rating change > {PROVISIONAL_DIFF}; "
            f"terminations excluded {EXCLUDE_TERMINATIONS}; plies >= {MIN_PLIES}; "
            f"days {('1-' + str(DAYS_LIMIT)) if DAYS_LIMIT else 'all'}")


def time_category(tc):
    """Lichess category from a TimeControl value like b'600+5' (or b'-')."""
    if tc in (b"-", b""):
        return "correspondence"
    try:
        base, _, inc = tc.partition(b"+")
        est = int(base) + 40 * int(inc or 0)
    except ValueError:
        return "unknown"
    if est < 30:
        return "ultrabullet"
    if est < 180:
        return "bullet"
    if est < 480:
        return "blitz"
    if est < 1500:
        return "rapid"
    return "classical"


RE_MOVE_NUM = re.compile(r"^\d+\.$")
RESULTS = {"1-0", "0-1", "1/2-1/2", "*"}


def count_plies(clean_moves):
    return sum(1 for t in clean_moves.split(" ")
               if t and t not in RESULTS and not RE_MOVE_NUM.match(t))


def band(elo):
    return f"{elo // 100 * 100}-{elo // 100 * 100 + 99}"


def days_in_month(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    nxt = datetime(y + (m == 12), m % 12 + 1, 1)
    return (nxt - datetime(y, m, 1)).days


def write_file_safely(path, data, mode="w"):
    """Write to path.tmp, push it to disk, then rename - so a file is either
    the old version or the complete new one, never half-written."""
    tmp = path + ".tmp"
    kw = {"encoding": "utf-8", "newline": "\n"} if mode == "w" else {}
    with open(tmp, mode, **kw) as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


# --- one month (or one piece of a month) -------------------------------------
def part_path(parts_dir, base, k):
    return os.path.join(parts_dir, f"{base}_save_{k:03d}.pgn")


def load_progress(progress_path, parts_dir, base):
    """Return the newest save whose files are all complete (or None), plus
    the trimmed progress record."""
    with open(progress_path, encoding="utf-8") as f:
        prog = json.load(f)
    if prog.get("format") != PROGRESS_FORMAT:
        raise RuntimeError(f"{progress_path} is from a different script version - delete it "
                           f"(and the {base}_save_* files) to start this month over")
    if prog.get("filters") != filters_text():
        raise RuntimeError(
            "This month was started with different filter settings:\n"
            f"     saved:   {prog.get('filters')}\n"
            f"     now:     {filters_text()}\n"
            f"   Put the settings back, or delete {os.path.dirname(progress_path)}"
            f"/{base}_* to start this month over.")
    good = 0
    for i, cp in enumerate(prog["checkpoints"]):
        p = part_path(parts_dir, base, cp["part"])
        if os.path.exists(p) and os.path.getsize(p) == cp["part_bytes"]:
            good = i + 1
        else:
            break
    if good < len(prog["checkpoints"]):
        print(f"   save {good + 1} didn't fully reach the disk - stepping back to the save before it")
    prog["checkpoints"] = prog["checkpoints"][:good]
    return (prog["checkpoints"][-1] if good else None), prog


def run_month(ym, base, parts_dir, progress_path, part=None, parts=1):
    """Stream one monthly dump (or piece `part` of `parts`), saving kept games
    in checkpoint files. Returns (stats dict, list of save paths, text after
    the last save)."""
    url = URL_TEMPLATE.format(ym=ym)
    keep_cats = set(KEEP_CATEGORIES)
    tally_cats = set(TALLY_CATEGORIES) | keep_cats
    bad_terms = {t.encode() for t in EXCLUDE_TERMINATIONS}
    cutoff = f"{ym[:4]}.{ym[5:7]}.{DAYS_LIMIT:02d}" if DAYS_LIMIT else None

    piece_start, piece_end = 0, None
    if part is not None:
        print(f"   {now()}  finding where piece {part} of {parts} starts and ends ...")
        piece_start, piece_end, total = piece_bounds(url, part, parts)
        span = (piece_end or total) - piece_start
        print(f"   {now()}  piece {part} of {parts}: bytes {piece_start:,} .. "
              f"{piece_end if piece_end is not None else total:,}"
              f"{'' if piece_end is not None else ' (end of file)'}  = {span / 1e9:.2f} GB")

    st = {"read": 0, "kept": 0, "tally": Counter(), "first_date": None, "last_date": None,
          "seconds_before": 0.0, "sessions": 1, "stopped_at_cutoff": False, "past_cutoff": 0}
    prog = {"format": PROGRESS_FORMAT, "month": ym, "url": url, "part": part, "parts": parts,
            "piece_start": piece_start, "piece_end": piece_end,
            "filters": filters_text(), "checkpoints": []}
    start_pos, carry, skip_until = piece_start, b"", 0
    skipping_lead = piece_start > 0          # a piece that starts mid-file starts mid-game

    last = None
    if os.path.exists(progress_path):
        last, prog = load_progress(progress_path, parts_dir, base)
        if (prog.get("piece_start"), prog.get("piece_end")) != (piece_start, piece_end):
            raise RuntimeError(f"saved progress for {base} is for different piece boundaries - "
                               f"delete {parts_dir}/{base}_* to start it over")
    keep_saves = {part_path(parts_dir, base, cp["part"]) for cp in prog["checkpoints"]}
    for name in os.listdir(parts_dir):
        p = os.path.join(parts_dir, name)
        if name.startswith(base + "_save_") and p not in keep_saves:
            os.remove(p)

    if last:
        st.update(read=last["read"], kept=last["kept"], tally=Counter(last["tally"]),
                  first_date=last["first_date"], last_date=last["last_date"],
                  seconds_before=last["seconds"], sessions=last.get("sessions", 1) + 1,
                  past_cutoff=last.get("past_cutoff", 0))
        if last["resume_pos"] is not None:
            start_pos = last["resume_pos"]
            carry = base64.b64decode(last["carry_b64"])
            skipping_lead = False
            print(f"   resuming after save {last['part']}: {st['read']:,} games read, "
                  f"{st['kept']:,} kept, continuing from byte {start_pos:,}")
        elif part is None:
            skip_until = st["read"]
            st["read"] = 0          # counts up again from the start; the first
                                    # skip_until games are passed over unsaved
            print(f"   resuming after save {last['part']}: this file has no restart points, so "
                  f"re-reading from the start and skipping the first {skip_until:,} games")
        else:
            raise RuntimeError("can't resume a piece without restart points")

    src = ResumableDownload(url, start_pos)
    print(f"   file size {src.total / 1e9:.1f} GB (compressed)" if src.total else "   file size unknown")
    dctx = zstandard.ZstdDecompressor(max_window_size=2 ** 31)
    splitter = GameSplitter(carry)

    t0 = time.time()
    session_start_pos = start_pos
    span_end = piece_end if piece_end is not None else src.total
    next_progress = (st["read"] // PROGRESS_EVERY + 1) * PROGRESS_EVERY
    pending = []                                     # kept games not yet saved
    last_save_pos = start_pos
    saw_frame_boundary = False
    warned_no_frames = False
    skip_done = False
    part_no = (last["part"] if last else 0)
    ckpt_bytes = CHECKPOINT_MB * 1_000_000
    lead = bytearray()                               # text before a piece's first game
    finishing = False                                # past the piece's end: finishing its last game
    tail, own_len = bytearray(), 0
    st["skipped_lead_bytes"] = 0

    def decide(h, moves_clean):
        """Return True to keep. Counts, in st['tally'], every candidate game
        (rated, a tallied category, Elo thresholds met) by what happened to it."""
        if not h.get(b"Event", b"").startswith(b"Rated"):
            return False
        cat = time_category(h.get(b"TimeControl", b""))
        if cat not in tally_cats:
            return False
        we_raw, be_raw = h.get(b"WhiteElo", b""), h.get(b"BlackElo", b"")
        we, be = to_int(we_raw), to_int(be_raw)
        if we is None or be is None:
            # "1500?" / "?" style ratings: count if the numbers would have passed
            wn, bn = to_int(we_raw.rstrip(b"?")), to_int(be_raw.rstrip(b"?"))
            if wn and bn and max(wn, bn) >= MIN_ELO_HIGH and min(wn, bn) >= MIN_ELO_LOW:
                st["tally"][f"skip|{cat}|provisional (rating not a plain number)"] += 1
            return False
        hi, lo = max(we, be), min(we, be)
        if hi < MIN_ELO_HIGH or lo < MIN_ELO_LOW:
            return False
        if EXCLUDE_BOTS and b"BOT" in (h.get(b"WhiteTitle"), h.get(b"BlackTitle")):
            st["tally"][f"skip|{cat}|bot"] += 1
            return False
        if PROVISIONAL_DIFF is not None:
            diffs = [to_int(h.get(k)) for k in (b"WhiteRatingDiff", b"BlackRatingDiff")]
            if any(d is not None and abs(d) > PROVISIONAL_DIFF for d in diffs):
                st["tally"][f"skip|{cat}|provisional (rating change > {PROVISIONAL_DIFF})"] += 1
                return False
        if h.get(b"Termination") in bad_terms:
            st["tally"][f"skip|{cat}|termination {h.get(b'Termination').decode()}"] += 1
            return False
        if count_plies(moves_clean) < MIN_PLIES:
            st["tally"][f"skip|{cat}|under {MIN_PLIES} plies"] += 1
            return False
        if cat not in keep_cats:
            st["tally"][f"would|{cat}|{band(lo)}"] += 1     # passes, but category not kept
            return False
        st["tally"][f"kept|{cat}|{band(lo)}"] += 1
        return True

    def handle_game(g):
        st["read"] += 1
        if st["read"] <= skip_until:              # already saved in an earlier save
            return
        cut = g.find(b"\n\n")
        head, moves = (g, b"") if cut < 0 else (g[:cut], g[cut + 2:])
        hl = [l.rstrip(b"\r") for l in head.split(b"\n") if l.startswith(b"[")]
        h = parse_headers(hl)
        d = h.get(b"UTCDate", b"").decode("ascii", "replace")
        if cutoff and d > cutoff:
            st["past_cutoff"] += 1                # dumps are in date order; a few
            if st["past_cutoff"] >= 5000:         # stragglers are tolerated
                st["stopped_at_cutoff"] = True
            return
        if d:
            st["first_date"] = d if st["first_date"] is None else min(st["first_date"], d)
            st["last_date"] = d if st["last_date"] is None else max(st["last_date"], d)
        mv = clean_movetext(moves.decode("utf-8", "replace"))
        if decide(h, mv):
            hdr = "\n".join(l.decode("utf-8", "replace") for l in hl)
            pending.append(f"{hdr}\n\n{mv}\n\n")
            st["kept"] += 1

    def save(resume_pos):
        nonlocal part_no, last_save_pos
        part_no += 1
        text = "".join(pending)
        p = part_path(parts_dir, base, part_no)
        write_file_safely(p, text)
        prog["checkpoints"].append({
            "part": part_no,
            "part_bytes": os.path.getsize(p),
            "part_games": len(pending),
            "resume_pos": resume_pos,
            "carry_b64": base64.b64encode(splitter.carry).decode("ascii") if resume_pos is not None else "",
            "read": st["read"], "kept": st["kept"], "tally": dict(st["tally"]),
            "first_date": st["first_date"], "last_date": st["last_date"],
            "past_cutoff": st["past_cutoff"],
            "seconds": st["seconds_before"] + (time.time() - t0),
            "sessions": st["sessions"],
            "saved_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        })
        write_file_safely(progress_path, json.dumps(prog))
        pending.clear()
        last_save_pos = src.pos
        print(f"   {now()}  {ym}  checkpoint {part_no} saved "
              f"({prog['checkpoints'][-1]['part_games']:,} games)")

    def progress_line():
        mb = src.pos / 1e6
        if part is not None and span_end:
            pct = f"piece {100 * (src.pos - piece_start) / (span_end - piece_start):5.1f}%"
        else:
            pct = f"{100 * src.pos / src.total:5.1f}%" if src.total else "  ?  "
        rate = (src.pos - session_start_pos) / 1e6 / max(time.time() - t0, 1e-6)
        bycat = Counter()
        for k, n in st["tally"].items():
            if k.startswith("kept|"):
                bycat[k.split("|")[1]] += n
        cats = ", ".join(f"{c} {n:,}" for c, n in sorted(bycat.items()))
        tag = f"{ym} {part}/{parts}" if part is not None else ym
        print(f"   {now()}  {tag}  {st['read']:>12,} games read  kept {st['kept']:,}"
              f"{' (' + cats + ')' if cats else ''}  {st['last_date'] or ''}  "
              f"{mb:,.0f} MB ({pct})  {rate:.1f} MB/s")

    finished_piece = False
    try:
        for data, next_frame_pos in decompress_frames(src, dctx):
            if finishing:
                tail.extend(data)
                games = finish_own_games(tail, own_len)
                if games is not None:
                    for g in games:
                        handle_game(g)
                    finished_piece = True
                    break
                if len(tail) > own_len + (256 << 20):
                    raise IOError("no next game found within 256 MB after the piece's end")
                continue

            if skipping_lead:
                lead.extend(data)
                i = first_game_start(bytes(lead))
                if i is None:
                    if len(lead) > (256 << 20):
                        raise IOError("no game start found in the first 256 MB of the piece")
                    data = b""
                else:
                    st["skipped_lead_bytes"] = i
                    data = bytes(lead[i:])
                    lead = bytearray()
                    skipping_lead = False

            for g in splitter.feed(data):
                handle_game(g)
                if st["read"] >= next_progress:
                    progress_line()
                    next_progress += PROGRESS_EVERY
                if st["stopped_at_cutoff"]:
                    break
            if st["stopped_at_cutoff"]:
                print(f"   {now()}  reached the end of day {DAYS_LIMIT} - stopping this test month")
                break

            if skip_until and not skip_done and st["read"] >= skip_until:
                skip_done = True                     # caught up with the saved games:
                last_save_pos = src.pos              # count the next save from here
                print(f"   {now()}  caught up with the saved games - new games from here on")

            if next_frame_pos is not None:
                if piece_end is not None and next_frame_pos >= piece_end:
                    if next_frame_pos != piece_end:
                        raise IOError(f"piece boundary mismatch: a block ends at byte "
                                      f"{next_frame_pos:,}, expected the piece to end at "
                                      f"{piece_end:,}")
                    if skipping_lead:
                        raise IOError("no game starts inside this piece - use fewer pieces")
                    # all of this piece's blocks are read; finish its last game
                    finishing = True
                    tail = bytearray(splitter.carry)
                    own_len = len(tail)
                    splitter.carry = b""
                    print(f"   {now()}  reached the end of piece {part} of {parts} - "
                          f"reading on just to finish its last game")
                    continue
                if not saw_frame_boundary:
                    saw_frame_boundary = True
                    print(f"   {now()}  restart points found in this file - a disconnect "
                          f"will resume from the last save")
                if (next_frame_pos - last_save_pos >= ckpt_bytes and st["read"] >= skip_until
                        and not skipping_lead):
                    save(next_frame_pos)
            elif (part is None and src.pos - last_save_pos >= 2 * ckpt_bytes
                  and st["read"] >= skip_until):
                # no frame boundary for a long stretch: save anyway; a resume
                # from this save re-reads from the start, skipping saved games
                if not saw_frame_boundary and not warned_no_frames:
                    warned_no_frames = True
                    print(f"   {now()}  no restart points found so far - saves are still made, "
                          f"but a resume will re-read the month from the start")
                save(None)

        if finishing and not finished_piece:
            # the file ended while finishing (shouldn't happen before the last piece)
            for g in finish_own_games(tail + GAME_START, own_len) or []:
                handle_game(g)
            finished_piece = True
        if not st["stopped_at_cutoff"] and not finished_piece:
            for g in splitter.finish():
                handle_game(g)
    finally:
        src.close()

    st["minutes"] = (st["seconds_before"] + time.time() - t0) / 60
    st["source"] = url
    st["bytes_read"] = src.pos
    st["bytes_total"] = src.total
    st["piece_start"], st["piece_end"] = piece_start, piece_end
    st["reached_eof"] = piece_end is None and not st["stopped_at_cutoff"]
    saves = [part_path(parts_dir, base, cp["part"]) for cp in prog["checkpoints"]]
    return st, saves, "".join(pending)


def write_stats(path, ym, st, extra_lines=()):
    t = st["tally"]
    kept = {k: n for k, n in t.items() if k.startswith("kept|")}
    would = {k: n for k, n in t.items() if k.startswith("would|")}
    skips = {k: n for k, n in t.items() if k.startswith("skip|")}
    lines = [
        "Lichess extract stats",
        f"month:            {ym}",
        f"source:           {st['source']}",
        f"written:          {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        f"filters:          {st.get('filters') or filters_text()}",
        f"games read:       {st['read']:,}",
        f"games kept:       {st['kept']:,}",
        f"game dates:       {st['first_date']} .. {st['last_date']}",
        f"time:             {st['minutes']:.1f} min over {st['sessions']} run(s)",
    ] + list(extra_lines)

    def by_cat(d):
        c = Counter()
        for k, n in d.items():
            c[k.split("|")[1]] += n
        return c

    lines += ["", "Kept, by category and the LOWER-rated player's band:"]
    for k in sorted(kept, key=lambda k: (k.split("|")[1], k.split("|")[2])):
        _, cat, b = k.split("|")
        lines.append(f"   {cat:<15} {b:<10} {kept[k]:>10,}")
    for cat, n in sorted(by_cat(kept).items()):
        lines.append(f"   {cat:<15} {'total':<10} {n:>10,}")
    if would:
        lines += ["", "Would also pass every filter, but the category isn't in KEEP_CATEGORIES:"]
        for cat, n in sorted(by_cat(would).items()):
            lines.append(f"   {cat:<15} {n:>10,}")
    if skips:
        lines += ["", "Removed by the extra filters (rated, Elo thresholds already met):"]
        for k in sorted(skips):
            _, cat, why = k.split("|")
            lines.append(f"   {cat:<15} {why:<45} {skips[k]:>8,}")

    if DAYS_LIMIT:
        dim = days_in_month(ym)
        f_days = dim / DAYS_LIMIT
        f_bytes = (st["bytes_total"] / st["bytes_read"]) if st.get("bytes_total") and st.get("bytes_read") else None
        lines += ["", f"Full-month estimate ({ym} has {dim} days; this test read days 1-{DAYS_LIMIT}"
                      + (f", {100 / f_bytes:.1f}% of the file" if f_bytes else "") + "):"]
        rows = [("kept now", by_cat(kept))]
        if would:
            rows.append(("also possible", by_cat(would)))
        for label, c in rows:
            for cat, n in sorted(c.items()):
                est_d = n * f_days
                est_b = n * f_bytes if f_bytes else None
                lines.append(f"   {label:<14} {cat:<15} by days ~{est_d:>10,.0f} games"
                             + (f"   by file share ~{est_b:>10,.0f}" if est_b else ""))
        total = st["kept"] * f_days
        lines.append(f"   kept total by days ~{total:,.0f} games  ->  about "
                     f"{total * DB_KB_PER_GAME / 1e6:,.2f} GB in chessgames_v2 "
                     f"(at {DB_KB_PER_GAME} KB/game)")
        lines.append("   (by days assumes every day is alike; by file share assumes the kept")
        lines.append("    games are spread evenly through the file - the two should be close)")
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")


# --- merge mode: join the pieces of each month -------------------------------
def merge_pieces(merge_dir, out_dir):
    """Join piece zips found under merge_dir into one zip per month in out_dir.
    Returns a list of report lines."""
    found = {}
    for path in sorted(glob.glob(os.path.join(merge_dir, "**", "*_part*of*.zip"), recursive=True)):
        with zipfile.ZipFile(path) as z:
            names = [n for n in z.namelist() if n.endswith("_part.json")]
            if not names:
                print(f"   {path}: no _part.json inside - ignored")
                continue
            info = json.loads(z.read(names[0]))
        info["zip"] = path
        found.setdefault(info["month_base"], {})[info["part"]] = info

    report = []
    for month_base in sorted(found):
        pieces = found[month_base]
        n = next(iter(pieces.values()))["parts"]
        missing = [k for k in range(1, n + 1) if k not in pieces]
        problems = []
        if missing:
            problems.append(f"missing piece(s) {', '.join(map(str, missing))} of {n}")
        else:
            ordered = [pieces[k] for k in range(1, n + 1)]
            if any(p["parts"] != n for p in ordered):
                problems.append("pieces were cut into different numbers of parts")
            if len({p["filters"] for p in ordered}) > 1:
                problems.append("pieces were made with different filter settings")
            if ordered[0]["piece_start"] != 0:
                problems.append("piece 1 doesn't start at the beginning of the file")
            for a, b in zip(ordered, ordered[1:]):
                if a["piece_end"] != b["piece_start"]:
                    problems.append(f"piece {a['part']} ends at byte {a['piece_end']} but piece "
                                    f"{b['part']} starts at {b['piece_start']}")
            if ordered[-1]["piece_end"] is not None or not ordered[-1]["reached_eof"]:
                problems.append(f"piece {n} didn't read to the end of the file")
        if problems:
            msg = f"{month_base}: NOT joined - " + "; ".join(problems)
            print("   " + msg)
            report.append(msg)
            continue

        ym = ordered[0]["month"]
        work = os.path.join(WORK_DIR, month_base)
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(work)
        pgn_path = os.path.join(work, month_base + ".pgn")
        stats_path = os.path.join(work, month_base + "_stats.txt")
        games_in_pieces = 0
        with open(pgn_path, "wb") as out:
            for p in ordered:
                with zipfile.ZipFile(p["zip"]) as z:
                    pgn_name = [x for x in z.namelist() if x.endswith(".pgn")][0]
                    with z.open(pgn_name) as f:
                        shutil.copyfileobj(f, out, 1 << 20)
                games_in_pieces += p["kept"]

        st = {"read": sum(p["read"] for p in ordered),
              "kept": games_in_pieces,
              "tally": sum((Counter(p["tally"]) for p in ordered), Counter()),
              "first_date": min((p["first_date"] for p in ordered if p["first_date"]), default=None),
              "last_date": max((p["last_date"] for p in ordered if p["last_date"]), default=None),
              "minutes": sum(p["minutes"] for p in ordered),
              "sessions": n,
              "source": ordered[0]["source"],
              "filters": ordered[0]["filters"],
              "bytes_read": ordered[-1]["bytes_total"], "bytes_total": ordered[-1]["bytes_total"]}
        longest = max(p["minutes"] for p in ordered)
        extra = [f"pieces:           {n}, run at the same time; longest piece {longest:.1f} min "
                 f"(time above = all pieces added up)"]
        for p in ordered:
            extra.append(f"   piece {p['part']:>2}: bytes {p['piece_start']:>15,} .. "
                         f"{p['piece_end'] if p['piece_end'] is not None else p['bytes_total']:>15,}"
                         f"  {p['read']:>11,} read  {p['kept']:>8,} kept  {p['minutes']:6.1f} min")
        if WRITE_STATS:
            write_stats(stats_path, ym, st, extra)

        zip_path = os.path.join(out_dir, month_base + ".zip")
        tmp_zip = zip_path + ".part"
        with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_DEFLATED) as z:
            z.write(pgn_path, arcname=month_base + ".pgn")
            if WRITE_STATS:
                z.write(stats_path, arcname=month_base + "_stats.txt")
        os.replace(tmp_zip, zip_path)
        shutil.rmtree(work, ignore_errors=True)
        msg = (f"{month_base}: joined {n} pieces - {st['kept']:,} games kept of {st['read']:,} "
               f"read -> {os.path.basename(zip_path)} ({os.path.getsize(zip_path) / 1e6:.1f} MB)")
        print("   " + msg)
        report.append(msg)
    if not found:
        report.append("no piece zips found")
        print("   no piece zips found under " + merge_dir)
    return report


# --- main --------------------------------------------------------------------
def main():
    try:
        from google.colab import drive
        drive.mount("/content/drive")
        out_dir = os.path.join("/content/drive/MyDrive", DRIVE_SUBFOLDER)
    except ImportError:                       # not in Colab: your PC or GitHub Actions
        out_dir = os.path.abspath(DRIVE_SUBFOLDER)
    global WORK_DIR
    if WORK_DIR is None:
        WORK_DIR = ("/content/lichess_work" if out_dir.startswith("/content/drive")
                    else os.path.abspath("lichess_work"))
    parts_dir = os.path.join(out_dir, PARTS_SUBFOLDER)
    os.makedirs(parts_dir, exist_ok=True)
    os.makedirs(WORK_DIR, exist_ok=True)

    if MERGE_DIR:
        print(f"Joining pieces found under {MERGE_DIR} -> {out_dir}")
        report = merge_pieces(MERGE_DIR, out_dir)
        with open(os.path.join(out_dir, "merge_report.txt"), "w", encoding="utf-8") as f:
            f.write("\n".join(report) + "\n")
        return

    if PART is not None:
        if not (isinstance(PART, int) and isinstance(PARTS, int) and 1 <= PART <= PARTS):
            raise SystemExit(f"PART must be a whole number from 1 to PARTS (got {PART} of {PARTS})")
        if DAYS_LIMIT and PARTS > 1:
            raise SystemExit("DAYS_LIMIT test mode reads the start of the month only - "
                             "use it without PARTS")

    months = months_between(START_MONTH, END_MONTH)
    print(f"Months: {', '.join(months)}" + (f"   piece {PART} of {PARTS}" if PART else ""))
    print(f"Finished zips go to: {out_dir}")
    print(f"Saves while running: {parts_dir}")
    summary = []

    for ym in months:
        month_base = f"{OUTPUT_PREFIX}_{ym}" + (f"_days01-{DAYS_LIMIT:02d}" if DAYS_LIMIT else "")
        base = month_base + (f"_part{PART}of{PARTS}" if PART else "")
        zip_path = os.path.join(out_dir, base + ".zip")
        progress_path = os.path.join(parts_dir, base + "_progress.json")
        if SKIP_DONE_MONTHS and os.path.exists(zip_path):
            print(f"\n== {base}: already done ({zip_path}) - skipping")
            summary.append((base, "skipped (zip exists)"))
            continue

        print(f"\n== {base}   started {time.strftime('%Y-%m-%d %H:%M:%S')} UTC")
        try:
            st, saves, last_text = run_month(ym, base, parts_dir, progress_path, PART, PARTS)
        except FileNotFoundError as e:
            print(f"   {e} - skipping this month")
            summary.append((base, "not published"))
            continue
        except KeyboardInterrupt:
            print(f"\n   {now()}  Stopped by you. Everything up to the last save is kept; "
                  f"run again to continue.")
            summary.append((base, "stopped - run again to continue"))
            break

        # join the saves (+ the games after the last save) into one PGN
        pgn_path = os.path.join(WORK_DIR, base + ".pgn")
        stats_path = os.path.join(WORK_DIR, base + "_stats.txt")
        json_path = os.path.join(WORK_DIR, base + "_part.json")
        with open(pgn_path, "w", encoding="utf-8", newline="\n") as out:
            for p in saves:
                with open(p, encoding="utf-8") as f:
                    shutil.copyfileobj(f, out)
            out.write(last_text)
        if WRITE_STATS:
            extra = []
            if PART:
                extra = [f"piece:            {PART} of {PARTS}, bytes {st['piece_start']:,} .. "
                         f"{st['piece_end'] if st['piece_end'] is not None else st['bytes_total']:,}"]
            write_stats(stats_path, ym, st, extra)
            with open(stats_path, encoding="utf-8") as f:
                print("\n" + f.read())
        if PART:
            info = {"month": ym, "month_base": month_base, "part": PART, "parts": PARTS,
                    "piece_start": st["piece_start"], "piece_end": st["piece_end"],
                    "reached_eof": st["reached_eof"] or bool(DAYS_LIMIT), "bytes_total": st["bytes_total"],
                    "read": st["read"], "kept": st["kept"], "tally": dict(st["tally"]),
                    "first_date": st["first_date"], "last_date": st["last_date"],
                    "minutes": st["minutes"], "source": st["source"], "filters": filters_text(),
                    "skipped_lead_bytes": st["skipped_lead_bytes"]}
            with open(json_path, "w", encoding="utf-8") as f:
                json.dump(info, f, indent=1)

        # zip in the work folder, copy under a temporary name, then rename -
        # a half-copied zip is never mistaken for a finished month
        tmp_zip = os.path.join(WORK_DIR, base + ".zip.part")
        with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_DEFLATED) as z:
            z.write(pgn_path, arcname=base + ".pgn")
            if WRITE_STATS:
                z.write(stats_path, arcname=base + "_stats.txt")
            if PART:
                z.write(json_path, arcname=base + "_part.json")
        shutil.copyfile(tmp_zip, zip_path + ".part")
        os.replace(zip_path + ".part", zip_path)

        for p in saves + [progress_path, pgn_path, stats_path, json_path, tmp_zip]:
            try:
                os.remove(p)
            except OSError:
                pass

        mb = os.path.getsize(zip_path) / 1e6
        print(f"   {now()}  kept {st['kept']:,} of {st['read']:,} games in {st['minutes']:.1f} min"
              f"  ->  {zip_path} ({mb:.1f} MB)")
        summary.append((base, f"{st['kept']:,} games, {st['minutes']:.0f} min, {mb:.1f} MB zip"))
        if AUTO_DOWNLOAD:
            try:
                from google.colab import files
                files.download(zip_path)
                print(f"   download started: {os.path.basename(zip_path)}")
            except Exception as e:
                print(f"   auto-download didn't work ({e}) - get it from Drive")

    print("\n== Summary")
    for name, note in summary:
        print(f"   {name}: {note}")


if __name__ == "__main__":
    main()
