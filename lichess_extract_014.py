"""
lichess_extract_014.py

Changes in this version (vs 013):
  - Pieces now OVERLAP on purpose, and the join removes the games read twice.
    Nothing depends any more on two pieces agreeing on an exact boundary.
      * The file size is known, so each piece's share is an exact byte range:
        piece k of n covers bytes size*(k-1)/n .. size*k/n.
      * The file is a chain of zstd "frames" (compressed chunks that can each
        be decompressed on their own, but only from their first byte). A piece
        starts at the nearest frame start AT OR BEFORE the beginning of its
        share, and skips the half game it lands in.
      * It reads until it has passed the end of its share, finishes the frame
        it is in and the game it is in, then stops. So it always reads a
        little into the next piece's share.
      * A frame start is only accepted after decompressing the whole frame:
        it must decompress without error into plain PGN text and end exactly
        where the next frame marker begins. (The 4-byte frame marker can also
        appear by chance inside compressed data; such a fake can't pass.)
      * Each piece lists the games it read near its two ends (by Lichess
        address). The join keeps one copy of each game, corrects the counts
        for games read twice, and refuses to publish a month if two
        neighbouring pieces share no games (which would mean a gap).
  - No checkpoint saves inside a piece (pieces are short; a failed piece is
    simply run again). Whole-month runs (PART = None) still save and resume.

Version 012/013 history: 012 added PART / PARTS pieces and the MERGE_DIR join;
013 tried exact game-named boundaries. Both are replaced by the overlap above.

Unchanged from 011: runs in Colab (saves to Google Drive), on your computer
or on GitHub Actions; any setting can be overridden with LX_<SETTING>; the
classical filter (rated, classical, higher Elo >= 1800, lower >= 1700, no
bots, no provisional ratings, no abandoned games, >= 20 plies); DAYS_LIMIT
test mode (with 1 piece only).

Settings for pieces:
  PART = k, PARTS = n   run piece k of n of each month (GitHub sets these)
  MERGE_DIR = folder    don't download: join the piece zips found in the folder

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
BOUNDARY_SCAN_MB = 512           # give up if no frame start is found this far before a cut
FRAME_CHECK_MB = 512             # longest frame accepted when checking a frame start
ZONE_MARGIN_MB = 16              # pieces list the games they read within this far of a
                                 # neighbour's start, so the join can find the overlap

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
import hashlib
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


# --- pieces: finding frame starts ------------------------------------------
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


PGN_ALLOWED = bytes([9, 10, 13]) + bytes(range(32, 256))   # tab, newline, CR, printable, UTF-8


def is_plain_text(text):
    """True if text has no control characters other than tab / newline / CR."""
    return bool(text) and not text.translate(None, PGN_ALLOWED)


def game_header(game):
    """A game's header lines (everything before the blank line)."""
    cut = game.find(b"\n\n")
    return bytes(game if cut < 0 else game[:cut])


def game_id(header):
    """A game's identity: its Site value (the Lichess address, unique per game),
    or, if a game has no Site line, its whole header."""
    m = re.search(rb'\[Site "([^"]*)"\]', header)
    return m.group(1).decode("utf-8", "replace") if m else \
        "header:" + hashlib.sha1(header).hexdigest()


def verify_frame_start(session, url, pos, total):
    """Is there a genuine zstd frame starting at byte `pos`? The 4-byte frame
    marker can also appear by chance inside a frame's compressed data, so this
    decompresses the WHOLE frame from `pos` and requires (1) it decompresses
    without error, (2) the result is plain PGN text, and (3) the frame ends
    exactly where the next frame marker begins (or at the end of the file).
    Returns the byte where that frame ends, or None if `pos` isn't genuine."""
    dobj = zstandard.ZstdDecompressor(max_window_size=2 ** 31).decompressobj()
    fed = 0
    step = 4 << 20
    limit = FRAME_CHECK_MB << 20
    while True:
        if fed >= limit:
            return None                          # implausibly long frame - treat as not genuine
        chunk = fetch_range(session, url, pos + fed, step)
        if not chunk:
            return None                          # file ended inside the frame
        try:
            out = dobj.decompress(chunk)
        except zstandard.ZstdError:
            return None
        if out and not is_plain_text(out):
            return None
        fed += len(chunk)
        if dobj.eof:
            end = pos + fed - len(dobj.unused_data)
            if end >= total:
                return end
            after = dobj.unused_data[:4]
            if len(after) < 4:
                after = fetch_range(session, url, end, 4)
            skippable = len(after) == 4 and after[1:] == b"\x2a\x4d\x18" and 0x50 <= after[0] <= 0x5F
            return end if (after == ZSTD_MAGIC or skippable) else None
        step = min(step * 2, 32 << 20)


def frame_start_at_or_before(url, pos, total):
    """The nearest genuine frame start at or before byte `pos`, searching
    backwards. Returns (frame_start, frame_end)."""
    if pos <= 0:
        return 0, None
    session = requests.Session()
    back = 8 << 20
    tried = set()
    while True:
        lo = max(0, pos - back)
        window = fetch_range(session, url, lo, pos - lo + 4)
        cands = []
        i = window.find(ZSTD_MAGIC)
        while i >= 0:
            if lo + i <= pos:
                cands.append(lo + i)
            i = window.find(ZSTD_MAGIC, i + 1)
        for c in reversed(cands):                # nearest first
            if c in tried:
                continue
            tried.add(c)
            end = verify_frame_start(session, url, c, total)
            if end is not None:
                return c, end
        if lo == 0:
            raise IOError(f"no genuine frame start found before byte {pos:,}")
        if back >= (BOUNDARY_SCAN_MB << 20):
            raise IOError(f"no genuine frame start within {BOUNDARY_SCAN_MB} MB before byte {pos:,}")
        back *= 2


def first_game_start(text):
    """Index where the first complete game begins in text that starts at a
    frame in the middle of the file, or None if no game starts in it yet."""
    if text.startswith(GAME_START[1:]):
        return 0
    i = text.find(GAME_START)
    return None if i < 0 else i + 1


def classify(h, moves_clean, keep_cats, tally_cats, bad_terms):
    """Filter one game. Returns (keep, tally key or None). Every candidate game
    (rated, a tallied category, Elo thresholds met) gets a tally key saying
    what happened to it."""
    if not h.get(b"Event", b"").startswith(b"Rated"):
        return False, None
    cat = time_category(h.get(b"TimeControl", b""))
    if cat not in tally_cats:
        return False, None
    we_raw, be_raw = h.get(b"WhiteElo", b""), h.get(b"BlackElo", b"")
    we, be = to_int(we_raw), to_int(be_raw)
    if we is None or be is None:
        # "1500?" / "?" style ratings: count if the numbers would have passed
        wn, bn = to_int(we_raw.rstrip(b"?")), to_int(be_raw.rstrip(b"?"))
        if wn and bn and max(wn, bn) >= MIN_ELO_HIGH and min(wn, bn) >= MIN_ELO_LOW:
            return False, f"skip|{cat}|provisional (rating not a plain number)"
        return False, None
    hi, lo = max(we, be), min(we, be)
    if hi < MIN_ELO_HIGH or lo < MIN_ELO_LOW:
        return False, None
    if EXCLUDE_BOTS and b"BOT" in (h.get(b"WhiteTitle"), h.get(b"BlackTitle")):
        return False, f"skip|{cat}|bot"
    if PROVISIONAL_DIFF is not None:
        diffs = [to_int(h.get(k)) for k in (b"WhiteRatingDiff", b"BlackRatingDiff")]
        if any(d is not None and abs(d) > PROVISIONAL_DIFF for d in diffs):
            return False, f"skip|{cat}|provisional (rating change > {PROVISIONAL_DIFF})"
    if h.get(b"Termination") in bad_terms:
        return False, f"skip|{cat}|termination {h.get(b'Termination').decode()}"
    if count_plies(moves_clean) < MIN_PLIES:
        return False, f"skip|{cat}|under {MIN_PLIES} plies"
    if cat not in keep_cats:
        return False, f"would|{cat}|{band(lo)}"       # passes, but category not kept
    return True, f"kept|{cat}|{band(lo)}"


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


# --- one whole month ---------------------------------------------------------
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


def run_month(ym, base, parts_dir, progress_path):
    """Stream one whole monthly dump, saving kept games in checkpoint files.
    Returns (stats dict, list of save paths, text after the last save)."""
    url = URL_TEMPLATE.format(ym=ym)
    keep_cats = set(KEEP_CATEGORIES)
    tally_cats = set(TALLY_CATEGORIES) | keep_cats
    bad_terms = {t.encode() for t in EXCLUDE_TERMINATIONS}
    cutoff = f"{ym[:4]}.{ym[5:7]}.{DAYS_LIMIT:02d}" if DAYS_LIMIT else None

    st = {"read": 0, "kept": 0, "tally": Counter(), "first_date": None, "last_date": None,
          "seconds_before": 0.0, "sessions": 1, "stopped_at_cutoff": False, "past_cutoff": 0}
    prog = {"format": PROGRESS_FORMAT, "month": ym, "url": url,
            "filters": filters_text(), "checkpoints": []}
    start_pos, carry, skip_until = 0, b"", 0

    last = None
    if os.path.exists(progress_path):
        last, prog = load_progress(progress_path, parts_dir, base)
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
            print(f"   resuming after save {last['part']}: {st['read']:,} games read, "
                  f"{st['kept']:,} kept, continuing from byte {start_pos:,}")
        else:
            skip_until = st["read"]
            st["read"] = 0          # counts up again from the start; the first
                                    # skip_until games are passed over unsaved
            print(f"   resuming after save {last['part']}: this file has no restart points, so "
                  f"re-reading from the start and skipping the first {skip_until:,} games")

    src = ResumableDownload(url, start_pos)
    print(f"   file size {src.total / 1e9:.1f} GB (compressed)" if src.total else "   file size unknown")
    dctx = zstandard.ZstdDecompressor(max_window_size=2 ** 31)
    splitter = GameSplitter(carry)

    t0 = time.time()
    session_start_pos = start_pos
    next_progress = (st["read"] // PROGRESS_EVERY + 1) * PROGRESS_EVERY
    pending = []                                     # kept games not yet saved
    last_save_pos = start_pos
    saw_frame_boundary = False
    warned_no_frames = False
    skip_done = False
    part_no = (last["part"] if last else 0)
    ckpt_bytes = CHECKPOINT_MB * 1_000_000

    def decide(h, moves_clean):
        keep, key = classify(h, moves_clean, keep_cats, tally_cats, bad_terms)
        if key:
            st["tally"][key] += 1
        return keep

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
        pct = f"{100 * src.pos / src.total:5.1f}%" if src.total else "  ?  "
        rate = (src.pos - session_start_pos) / 1e6 / max(time.time() - t0, 1e-6)
        bycat = Counter()
        for k, n in st["tally"].items():
            if k.startswith("kept|"):
                bycat[k.split("|")[1]] += n
        cats = ", ".join(f"{c} {n:,}" for c, n in sorted(bycat.items()))
        print(f"   {now()}  {ym}  {st['read']:>12,} games read  kept {st['kept']:,}"
              f"{' (' + cats + ')' if cats else ''}  {st['last_date'] or ''}  "
              f"{mb:,.0f} MB ({pct})  {rate:.1f} MB/s")

    try:
        for data, next_frame_pos in decompress_frames(src, dctx):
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
                if not saw_frame_boundary:
                    saw_frame_boundary = True
                    print(f"   {now()}  restart points found in this file - a disconnect "
                          f"will resume from the last save")
                if next_frame_pos - last_save_pos >= ckpt_bytes and st["read"] >= skip_until:
                    save(next_frame_pos)
            elif src.pos - last_save_pos >= 2 * ckpt_bytes and st["read"] >= skip_until:
                # no frame boundary for a long stretch: save anyway; a resume
                # from this save re-reads from the start, skipping saved games
                if not saw_frame_boundary and not warned_no_frames:
                    warned_no_frames = True
                    print(f"   {now()}  no restart points found so far - saves are still made, "
                          f"but a resume will re-read the month from the start")
                save(None)

        if not st["stopped_at_cutoff"]:
            for g in splitter.finish():
                handle_game(g)
    finally:
        src.close()

    st["minutes"] = (st["seconds_before"] + time.time() - t0) / 60
    st["source"] = url
    st["bytes_read"] = src.pos
    st["bytes_total"] = src.total
    saves = [part_path(parts_dir, base, cp["part"]) for cp in prog["checkpoints"]]
    return st, saves, "".join(pending)


def run_piece(ym, part, parts):
    """Read piece `part` of `parts` of one monthly dump.
    The file is cut at exact byte positions (size x k / parts). The piece
    starts at the nearest genuine frame start AT OR BEFORE its cut, and reads
    until it has passed the next cut, finishes the frame it is in and the game
    it is in, then stops. So neighbouring pieces always overlap a little; the
    join removes the games read twice.
    Returns (stats dict, list of kept-game texts, piece info for the join)."""
    url = URL_TEMPLATE.format(ym=ym)
    keep_cats = set(KEEP_CATEGORIES)
    tally_cats = set(TALLY_CATEGORIES) | keep_cats
    bad_terms = {t.encode() for t in EXCLUDE_TERMINATIONS}
    margin = ZONE_MARGIN_MB << 20
    cutoff = f"{ym[:4]}.{ym[5:7]}.{DAYS_LIMIT:02d}" if DAYS_LIMIT else None   # test mode (1 piece)

    total = file_size(url)
    cut_start = total * (part - 1) // parts
    cut_end = total * part // parts             # = total for the last piece
    print(f"   {now()}  piece {part} of {parts}: its share is bytes {cut_start:,} .. {cut_end:,} "
          f"of {total:,}")
    start, first_frame_end = 0, None
    if part > 1:
        start, first_frame_end = frame_start_at_or_before(url, cut_start, total)
        print(f"   {now()}  starts at the frame beginning at byte {start:,} "
              f"({(cut_start - start) / 1e6:.1f} MB before its share)")
    next_start = None
    if part < parts:
        next_start, _ = frame_start_at_or_before(url, cut_end, total)
        print(f"   {now()}  the next piece starts at byte {next_start:,}; this piece reads past "
              f"{cut_end:,} and stops at the end of that frame")
    # Overlap lists (for the join): "head" = games read from this piece's start
    # until a frame ending at least `margin` past the start of its share has
    # been read (the previous piece stops at the first frame end past that
    # point); "tail" = games read from `margin` before the next piece's start.
    head_open = part > 1
    tail_from = (next_start - margin) if next_start is not None else None

    st = {"read": 0, "kept": 0, "tally": Counter(), "first_date": None, "last_date": None,
          "past_cutoff": 0, "stopped_at_cutoff": False}
    head, tail = {}, {}                       # game id -> tally key, in the overlap zones
    kept_texts = []
    first_id = None

    src = ResumableDownload(url, start)
    dctx = zstandard.ZstdDecompressor(max_window_size=2 ** 31)
    splitter = GameSplitter()
    skipping_lead = part > 1
    lead = bytearray()
    finishing = False
    t0 = time.time()
    next_progress = PROGRESS_EVERY

    def handle_game(g):
        nonlocal first_id
        cut = g.find(b"\n\n")
        head_bytes, moves = (g, b"") if cut < 0 else (g[:cut], g[cut + 2:])
        hl = [l.rstrip(b"\r") for l in head_bytes.split(b"\n") if l.startswith(b"[")]
        h = parse_headers(hl)
        gid = game_id(b"\n".join(hl))
        if first_id is None:
            first_id = gid
        st["read"] += 1
        d = h.get(b"UTCDate", b"").decode("ascii", "replace")
        if cutoff and d > cutoff:
            st["read"] -= 1
            st["past_cutoff"] += 1                # dumps are in date order; a few
            if st["past_cutoff"] >= 5000:         # stragglers are tolerated
                st["stopped_at_cutoff"] = True
            return
        if d:
            st["first_date"] = d if st["first_date"] is None else min(st["first_date"], d)
            st["last_date"] = d if st["last_date"] is None else max(st["last_date"], d)
        mv = clean_movetext(moves.decode("utf-8", "replace"))
        keep, key = classify(h, mv, keep_cats, tally_cats, bad_terms)
        if key:
            st["tally"][key] += 1
        if keep:
            hdr = "\n".join(l.decode("utf-8", "replace") for l in hl)
            kept_texts.append(f"{hdr}\n\n{mv}\n\n")
            st["kept"] += 1
        # src.pos is at or a little past where this game sits in the file
        if head_open:
            head[gid] = key or ""
        if tail_from is not None and src.pos >= tail_from:
            tail[gid] = key or ""

    def progress_line():
        goal = cut_end - start
        pct = 100 * (src.pos - start) / goal if goal else 100.0
        rate = (src.pos - start) / 1e6 / max(time.time() - t0, 1e-6)
        print(f"   {now()}  {ym} {part}/{parts}  {st['read']:>12,} games read  kept {st['kept']:,}  "
              f"{st['last_date'] or ''}  {src.pos / 1e6:,.0f} MB (piece {min(pct, 100):5.1f}%)  "
              f"{rate:.1f} MB/s")

    try:
        for data, next_frame_pos in decompress_frames(src, dctx):
            if skipping_lead:
                lead.extend(data)
                i = first_game_start(bytes(lead))
                if i is None:
                    if len(lead) > (256 << 20):
                        raise IOError("no game start found in the first 256 MB of the piece")
                    continue
                data = bytes(lead[i:])
                lead = bytearray()
                skipping_lead = False

            games = splitter.feed(data)
            for g in games:
                handle_game(g)
                if st["read"] >= next_progress:
                    progress_line()
                    next_progress += PROGRESS_EVERY
                if st["stopped_at_cutoff"]:
                    break
            if st["stopped_at_cutoff"]:
                print(f"   {now()}  reached the end of day {DAYS_LIMIT} - stopping this test month")
                break
            if finishing and games:
                break                          # the game in progress at the frame end is finished
            if head_open and next_frame_pos is not None and next_frame_pos >= cut_start + margin:
                head_open = False
            if (not finishing and next_start is not None and next_frame_pos is not None
                    and next_frame_pos >= cut_end):
                finishing = True               # passed the next cut, at the end of a frame
                print(f"   {now()}  passed the end of its share at byte {next_frame_pos:,} - "
                      f"finishing the last game")
        else:
            for g in splitter.finish():        # end of the file
                handle_game(g)
    finally:
        src.close()

    progress_line()
    st["minutes"] = (time.time() - t0) / 60
    st["sessions"] = 1
    st["source"] = url
    st["bytes_total"] = total
    st["bytes_read"] = src.pos
    reached_end = (next_start is None) or finishing
    if next_start is not None and not finishing:
        raise IOError("the file ended before this piece reached the end of its share")
    info = {"month": ym, "part": part, "parts": parts, "bytes_total": total,
            "cut_start": cut_start, "cut_end": cut_end, "start": start, "stopped_at": src.pos,
            "next_start": next_start, "reached_end": reached_end,
            "read": st["read"], "kept": st["kept"], "tally": dict(st["tally"]),
            "first_date": st["first_date"], "last_date": st["last_date"],
            "minutes": st["minutes"], "source": url, "filters": filters_text(),
            "first_id": first_id, "head": head, "tail": tail}
    return st, kept_texts, info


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
    """Join piece zips found under merge_dir into one zip per month in out_dir,
    removing the games that neighbouring pieces both read. Returns report lines."""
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
        ordered = []
        if missing:
            problems.append(f"missing piece(s) {', '.join(map(str, missing))} of {n}")
        else:
            ordered = [pieces[k] for k in range(1, n + 1)]
            if any(p["parts"] != n for p in ordered):
                problems.append("pieces were cut into different numbers of parts")
            if len({p["filters"] for p in ordered}) > 1:
                problems.append("pieces were made with different filter settings")
            if len({p["bytes_total"] for p in ordered}) > 1:
                problems.append("pieces saw different file sizes (the file changed?)")
            if ordered[0]["start"] != 0:
                problems.append("piece 1 doesn't start at the beginning of the file")
            for a, b in zip(ordered, ordered[1:]):
                if not a["reached_end"]:
                    problems.append(f"piece {a['part']} didn't reach the end of its share")
                elif b["first_id"] not in a["tail"]:
                    problems.append(f"pieces {a['part']} and {b['part']} didn't overlap - games "
                                    f"between them may be missing")
            if ordered[-1]["next_start"] is not None or not ordered[-1]["reached_end"]:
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

        # games, in file order; drop the ones the previous piece already has
        written = 0
        dup_kept_skipped = []
        with open(pgn_path, "w", encoding="utf-8", newline="\n") as out:
            prev_tail = {}
            for p in ordered:
                with zipfile.ZipFile(p["zip"]) as z:
                    pgn_name = [x for x in z.namelist() if x.endswith(".pgn")][0]
                    text = z.read(pgn_name)
                sp = GameSplitter()
                games = sp.feed(text) + sp.finish()
                skipped = 0
                for g in games:
                    if prev_tail and game_id(game_header(g)) in prev_tail:
                        skipped += 1
                        continue
                    out.write(g.decode("utf-8").rstrip("\n") + "\n\n")
                    written += 1
                dup_kept_skipped.append(skipped)
                prev_tail = p["tail"]

        # stats: add up the pieces, then take off the games counted twice
        read = sum(p["read"] for p in ordered)
        tally = sum((Counter(p["tally"]) for p in ordered), Counter())
        dup_read = 0
        dup_kept_from_zones = 0
        for a, b in zip(ordered, ordered[1:]):
            both = set(a["tail"]) & set(b["head"])
            dup_read += len(both)
            for gid in both:
                key = a["tail"][gid]
                if key:
                    tally[key] -= 1
                    if key.startswith("kept|"):
                        dup_kept_from_zones += 1
        tally = +tally                                   # drop zero counts
        st = {"read": read - dup_read,
              "kept": written,
              "tally": tally,
              "first_date": min((p["first_date"] for p in ordered if p["first_date"]), default=None),
              "last_date": max((p["last_date"] for p in ordered if p["last_date"]), default=None),
              "minutes": sum(p["minutes"] for p in ordered),
              "sessions": n,
              "source": ordered[0]["source"],
              "filters": ordered[0]["filters"],
              "bytes_read": ordered[-1]["stopped_at"], "bytes_total": ordered[-1]["bytes_total"]}
        longest = max(p["minutes"] for p in ordered)
        extra = [f"pieces:           {n}, run at the same time; longest piece {longest:.1f} min "
                 f"(time above = all pieces added up)",
                 f"overlap:          {dup_read:,} games were read by two neighbouring pieces and "
                 f"counted once ({sum(dup_kept_skipped):,} of them kept games)"]
        if sum(dup_kept_skipped) != dup_kept_from_zones:
            extra.append(f"NOTE:             duplicate check mismatch ({sum(dup_kept_skipped):,} kept "
                         f"games dropped vs {dup_kept_from_zones:,} in the overlap lists) - the "
                         f"read/skip counts may be off slightly; the games themselves are fine")
        for p in ordered:
            extra.append(f"   piece {p['part']:>2}: bytes {p['start']:>15,} .. {p['stopped_at']:>15,}"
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
        msg = (f"{month_base}: joined {n} pieces - {written:,} games kept of {st['read']:,} read "
               f"({dup_read:,} read twice in overlaps, counted once) -> {os.path.basename(zip_path)} "
               f"({os.path.getsize(zip_path) / 1e6:.1f} MB)")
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
        pgn_path = os.path.join(WORK_DIR, base + ".pgn")
        stats_path = os.path.join(WORK_DIR, base + "_stats.txt")
        json_path = os.path.join(WORK_DIR, base + "_part.json")
        saves = []
        try:
            if PART:
                st, kept_texts, info = run_piece(ym, PART, PARTS)
            else:
                st, saves, last_text = run_month(ym, base, parts_dir, progress_path)
        except FileNotFoundError as e:
            print(f"   {e} - skipping this month")
            summary.append((base, "not published"))
            continue
        except KeyboardInterrupt:
            print(f"\n   {now()}  Stopped by you." + ("" if PART else
                  " Everything up to the last save is kept; run again to continue."))
            summary.append((base, "stopped"))
            break

        # the kept games -> one PGN
        with open(pgn_path, "w", encoding="utf-8", newline="\n") as out:
            if PART:
                out.write("".join(kept_texts))
            else:
                for p in saves:
                    with open(p, encoding="utf-8") as f:
                        shutil.copyfileobj(f, out)
                out.write(last_text)
        if WRITE_STATS:
            extra = []
            if PART:
                extra = [f"piece:            {PART} of {PARTS}, read bytes {info['start']:,} .. "
                         f"{info['stopped_at']:,} (its share: {info['cut_start']:,} .. "
                         f"{info['cut_end']:,})"]
            write_stats(stats_path, ym, st, extra)
            with open(stats_path, encoding="utf-8") as f:
                print("\n" + f.read())
        if PART:
            info["month_base"] = month_base
            if DAYS_LIMIT:
                info["reached_end"] = True
            with open(json_path, "w", encoding="utf-8") as f:
                json.dump(info, f)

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
