"""
lichess_extract_011.py

Changes in this version (vs 010):
  - RUNS IN THREE PLACES with no edits: Google Colab (saves to Google Drive,
    as before), your own computer, and GitHub Actions (see
    .github/workflows/lichess_extract.yml). Outside Colab, output goes to a
    local folder "lichess_out" next to where the script is run.
  - Any setting can be overridden by an environment variable named
    LX_<SETTING>, e.g. LX_START_MONTH=2026-03. The GitHub workflow uses this
    to give each parallel job its own month.
  - Defaults are now the classical extract: classical only, higher-rated
    player >= 1800, lower-rated >= 1700, whole month (DAYS_LIMIT = None),
    files named classical_<YYYY-MM>.zip.

Changes in version 010 (vs 009):
  - NEW FILTER, for strong slower games (instead of the Lion / Black-wins one):
      * rated games only (Event starts with "Rated")
      * time-control category from the TimeControl tag, the way Lichess does it:
        estimated seconds = initial + 40 x increment
          bullet < 180 <= blitz < 480 <= rapid < 1500 <= classical;
          "-" (no clock) = correspondence
        kept categories: KEEP_CATEGORIES (default rapid + classical)
      * higher-rated player >= MIN_ELO_HIGH (2000), lower-rated >= MIN_ELO_LOW (1800)
      * no bots (WhiteTitle / BlackTitle "BOT")
      * no provisional ratings - see PROVISIONAL below
      * no Abandoned / Rules infraction / Unterminated games
      * at least MIN_PLIES half-moves
  - TEST MODE: DAYS_LIMIT = 3 reads only the first 3 days of the month, then
    stops and writes a volume estimate for the whole month: games kept per
    category and rating band, what each extra filter removed, and the
    projected full-month count and database size. The test's files get a
    "_days01-03" tag, so a later full run of the same month starts fresh.
    DAYS_LIMIT = None = whole month, exactly like 009.
  - Progress lines also show how many games are kept per category.

PROVISIONAL
  The monthly dumps write plain numbers for WhiteElo/BlackElo; Lichess shows
  the "?" for provisional ratings on its website but the dump has no flag for
  it. The script therefore (1) skips any rating that isn't a plain number
  (e.g. "1500?" or "?"), and (2) treats a rating change of more than
  PROVISIONAL_DIFF points in one game (WhiteRatingDiff / BlackRatingDiff) as
  provisional - established players move a handful of points per game,
  provisional ones move tens or hundreds. The stats report how many games
  each rule removed, so you can judge the threshold from the test run.
  Set PROVISIONAL_DIFF = None to turn rule (2) off.

Unchanged from 009:
  - Saves to Google Drive as it goes (parts every ~CHECKPOINT_MB of download)
    and resumes from the last save if the tab or runtime dies - just run the
    cell again with the same settings.
      MyDrive/lichess_out/                  finished: <prefix>_<YYYY-MM>[_daysNN-NN].zip
      MyDrive/lichess_out/in_progress/      parts + progress file while running
  - Changed settings for a half-done month -> stops and says so.
  - Clean PGN out: headers kept; comments (%clk/%eval), "1..." numbers and
    annotation marks removed. Stats .txt inside each zip.
  - Reconnects after brief network drops. Clock time (UTC) on progress lines.

How to run in Colab: paste this whole file into one cell, edit the settings
block, run the cell, approve the Google Drive prompts.
"""

# =============================================================================
# SETTINGS - edit these
# =============================================================================

START_MONTH = "2026-06"          # first month, YYYY-MM
END_MONTH   = "2026-06"          # last month, YYYY-MM (inclusive)

DAYS_LIMIT = None                # TEST: read only days 1..N of each month, then estimate
                                 # the full month. None = the whole month.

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

DRIVE_SUBFOLDER = "lichess_out"  # finished zips go to MyDrive/<this>
PARTS_SUBFOLDER = "in_progress"  # parts + progress go to MyDrive/<DRIVE_SUBFOLDER>/<this>
WORK_DIR = None                  # scratch folder used for a few seconds while a finished
                                 # month is zipped; None = /content/lichess_work in Colab,
                                 # ./lichess_work elsewhere

CHECKPOINT_MB = 1000             # save a part about every this many MB of download
SKIP_DONE_MONTHS = True          # skip a month whose zip already exists
AUTO_DOWNLOAD = False            # also send each finished zip to your computer

PROGRESS_EVERY = 100_000         # print a progress line every N games read

URL_TEMPLATE = "https://database.lichess.org/standard/lichess_db_standard_rated_{ym}.pgn.zst"

NETWORK_RETRIES = 20             # reconnect attempts per network drop
READ_CHUNK = 1 << 20             # 1 MB per read

# =============================================================================
# CODE
# =============================================================================

import os
import ast


def _apply_env_overrides():
    """LX_<SETTING>=value overrides a setting above (used by GitHub Actions)."""
    text_settings = {"START_MONTH", "END_MONTH", "OUTPUT_PREFIX", "DRIVE_SUBFOLDER",
                     "PARTS_SUBFOLDER", "WORK_DIR", "URL_TEMPLATE"}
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
import json
import time
import base64
import shutil
import zipfile
import subprocess
from collections import Counter
from datetime import datetime, timezone

# zstandard decompresses the .zst dumps. Version 0.22+ is needed for the
# frame-by-frame reading that makes resuming possible (pip takes seconds).
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "zstandard>=0.22"])
import zstandard

# requests: streaming HTTP with Range support (preinstalled in Colab).
import requests

ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"        # first 4 bytes of every zstd frame
PROGRESS_FORMAT = 1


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


class GameSplitter:
    """Turns decompressed text into whole games. Text after the last
    '[Event ' is an unfinished game, held in .carry until more text arrives."""

    def __init__(self, carry=b""):
        self.carry = carry

    def feed(self, data):
        buf = self.carry + data
        idx = buf.rfind(b"\n[Event ")
        if idx < 0:
            self.carry = buf
            return []
        complete, self.carry = buf[:idx], buf[idx + 1:]
        games = []
        for i, piece in enumerate(complete.split(b"\n[Event ")):
            if i > 0:
                piece = b"[Event " + piece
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


# --- one month ---------------------------------------------------------------
def part_path(parts_dir, base, k):
    return os.path.join(parts_dir, f"{base}_part_{k:03d}.pgn")


def load_progress(progress_path, parts_dir, base):
    """Return the newest save whose part files are all complete on Drive
    (or None), plus the trimmed progress record."""
    with open(progress_path, encoding="utf-8") as f:
        prog = json.load(f)
    if prog.get("format") != PROGRESS_FORMAT:
        raise RuntimeError(f"{progress_path} is from a different script version")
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
        print(f"   part {good + 1} didn't fully reach Drive - stepping back to the save before it")
    prog["checkpoints"] = prog["checkpoints"][:good]
    return (prog["checkpoints"][-1] if good else None), prog


def run_month(ym, base, parts_dir, progress_path):
    """Stream one monthly dump, saving kept games to Drive in parts.
    Returns (stats dict, list of part paths)."""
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
    # remove part files newer than the save we resume from (leftovers)
    keep_parts = {part_path(parts_dir, base, cp["part"]) for cp in prog["checkpoints"]}
    for name in os.listdir(parts_dir):
        p = os.path.join(parts_dir, name)
        if name.startswith(base + "_part_") and p not in keep_parts:
            os.remove(p)

    if last:
        st.update(read=last["read"], kept=last["kept"], tally=Counter(last["tally"]),
                  first_date=last["first_date"], last_date=last["last_date"],
                  seconds_before=last["seconds"], sessions=last.get("sessions", 1) + 1,
                  past_cutoff=last.get("past_cutoff", 0))
        if last["resume_pos"] is not None:
            start_pos = last["resume_pos"]
            carry = base64.b64decode(last["carry_b64"])
            print(f"   resuming after part {last['part']}: {st['read']:,} games read, "
                  f"{st['kept']:,} kept, continuing from byte {start_pos:,}")
        else:
            skip_until = st["read"]
            st["read"] = 0          # counts up again from the start; the first
                                    # skip_until games are passed over unsaved
            print(f"   resuming after part {last['part']}: this file has no restart points, so "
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
        if st["read"] <= skip_until:              # already saved in an earlier part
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
        print(f"   {now()}  {ym}  saved part {part_no} to Drive "
              f"({prog['checkpoints'][-1]['part_games']:,} games)")

    try:
        for data, next_frame_pos in decompress_frames(src, dctx):
            for g in splitter.feed(data):
                handle_game(g)
                if st["read"] >= next_progress:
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
                    next_progress += PROGRESS_EVERY
                if st["stopped_at_cutoff"]:
                    break
            if st["stopped_at_cutoff"]:
                print(f"   {now()}  reached the end of day {DAYS_LIMIT} - stopping this test month")
                break

            if skip_until and not skip_done and st["read"] >= skip_until:
                skip_done = True                     # caught up with the saved games:
                last_save_pos = src.pos              # count the next part from here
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
                    print(f"   {now()}  no restart points found so far - parts are still saved, "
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
    parts = [part_path(parts_dir, base, cp["part"]) for cp in prog["checkpoints"]]
    return st, parts, "".join(pending)


def write_stats(path, ym, st):
    t = st["tally"]
    kept = {k: n for k, n in t.items() if k.startswith("kept|")}
    would = {k: n for k, n in t.items() if k.startswith("would|")}
    skips = {k: n for k, n in t.items() if k.startswith("skip|")}
    lines = [
        "Lichess extract stats",
        f"month:            {ym}",
        f"source:           {st['source']}",
        f"written:          {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        f"filters:          {filters_text()}",
        f"games read:       {st['read']:,}",
        f"games kept:       {st['kept']:,}",
        f"game dates:       {st['first_date']} .. {st['last_date']}",
        f"time:             {st['minutes']:.1f} min over {st['sessions']} run(s)",
    ]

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

    months = months_between(START_MONTH, END_MONTH)
    print(f"Months: {', '.join(months)}")
    print(f"Finished zips go to: {out_dir}")
    print(f"Parts while running: {parts_dir}")
    summary = []

    for ym in months:
        base = f"{OUTPUT_PREFIX}_{ym}" + (f"_days01-{DAYS_LIMIT:02d}" if DAYS_LIMIT else "")
        zip_path = os.path.join(out_dir, base + ".zip")
        progress_path = os.path.join(parts_dir, base + "_progress.json")
        if SKIP_DONE_MONTHS and os.path.exists(zip_path):
            print(f"\n== {ym}: already done ({zip_path}) - skipping")
            summary.append((ym, "skipped (zip exists)"))
            continue

        print(f"\n== {ym}   started {time.strftime('%Y-%m-%d %H:%M:%S')} UTC")
        try:
            st, parts, last_text = run_month(ym, base, parts_dir, progress_path)
        except FileNotFoundError as e:
            print(f"   {e} - skipping this month")
            summary.append((ym, "not published"))
            continue
        except KeyboardInterrupt:
            print(f"\n   {now()}  Stopped by you. Everything up to the last saved part is on "
                  f"Drive; run the cell again to continue.")
            summary.append((ym, "stopped - run again to continue"))
            break

        # join the parts (+ the games after the last save) into one PGN
        pgn_path = os.path.join(WORK_DIR, base + ".pgn")
        stats_path = os.path.join(WORK_DIR, base + "_stats.txt")
        with open(pgn_path, "w", encoding="utf-8", newline="\n") as out:
            for p in parts:
                with open(p, encoding="utf-8") as f:
                    shutil.copyfileobj(f, out)
            out.write(last_text)
        if WRITE_STATS:
            write_stats(stats_path, ym, st)
            with open(stats_path, encoding="utf-8") as f:
                print("\n" + f.read())

        # zip on the Colab disk, copy to Drive under a temporary name, then
        # rename - a half-copied zip is never mistaken for a finished month
        tmp_zip = os.path.join(WORK_DIR, base + ".zip.part")
        with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_DEFLATED) as z:
            z.write(pgn_path, arcname=base + ".pgn")
            if WRITE_STATS:
                z.write(stats_path, arcname=base + "_stats.txt")
        shutil.copyfile(tmp_zip, zip_path + ".part")
        os.replace(zip_path + ".part", zip_path)

        # month is safely zipped on Drive: clean up parts and local files
        for p in parts + [progress_path, pgn_path, stats_path, tmp_zip]:
            try:
                os.remove(p)
            except OSError:
                pass

        mb = os.path.getsize(zip_path) / 1e6
        print(f"   {now()}  kept {st['kept']:,} of {st['read']:,} games in {st['minutes']:.1f} min"
              f"  ->  {zip_path} ({mb:.1f} MB)")
        summary.append((ym, f"{st['kept']:,} games, {st['minutes']:.0f} min, {mb:.1f} MB zip"))
        if AUTO_DOWNLOAD:
            try:
                from google.colab import files
                files.download(zip_path)
                print(f"   download started: {os.path.basename(zip_path)}")
            except Exception as e:
                print(f"   auto-download didn't work ({e}) - get it from Drive")

    print("\n== Summary")
    for ym, note in summary:
        print(f"   {ym}: {note}")


if __name__ == "__main__":
    main()
