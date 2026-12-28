#!/usr/bin/env python3
"""kodi-stream: on-demand HLS streaming of the Kodi library from the NanoPC-T6.

Design: docs/plan-hls-streaming-service-2026-09-12.md
- catalogue: read-only sqlite on Kodi's MyVideos DB
- ONE session at a time: an ffmpeg pair (mainline decode -> raw NV12 pipe -> ffmpeg-rockchip
  h264_rkmpp encode + HLS mux), paced at 3x real time, rolling window on the NVMe
- direct play for sources that already fit (nginx serves the file via X-Accel-Redirect)
- resume position shared with Kodi (JSON-RPC when Kodi runs, bookmark table otherwise)
Standard library only, like /opt/torrent-api.
"""
import base64
import csv
import glob
import hashlib
import io
import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    from PIL import Image   # python3-pil; without it posters are served unscaled
except ImportError:
    Image = None

CONFIG = {
    "bind": "127.0.0.1",
    "port": 8090,
    "db_glob": "/home/pi/.kodi/userdata/Database/MyVideos*.db",
    "textures_glob": "/home/pi/.kodi/userdata/Database/Textures*.db",  # Kodi's artwork cache index
    "kodi_thumbs": "/home/pi/.kodi/userdata/Thumbnails",               # ... and its files
    "run_dir": "/home/pi/kodi-stream-run",
    "media_root": "/var/media/lacie/Media",      # nginx internal alias /media/ -> this
    "thumb_cache": "/home/pi/kodi-stream-thumbs", # on-disk cache of fetched remote posters
    "thumb_max_age": 31536000,                   # browser/CDN cache lifetime for thumbs (1 year)
    "thumb_tmdb_size": "w500",                   # fetch TMDB posters at this size instead of 'original'
    "thumb_widths": {"small": 360, "large": 500},  # browse grid / opened title (never upscaled)
    # ONE ffmpeg for everything since 2026-12-13 (/opt/ffmpeg-unified: ffmpeg-rockchip 8.1 + LibreELEC v4l2-request/
    # postproc + libx264; Kodi links the same libs). The keys stay so a path can still be overridden in config.json.
    "ffmpeg_decode": "/opt/ffmpeg-unified/bin/ffmpeg",   # decode stage of the two-process paths + HLS muxers
    "ffprobe": "/opt/ffmpeg-unified/bin/ffprobe",
    "ffmpeg_encode": "/opt/ffmpeg-unified/bin/ffmpeg",   # remux (video copy -> HLS)
    "kodi_rpc": "http://127.0.0.1:8080/jsonrpc",
    "kodi_user": "kodi",
    "kodi_pass": "kodi",
    "direct_max_bitrate": 3500000,
    "hls_time": 4,
    "chunk_lead_seconds": 12,           # HW-encode chunked path: how far ahead of playback to stay
    "hw_decode_codecs": ["h264", "hevc", "vp9", "vp8", "mpeg2video", "av1"],
    "min_mem_available_kb": 800000,
    # Sessions are EVENT playlists that keep every segment until stop, so pause never loses
    # anything and a slow client can buffer ahead. pace_readrate: 0 = encode as fast as the box
    # can (cleanest decode, Nice/CPUWeight keep Kodi first), N = -readrate N. None falls back to
    # the old pace_realtime flag (True = 1x). 3x (2026-12-13): unpaced sessions ran ~18x and kept
    # rkvdec/VEPU580 near 100 % and the audio muxer at ~110 % CPU; 3x still buffers 30 s every 10 s.
    # pace_initial_burst: seconds of content read unpaced at the start (fast first segments).
    "pace_readrate": 3,
    "pace_initial_burst": 20,
    "pace_realtime": False,
    # parallel streams (one per device): beyond this the device that has been quiet longest is stopped;
    # a stream nobody polled for session_idle_s (tab closed, phone put away) is stopped as well
    "max_sessions": 4,
    # Nellika sign-in passes X-Auth-User. The owner (and the LAN site, which has no sign-in) uses Kodi's own
    # resume points / watched marks; everyone else keeps their own here, so they never move Kodi's.
    "owner_user": "danny",
    "progress_db": "/home/pi/kodi-stream-progress.db",
    # Repair button on /health/ (owner only): verify a damaged torrent, then re-download its bad blocks
    "transmission_rpc": "http://127.0.0.1:9091/transmission/rpc",
    "repairs_json": "/home/pi/kodi-stream-repairs.json",
    "health_db": "/home/pi/library-health/health.db",   # library patrol results (kodi-mediacenter), read only
    "session_idle_s": 120,
    # share links (/s/<code> on the VPS, no sign-in): one title for a limited time, see ShareManager
    "share_url": "https://stream.nellika.io/s/",
    "share_days": [1, 7],
    "shares_json": "/home/pi/kodi-stream-shares.json",
    # selectable stream/download quality: name -> [max width, video bitrate, audio bitrate]
    "qualities": {"720p": [1280, "2500k", "128k"], "540p": [960, "1200k", "96k"], "360p": [640, "600k", "64k"]},
    "default_quality": "720p",
    # x265 (HEVC) streams for devices that play them: same encoder block and load as H.264, 40-50 % less data for
    # the same measured quality (720p test 2026-12-28; the 540p/360p rates follow the same ratio). The page asks
    # for it per device; only the unified HW chain makes it. False: always H.264.
    "allow_hevc": True,
    "hevc_bitrates": {"720p": "1500k", "540p": "750k", "360p": "400k"},
    "download_dir": "/home/pi/kodi-stream-dl",  # prepared MP4 downloads (nginx internal alias /dlcache/)
    "download_keep_days": 7,
    "download_max_gb": 30,
    "extra_hw_frames": 12,
    # unified chain (v4l2 decode -> RGA3 -> h264_rkmpp in one process): 4 spare frames give bit-identical
    # output to 12 (750/750 frames, 0 differing, Kodi 4K + a stream running, 2026-12-13) and save ~150 MB of
    # decoder memory per 4K stream. The two-process chain keeps extra_hw_frames (tore with fewer, 2026-09-12).
    "extra_hw_frames_unified": 4,
    # Kodi first (2026-12-13): a 4K 10-bit decode holds ~430 MB of frame buffers (~20 MB x ~22) and the box
    # has 3.7 GB. Kodi + two 4K streams left Kodi's decoder without memory (rkvdec "dma alloc failed",
    # no picture). While Kodi plays 4K, at most this many 4K streams run; the newest ones beyond it are
    # stopped and new 4K streams are refused. Read from hw_status_json (Kodi's playing size).
    "kodi_first": True,
    "max_4k_streams_with_kodi_4k": 2,   # proven 2026-12-13: Kodi 4K + two 4K + two 1080p streams, 0 errors
    "ffmpeg_x264": "/opt/ffmpeg-unified/bin/ffmpeg",  # software libx264 (~1 core @ realtime, 720p)
    # One-process HW chain (2026-12-12): v4l2request decode (8- AND 10-bit) -> RGA3 scale_rkrga ->
    # h264_rkmpp, frames never leave DMA buffers. 0 smear under every load tested (Kodi 4K + 2 extra
    # decoders, 2 sessions at once); see kodi-mediacenter docs/nv15-bridge-unified-ffmpeg-2026-12-12.md.
    # Needs rga3.ko (/dev/rga). Sources it can't take (XviD, VC-1, 4:2:2, ...) fall back to x264.
    "ffmpeg_unified": "/opt/ffmpeg-unified/bin/ffmpeg",
    # H.264 decode steering (unified chain): ffmpeg's v4l2request auto-detect always takes the
    # single-core VPU121 for H.264. When VPU121 already has a session (a stream or Kodi), decode
    # on rkvdec instead (also H.264-capable, ~7x real time vs ~1.4x on a shared VPU121), unless
    # rkvdec itself is busier than steer_rkvdec_max_busy %. Needs the -hwaccel_device patch in
    # /opt/ffmpeg-unified (libavutil hwcontext_v4l2request, 2026-12-13). Load from hw-status.
    "steer_h264": True,
    "steer_rkvdec_max_busy": 70,
    "hw_status_json": "/run/hw-status/status.json",
    "unified_codecs": ["h264", "hevc"],
    "unified_pix_fmts": ["yuv420p", "yuvj420p", "nv12", "yuv420p10le", "p010le"],
    "default_encoder": "auto",         # "auto" (unified HW chain when the source fits, else x264) | "x264" | "rkmpp"
    "allow_hw_encoder": True,          # False: the backend forces default_encoder and ignores the client's choice
    "debug_raw_tee": "",               # debug: directory; when set, the raw NV12 pipe is also written to <dir>/<session>.nv12
}
CONFIG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.json")
if os.path.exists(CONFIG_PATH):
    CONFIG.update(json.load(open(CONFIG_PATH)))

TEXT_SUBS = {"subrip", "srt", "ass", "ssa", "mov_text", "webvtt", "text"}
EIGHT_BIT = {"yuv420p", "yuvj420p", "nv12", "yuv422p", "yuvj422p"}


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


# ----------------------------------------------------------------------------- catalogue
def db_path():
    paths = sorted(glob.glob(CONFIG["db_glob"]))
    if not paths:
        raise RuntimeError("Kodi video DB not found")
    return paths[-1]


def db():
    con = sqlite3.connect("file:%s?mode=ro" % db_path(), uri=True, timeout=5)
    con.row_factory = sqlite3.Row
    return con


def rows(sql, args=()):
    con = db()
    try:
        return [dict(r) for r in con.execute(sql, args).fetchall()]
    finally:
        con.close()


def has_column(table, col):
    con = db()
    try:
        return col in [r[1] for r in con.execute("pragma table_info(%s)" % table)]
    finally:
        con.close()


MOVIE_VIEW_DEFAULT_FILTER = " AND isDefaultVersion = 1" if has_column("movie_view", "isDefaultVersion") else ""


# sort keys the client may ask for -> fixed ORDER BY clauses (never interpolate client input).
# {a} is the view alias, {y} its premiere-date column. SQLite sorts NULL lowest, so DESC puts it last.
SORTS = {
    "added":   "{a}.dateAdded DESC, {a}.c00 COLLATE NOCASE",
    "title":   "{a}.c00 COLLATE NOCASE",
    "year":    "{y} DESC, {a}.c00 COLLATE NOCASE",
    # votes are 0 for many scrapes (even classics), so only a known-tiny sample (1-19 votes) or a
    # perfect 10 (practically always 1-2 votes) is pushed below the rest instead of topping the list
    "rating":  "coalesce({a}.rating >= 10 OR ({a}.votes > 0 AND {a}.votes < 20), 0), {a}.rating DESC, {a}.c00 COLLATE NOCASE",
    "watched": "{a}.lastPlayed IS NULL, {a}.lastPlayed DESC, {a}.c00 COLLATE NOCASE",
}
MAX_LIMIT = 500


def _catalogue_filters(alias, idcol, media_type, q, genre, unwatched_sql, unwatched):
    """WHERE fragments + args shared by movies() and shows()."""
    where, args = [], []
    if q:
        where.append("%s.c00 LIKE ?" % alias)
        args.append("%%%s%%" % q)
    if genre:
        where.append("EXISTS (SELECT 1 FROM genre_link gl JOIN genre g ON g.genre_id = gl.genre_id"
                     " WHERE gl.media_id = %s.%s AND gl.media_type = '%s' AND g.name = ?)" % (alias, idcol, media_type))
        args.append(genre)
    if unwatched:
        where.append(unwatched_sql)
    return "".join(" AND " + w for w in where), args


def movies(q="", limit=60, offset=0, sort="added", genre="", unwatched=False, user=None):
    watched_sql, watched_args = "(m.playCount IS NULL OR m.playCount = 0)", []
    if unwatched and not is_owner(user):
        ids = [r["id"] for r in progress_rows(user, "movie") if r["plays"]]
        watched_sql, watched_args = "m.idMovie NOT IN (%s)" % ",".join("?" * len(ids)) if ids else "1=1", ids
    where, args = _catalogue_filters("m", "idMovie", "movie", q, genre, watched_sql, unwatched)
    if unwatched:
        args = args + watched_args
    order = SORTS.get(sort, SORTS["added"]).format(a="m", y="m.premiered")
    return overlay(_proxy_posters(rows(
        """SELECT m.idMovie AS id, 'movie' AS type, m.idFile, m.c00 AS title,
                  substr(m.premiered,1,4) AS year, m.c11 AS runtime, m.c14 AS genre,
                  round(m.rating, 1) AS rating,
                  m.strPath||m.strFileName AS path,
                  m.resumeTimeInSeconds AS resume, m.totalTimeInSeconds AS total,
                  m.playCount, m.lastPlayed, m.dateAdded,
                  (SELECT url FROM art WHERE media_type='movie' AND media_id=m.idMovie AND type='poster') AS poster
           FROM movie_view m
           WHERE 1=1""" + MOVIE_VIEW_DEFAULT_FILTER + where + """
           ORDER BY """ + order + """
           LIMIT ? OFFSET ?""",
        (*args, max(1, min(limit, MAX_LIMIT)), max(0, offset)))), user)


def shows(q="", limit=100, offset=0, sort="added", genre="", unwatched=False, user=None):
    watched_sql, watched_args = "s.watchedcount < s.totalCount", []
    if unwatched and not is_owner(user):
        done = fully_watched_shows(user)
        watched_sql, watched_args = "s.idShow NOT IN (%s)" % ",".join("?" * len(done)) if done else "1=1", done
    where, args = _catalogue_filters("s", "idShow", "tvshow", q, genre, watched_sql, unwatched)
    if unwatched:
        args = args + watched_args
    order = SORTS.get(sort, SORTS["added"]).format(a="s", y="s.c05")
    return overlay(_proxy_posters(rows(
        """SELECT s.idShow AS id, 'show' AS type, s.c00 AS title, substr(s.c05,1,4) AS year,
                  s.c08 AS genre, round(s.rating, 1) AS rating,
                  s.totalCount, s.watchedcount, s.totalSeasons, s.dateAdded,
                  (SELECT url FROM art WHERE media_type='tvshow' AND media_id=s.idShow AND type='poster') AS poster
           FROM tvshow_view s
           WHERE 1=1""" + where + """
           ORDER BY """ + order + """
           LIMIT ? OFFSET ?""",
        (*args, max(1, min(limit, MAX_LIMIT)), max(0, offset)))), user)


def genres(media_type):
    """Genres present in the library for 'movie' or 'tvshow', most used first."""
    return rows("""SELECT g.name, count(*) AS count FROM genre g JOIN genre_link gl ON gl.genre_id = g.genre_id
                   WHERE gl.media_type = ? GROUP BY g.name ORDER BY count DESC, g.name""", (media_type,))


def episodes(show_id, user=None):
    return overlay(_proxy_posters(rows(
        """SELECT e.idEpisode AS id, 'episode' AS type, e.idFile, e.c00 AS title,
                  CAST(e.c12 AS INTEGER) AS season, CAST(e.c13 AS INTEGER) AS episode,
                  e.strTitle AS show, e.strPath||e.strFileName AS path,
                  e.resumeTimeInSeconds AS resume, e.totalTimeInSeconds AS total, e.playCount,
                  (SELECT url FROM art WHERE media_type='episode' AND media_id=e.idEpisode AND type='thumb') AS poster
           FROM episode_view e WHERE e.idShow = ?
           ORDER BY season, episode""",
        (show_id,))), user)


def item(kind, ident, user=None):
    if kind == "movie":
        r = rows("SELECT m.idMovie AS id, 'movie' AS type, m.idFile, m.c00 AS title, substr(m.premiered,1,4) AS year,"
                 " m.strPath||m.strFileName AS path, m.resumeTimeInSeconds AS resume, m.totalTimeInSeconds AS total,"
                 " m.playCount FROM movie_view m WHERE m.idMovie = ?" + MOVIE_VIEW_DEFAULT_FILTER, (ident,))
    elif kind == "episode":
        r = rows("SELECT e.idEpisode AS id, 'episode' AS type, e.idFile, e.c00 AS title, e.strTitle AS show,"
                 " CAST(e.c12 AS INTEGER) AS season, CAST(e.c13 AS INTEGER) AS episode, e.idShow AS showId,"
                 " e.strPath||e.strFileName AS path, e.resumeTimeInSeconds AS resume, e.totalTimeInSeconds AS total,"
                 " e.playCount FROM episode_view e WHERE e.idEpisode = ?", (ident,))
    else:
        r = []
    return overlay(r, user)[0] if r else None


# ----------------------------------------------------------------------------- per-person progress
def is_owner(user):
    return not user or user == CONFIG["owner_user"]


_progress_lock = threading.Lock()


def progress_q(sql, args=()):
    with _progress_lock:
        con = sqlite3.connect(CONFIG["progress_db"], timeout=5)
        con.row_factory = sqlite3.Row
        try:
            with con:
                con.execute("""CREATE TABLE IF NOT EXISTS progress (user TEXT NOT NULL, kind TEXT NOT NULL,
                    id INTEGER NOT NULL, show_id INTEGER, position REAL DEFAULT 0, total REAL DEFAULT 0,
                    plays INTEGER DEFAULT 0, last_played TEXT, PRIMARY KEY (user, kind, id))""")
                return [dict(r) for r in con.execute(sql, args).fetchall()]
        finally:
            con.close()


def progress_rows(user, kind):
    return progress_q("SELECT * FROM progress WHERE user=? AND kind=?", (user, kind))


def fully_watched_shows(user):
    seen = {}
    for r in progress_q("SELECT show_id, count(*) AS n FROM progress WHERE user=? AND kind='episode' AND plays>0 "
                        "GROUP BY show_id", (user,)):
        seen[r["show_id"]] = r["n"]
    if not seen:
        return []
    totals = rows("SELECT idShow AS id, totalCount FROM tvshow_view WHERE idShow IN (%s)" % ",".join("?" * len(seen)),
                  tuple(seen))
    return [t["id"] for t in totals if seen.get(t["id"], 0) >= (t["totalCount"] or 0) > 0]


def overlay(items, user):
    """Swap Kodi's resume / watched values for this person's own (owner: Kodi's stay)."""
    if is_owner(user) or not items:
        return items
    mine = {(r["kind"], r["id"]): r for r in progress_q("SELECT * FROM progress WHERE user=?", (user,))}
    per_show = {}
    for r in mine.values():
        if r["kind"] == "episode" and r["plays"]:
            per_show[r["show_id"]] = per_show.get(r["show_id"], 0) + 1
    for it in items:
        if it.get("type") == "show":
            it["watchedcount"] = per_show.get(it["id"], 0)
            continue
        r = mine.get((it.get("type"), it.get("id")))
        it["resume"] = r["position"] if r else 0
        it["playCount"] = r["plays"] if r else 0
        it["lastPlayed"] = r["last_played"] if r else None
        if r and r["total"]:
            it["total"] = r["total"]
    return items


def save_user_progress(user, kind, ident, position, duration, meta):
    finished = duration and position >= 0.9 * duration
    progress_q("""INSERT INTO progress (user, kind, id, show_id, position, total, plays, last_played)
                  VALUES (?,?,?,?,?,?,?,datetime('now','localtime'))
                  ON CONFLICT(user, kind, id) DO UPDATE SET position=excluded.position, total=excluded.total,
                    plays=plays + excluded.plays, last_played=excluded.last_played""",
               (user, kind, ident, meta.get("showId"), 0 if finished else int(position),
                int(duration or meta.get("total") or 0), 1 if finished else 0))
    return {"ok": True, "via": "user", "user": user, "resume": {"position": 0 if finished else int(position)}}


# ----------------------------------------------------------------------------- thumbnails
# The Kodi art table stores raw poster URLs from mixed hosts (image.tmdb.org,
# assets.fanart.tv, thetvdb.com over http) plus local file paths. Loading those
# straight from the browser means: full-size TMDB originals, http mixed-content
# blocked on the https site, and local paths that don't resolve at all. Instead the
# catalogue hands the client /api/thumb/<kind>/<id>; the box resolves the real URL
# from its own DB (so this is not an open proxy), downsizes TMDB, caches remote
# images on disk once, and serves everything with a 1-year immutable cache.
_ART = {"movie": ("movie", "poster"), "show": ("tvshow", "poster"), "episode": ("episode", "thumb")}


def art_url(kind, ident):
    spec = _ART.get(kind)
    if not spec:
        return None
    r = rows("SELECT url FROM art WHERE media_type=? AND media_id=? AND type=? LIMIT 1",
             (spec[0], ident, spec[1]))
    return r[0]["url"] if r and r[0].get("url") else None


def _proxy_posters(items):
    """Rewrite each row's raw poster URL to the cached /api/thumb endpoint. v= changes with the
    artwork: browsers keep a poster for a year, and Kodi can give a title another one."""
    for it in items:
        it["poster"] = "/api/thumb/%s/%s?size=small&v=%s" % (
            it["type"], it["id"], hashlib.sha1(it["poster"].encode()).hexdigest()[:8]) if it.get("poster") else ""
    return items


def _thumb_ext(url):
    ext = os.path.splitext(urllib.parse.urlparse(url).path)[1].lower()
    return ext if ext in (".jpg", ".jpeg", ".png", ".webp", ".gif") else ".jpg"


def _thumb_ctype(ext):
    return {".png": "image/png", ".webp": "image/webp", ".gif": "image/gif"}.get(ext, "image/jpeg")


def kodi_cached_art(url):
    """Path of Kodi's own cached copy of an art URL, or None. Kodi has usually fetched the
    poster already, which saves a download from hosts that are slow from the box (fanart.tv)."""
    try:
        dbs = glob.glob(CONFIG["textures_glob"])
        if not dbs:
            return None
        newest = max(dbs, key=lambda p: int(re.search(r"(\d+)\.db$", p).group(1)))
        con = sqlite3.connect("file:%s?mode=ro" % newest, uri=True, timeout=2)
        try:
            r = con.execute("SELECT cachedurl FROM texture WHERE url=?", (url,)).fetchone()
        finally:
            con.close()
        if r and r[0]:
            path = os.path.join(CONFIG["kodi_thumbs"], r[0])
            if os.path.isfile(path) and os.path.getsize(path) > 0:
                return path
    except Exception as e:
        log("kodi art lookup %s failed: %r" % (url[:80], e))
    return None


def _fetch_image(url):
    """Download an image; return (bytes, content_type), or None if it is not an image."""
    req = urllib.request.Request(url, headers={"User-Agent": "kodi-stream/1.0"})
    with urllib.request.urlopen(req, timeout=6) as r:
        ct = r.headers.get("Content-Type", "")
        if not ct.startswith("image/"):
            return None
        # bounded read: some hosts (fanart.tv) trickle from the box; a total deadline
        # makes a stalled fetch fail fast instead of hanging nginx into a 504.
        deadline = time.time() + 15
        buf = bytearray()
        while len(buf) < 8 * 1024 * 1024:
            if time.time() > deadline:
                raise TimeoutError("thumb fetch budget exceeded")
            chunk = r.read(65536)
            if not chunk:
                break
            buf += chunk
        return bytes(buf), ct.split(";")[0]


_resize_slots = threading.Semaphore(2)   # a first page load asks for 100+ posters: keep the CPU for Kodi


def sized_thumb(url, size):
    """ensure_thumb() scaled to CONFIG["thumb_widths"][size] as JPEG, made once and cached beside
    the source. Unknown size, no Pillow or an unreadable image: the source image as it is."""
    width = CONFIG["thumb_widths"].get(size)
    got = ensure_thumb(url)
    if not got or not width or Image is None:
        return got
    path = "%s.w%d.jpg" % (os.path.splitext(got[0])[0], width)
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return path, "image/jpeg"
    tmp = "%s.%d.tmp" % (path, threading.get_ident())
    try:
        with _resize_slots, Image.open(got[0]) as im:
            im.draft("RGB", (width, width * im.height // im.width))   # JPEG: decode at reduced size (fast)
            if im.mode in ("P", "LA", "RGBA"):
                im = im.convert("RGBA")
                flat = Image.new("RGB", im.size, (34, 34, 34))        # the tile background
                flat.paste(im, mask=im.getchannel("A"))
                im = flat
            im = im.convert("RGB")
            if im.width > width:
                im = im.resize((width, max(1, round(im.height * width / im.width))), Image.LANCZOS)
            im.save(tmp, "JPEG", quality=82, optimize=True, progressive=True)
        os.replace(tmp, path)
        return path, "image/jpeg"
    except Exception as e:
        log("thumb resize %s failed: %r" % (url[:80], e))
        if os.path.exists(tmp):
            os.unlink(tmp)
        return got


def ensure_thumb(url):
    """Cache a poster on disk once; return (cache_path, content_type) or None. Sources in order:
    Kodi's own artwork cache, then the remote URL (TMDB originals downsized, fanart.tv falling
    back to its small preview) or a local file, which must sit under the media root.
    Everything ends up in one cache dir so nginx serves it uniformly."""
    art = url
    remote = url.startswith("http")
    if remote:
        url = re.sub(r"/t/p/(original|w\d+)/", "/t/p/%s/" % CONFIG["thumb_tmdb_size"], url)
    ext = _thumb_ext(url)
    os.makedirs(CONFIG["thumb_cache"], exist_ok=True)
    key = hashlib.sha1(url.encode()).hexdigest() + ext
    path = os.path.join(CONFIG["thumb_cache"], key)
    ctype = _thumb_ctype(ext)
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return path, ctype
    # per-thread name: two titles can share one poster URL and be requested at the same time
    tmp = "%s.%d.tmp" % (path, threading.get_ident())
    local = kodi_cached_art(art)
    if local:
        shutil.copyfile(local, tmp)
    elif remote:
        try:
            got = _fetch_image(url)
        except Exception as e:
            small = url.replace("://assets.fanart.tv/fanart/", "://assets.fanart.tv/preview/")
            if small == url:
                raise
            log("thumb %s failed: %r, trying the preview" % (url[:80], e))
            got = _fetch_image(small)
        if not got:
            return None
        data, ctype = got
        with open(tmp, "wb") as f:
            f.write(data)
    else:
        real = os.path.abspath(url)
        if not (real.startswith(CONFIG["media_root"] + os.sep) and os.path.isfile(real)):
            return None
        shutil.copyfile(real, tmp)
    os.replace(tmp, path)
    return path, ctype


# ----------------------------------------------------------------------------- probing
def ffprobe(path):
    out = subprocess.run(
        [CONFIG["ffprobe"], "-v", "error", "-show_entries",
         "format=format_name,duration,bit_rate:stream=index,codec_type,codec_name,pix_fmt,width,height,"
         "r_frame_rate,avg_frame_rate,bit_rate,channels:stream_tags=language,title",
         "-of", "json", path], capture_output=True, text=True, timeout=30)
    info = json.loads(out.stdout or "{}")
    fmt = info.get("format", {})
    streams = info.get("streams", [])
    video = [s for s in streams if s.get("codec_type") == "video" and s.get("codec_name") not in ("mjpeg", "png")]
    audio = [s for s in streams if s.get("codec_type") == "audio"]
    subs = [s for s in streams if s.get("codec_type") == "subtitle"]
    return {
        "format": fmt.get("format_name", ""),
        "duration": float(fmt.get("duration") or 0),
        "bit_rate": int(fmt.get("bit_rate") or 0),
        "video": video[0] if video else None,
        "audio": [{"index": s["index"], "codec": s.get("codec_name"), "channels": s.get("channels"),
                   "bit_rate": int(s["bit_rate"]) if str(s.get("bit_rate") or "").isdigit() else 0,
                   "lang": s.get("tags", {}).get("language", ""), "title": s.get("tags", {}).get("title", "")}
                  for s in audio],
        "subs": [{"index": s["index"], "codec": s.get("codec_name"),
                  "lang": s.get("tags", {}).get("language", ""), "title": s.get("tags", {}).get("title", ""),
                  "text": s.get("codec_name") in TEXT_SUBS}
                 for s in subs],
    }


def external_subs(path):
    base = os.path.splitext(path)[0]
    found = []
    for f in sorted(glob.glob(glob.escape(base) + "*.srt")):
        tag = f[len(base):].strip(". ") or "srt"
        found.append({"path": f, "lang": tag[:12], "codec": "subrip", "text": True})
    return found


def known_sub(path, sel):
    """The client's subtitle choice, only if it belongs to this title: a stream number, or "ext:<file>" for one of the
    .srt files beside the video. ffmpeg opens whatever name it gets, so any other name would let someone with an
    account read other files on the box, or make it fetch a web address."""
    if not sel:
        return None
    sel = str(sel)
    if sel.isascii() and sel.isdigit():
        return sel
    if sel.startswith("ext:") and any(sel[4:] == x["path"] for x in external_subs(path)):
        return sel
    raise ValueError("This subtitle does not belong to this title")


def parse_fps(s):
    try:
        n, d = s.split("/")
        return float(n) / float(d) if float(d) else 24.0
    except Exception:
        return 24.0


def quality(name):
    """(name, max width, video bitrate, audio bitrate) for a quality name; unknown -> default."""
    qs = CONFIG["qualities"]
    if name not in qs:
        name = CONFIG["default_quality"] if CONFIG["default_quality"] in qs else next(iter(qs))
    w, vb, ab = qs[name]
    return name, int(w), str(vb), str(ab)


def bitrate_bps(s):
    s = str(s).strip().lower()
    mult = 1000 if s.endswith("k") else 1000000 if s.endswith("m") else 1
    return int(float(s.rstrip("km")) * mult)


def pace_args():
    """Decoder input pacing: [] (as fast as possible), -re (1x) or -readrate N."""
    r = CONFIG.get("pace_readrate")
    if r is None:
        r = 1 if CONFIG.get("pace_realtime") else 0
    r = float(r or 0)
    if r <= 0:
        return []
    burst = float(CONFIG.get("pace_initial_burst") or 0)
    return ["-readrate", "%g" % r] + (["-readrate_initial_burst", "%g" % burst] if burst > 0 else [])


def audio_args(probe, audio_idx, bitrate):
    """Audio codec args: copy stereo/mono AAC as is (browsers play it; no decode + encode), else
    decode, downmix to stereo and encode AAC. [] when there is no audio.
    Copy only when the source states the audio bitrate: the HLS muxer sums stream bitrates for the
    master playlist and the piped video has none, so a copied stream without one (AAC in MKV) gives a
    master.m3u8 with no variant -> hls.js networkError (The Fix, 2026-12-13)."""
    if audio_idx is None:
        return []
    a = next((a for a in probe["audio"] if a["index"] == int(audio_idx)), None)
    if a and a.get("codec") == "aac" and 0 < int(a.get("channels") or 0) <= 2 and int(a.get("bit_rate") or 0) > 0:
        return ["-c:a", "copy"]
    return ["-c:a", "aac", "-b:a", bitrate, "-ac", "2"]


def video_geometry(v, max_w):
    """(out width, out height, fps) for a probed video stream scaled down to max_w."""
    width, height = int(v["width"]), int(v["height"])
    fps = parse_fps(v.get("avg_frame_rate") or v.get("r_frame_rate") or "24")
    if fps <= 0 or fps > 120:
        fps = parse_fps(v.get("r_frame_rate") or "24")
    ow = min(max_w, width) & ~1
    oh = int(round(height * ow / width)) & ~1
    return ow, oh, fps


def default_audio(probe):
    eng = [a for a in probe["audio"] if a["lang"] in ("eng", "en")]
    return (eng or probe["audio"] or [{"index": None}])[0]["index"]


def decide(probe, audio_idx, sub_sel, q=None):
    """Return one of direct / remux / transcode-hw / transcode-sw. A source only passes through
    untouched when it already fits the chosen quality (width and bitrate)."""
    q = q or quality(None)
    v = probe["video"]
    if not v:
        return "transcode-sw"
    codec = v.get("codec_name")
    width = int(v.get("width") or 0)
    eight_bit = v.get("pix_fmt") in EIGHT_BIT
    max_br = min(CONFIG["direct_max_bitrate"], int(bitrate_bps(q[2]) * 1.4))
    fits = codec == "h264" and width <= q[1] and 0 < probe["bit_rate"] <= max_br and eight_bit
    a = next((a for a in probe["audio"] if a["index"] == audio_idx), None)
    container_ok = any(x in probe["format"] for x in ("mp4", "mov"))
    if fits and container_ok and a and a["codec"] == "aac" and not sub_sel:
        return "direct"
    if fits:
        return "remux"
    if codec in CONFIG["hw_decode_codecs"] and eight_bit:
        return "transcode-hw"
    return "transcode-sw"


def transcode_cmds(path, probe, offset, q, mode, enc="x264", pace=()):
    """Stage 1 (decode -> raw NV12 on stdout) and stage 2 (video-only encode -> H.264 mpegts on
    stdout) argv lists, shared by streaming sessions and prepared downloads."""
    v = probe["video"]
    ow, oh, fps = video_geometry(v, q[1])
    ss = ["-ss", "%.3f" % offset] if offset > 0 else []
    hw = mode == "transcode-hw"
    dec = [CONFIG["ffmpeg_decode"], "-nostdin", "-hide_banner", "-loglevel", "warning", *pace,
           # extra_hw_frames: without a deeper V4L2 capture pool the paced HW decoder recycles
           # buffers still in use and hands the encoder torn frames (verified 2026-09-12)
           *(["-hwaccel", "v4l2request", "-hwaccel_output_format", "drm_prime",
              "-extra_hw_frames", str(CONFIG["extra_hw_frames"])] if hw else ["-threads", "8"]),
           *ss, "-i", path, "-map", "0:%d" % v["index"], "-an", "-sn",
           "-vf", ("hwdownload,format=nv12," if hw else "") + "scale=%d:%d" % (ow, oh),
           "-pix_fmt", "nv12", "-f", "rawvideo", "-"]
    gop = str(int(round(fps * 2)))
    if enc == "x264":
        # no -tune zerolatency: sessions are not live any more, lookahead/B-frames buy quality per bit
        vcodec = ["-c:v", "libx264", "-preset", "veryfast", "-b:v", q[2], "-maxrate", q[2],
                  "-bufsize", "%dk" % (2 * bitrate_bps(q[2]) // 1000), "-g", gop, "-profile:v", "high"]
        enc_bin = CONFIG["ffmpeg_x264"]
    else:
        vcodec = ["-c:v", "h264_rkmpp", "-b:v", q[2], "-g", gop, "-profile:v", "high"]
        enc_bin = CONFIG["ffmpeg_encode"]
    # The encoder MUST be single-input: giving the same ffmpeg a second input (the audio demux)
    # concurrently races the h264_rkmpp async DMA input buffers and corrupts the top macroblock
    # rows (verified 2026-09-12). Audio and subtitles are muxed downstream.
    encode = [enc_bin, "-nostdin", "-hide_banner", "-loglevel", "warning",
              "-f", "rawvideo", "-pix_fmt", "nv12", "-s", "%dx%d" % (ow, oh), "-r", "%.3f" % fps, "-i", "pipe:0",
              "-map", "0:0", *vcodec, "-f", "mpegts", "-"]
    return dec, encode


def unified_ok(probe):
    """True when the one-process HW chain (unified_cmd) can take this source."""
    v = probe["video"]
    return bool(v) and v.get("codec_name") in CONFIG["unified_codecs"] \
        and v.get("pix_fmt") in CONFIG["unified_pix_fmts"] \
        and os.access(CONFIG["ffmpeg_unified"], os.X_OK) and os.path.exists("/dev/rga")


def effective_encoder(enc, mode, probe):
    """What a transcode really runs: "unified" (HW decode -> RGA3 -> h264_rkmpp, one process) or "x264".
    "auto" and "rkmpp" both mean the unified chain when the source fits; otherwise x264 (the old
    two-process rkmpp paths smeared under DDR contention and stay retired)."""
    if mode in ("transcode-hw", "transcode-sw") and enc in ("auto", "rkmpp") and unified_ok(probe):
        return "unified"
    return "x264"


_RECENT_DEC = []   # (time, "rkvdec"|"vpu121") picks not yet visible in hw-status


def media_node(model):
    """/dev/mediaN whose driver model is `model` (e.g. "rkvdec"), or None."""
    base = "/sys/bus/media/devices"
    try:
        for n in sorted(os.listdir(base)):
            try:
                if open(os.path.join(base, n, "model")).read().strip() == model:
                    return "/dev/" + n
            except OSError:
                pass
    except OSError:
        pass
    return None


def decoder_device(probe):
    """-hwaccel_device for the unified chain: rkvdec for H.264 when VPU121 is in use, else None
    (auto-detect). Logged per session."""
    v = probe.get("video") or {}
    if v.get("codec_name") != "h264" or not CONFIG.get("steer_h264"):
        return None
    rk = media_node("rkvdec")
    if not rk:
        return None
    vpu_sessions, rk_busy = 0, 0.0
    try:
        st = json.load(open(CONFIG["hw_status_json"]))
        if time.time() - float(st.get("time") or 0) < 15:
            for b in st.get("blocks", []):
                if b.get("id") == "vpu121dec":
                    vpu_sessions = int(b.get("sessions") or 0)
                elif b.get("id") == "rkvdec":
                    rk_busy = float(b.get("busy") or 0)
    except (OSError, ValueError):
        pass
    now = time.time()
    _RECENT_DEC[:] = [(t, d) for t, d in _RECENT_DEC if now - t < 15]
    vpu_sessions += sum(1 for _, d in _RECENT_DEC if d == "vpu121")
    pick = "rkvdec" if vpu_sessions >= 1 and rk_busy < float(CONFIG["steer_rkvdec_max_busy"]) else "vpu121"
    _RECENT_DEC.append((now, pick))
    log("h264 decode -> %s (VPU121 sessions %d, rkvdec busy %.0f%%)" % (pick, vpu_sessions, rk_busy))
    return rk if pick == "rkvdec" else None


def is_4k(probe):
    v = probe.get("video") or {}
    return int(v.get("width") or 0) > 2560 or int(v.get("height") or 0) > 1600


def kodi_playing_4k():
    """True when Kodi plays a film wider than 2560 px (from hw-status, if it is fresh)."""
    try:
        st = json.load(open(CONFIG["hw_status_json"]))
        if time.time() - float(st.get("time") or 0) > 15:
            return False
        k = st.get("kodi") or {}
        if not k.get("playing"):
            return False
        w = int(str(k.get("size") or "0x0").lower().split("x")[0] or 0)
        return w > 2560
    except (OSError, ValueError):
        return False


def unified_cmd(path, probe, offset, q, pace=(), codec="h264"):
    """Video-only H.264 (or HEVC, 8-bit Main) mpegts on stdout from the unified chain. Single input:
    audio is muxed downstream, as with the other encoders."""
    v = probe["video"]
    if codec == "hevc":
        vcodec = ["-c:v", "hevc_rkmpp", "-b:v", CONFIG["hevc_bitrates"].get(q[0]) or str(int(bitrate_bps(q[2]) * 0.6)),
                  "-profile:v", "main", "-tier", "main"]
    else:
        vcodec = ["-c:v", "h264_rkmpp", "-b:v", q[2], "-profile:v", "high"]
    dev = decoder_device(probe)
    ow, oh, fps = video_geometry(v, q[1])
    ss = ["-ss", "%.3f" % offset] if offset > 0 else []
    return [CONFIG["ffmpeg_unified"], "-nostdin", "-hide_banner", "-loglevel", "warning", *pace,
            "-init_hw_device", "rkmpp=rk", "-filter_hw_device", "rk",
            "-hwaccel", "v4l2request", *(["-hwaccel_device", dev] if dev else []),
            "-hwaccel_output_format", "drm_prime",
            "-extra_hw_frames", str(CONFIG["extra_hw_frames_unified"]),
            *ss, "-i", path, "-map", "0:%d" % v["index"], "-an", "-sn",
            "-vf", "scale_rkrga=w=%d:h=%d:format=nv12:force_original_aspect_ratio=0" % (ow, oh),
            *vcodec, "-g", str(int(round(fps * 2))), "-f", "mpegts", "-"]


def mem_available_kb():
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return int(line.split()[1])
    return 0


# ----------------------------------------------------------------------------- session
_SESSION_SEQ = [0]


class Session:
    def __init__(self, kind, ident, meta, probe, offset, audio_idx, sub_sel, mode, enc="rkmpp", q=None, client=None,
                 codec="h264"):
        _SESSION_SEQ[0] += 1
        self.id = "%d%02d" % (int(time.time() * 1000), _SESSION_SEQ[0] % 100)
        self.client = client          # the browser that owns this stream (one stream per device)
        self.share = None             # id of the share link this stream belongs to (a guest's stream)
        self.last_seen = time.time()  # last poll from that browser
        self.enc = enc
        self.codec = codec            # what the device gets: "h264" or "hevc"
        self.q = q or quality(None)
        self.kind, self.ident, self.meta, self.probe = kind, ident, meta, probe
        self.offset, self.audio_idx, self.sub_sel, self.mode = offset, audio_idx, sub_sel, mode
        self.dir = os.path.join(CONFIG["run_dir"], self.id)
        self.procs = []
        self.started = time.time()
        self.error = None
        self.chunked = False       # HW-encode path: sequential decode->RAM->encode per segment
        self.stop_flag = False
        self.producer = None       # producer thread for the chunked path

    def info(self):
        produced = 0.0
        complete = False
        pl = os.path.join(self.dir, "stream_0.m3u8")
        if os.path.exists(pl):
            try:
                with open(pl) as f:
                    txt = f.read()
                produced = sum(float(x) for x in re.findall(r"#EXTINF:([0-9.]+)", txt))
                seq = re.search(r"#EXT-X-MEDIA-SEQUENCE:(\d+)", txt)
                if seq:
                    produced += int(seq.group(1)) * CONFIG["hls_time"]
                complete = "#EXT-X-ENDLIST" in txt
            except Exception:
                pass
        alive = (self.chunked and self.producer is not None and self.producer.is_alive()) \
            or any(p.poll() is None for p in self.procs)
        return {"session": self.id, "type": self.kind, "id": self.ident, "title": self.meta.get("title"),
                "mode": self.mode, "enc": self.enc, "codec": self.codec, "quality": self.q[0], "offset": self.offset,
                "duration": self.probe["duration"], "produced": self.offset + produced, "complete": complete,
                "alive": alive, "error": self.error,
                "ready": os.path.exists(os.path.join(self.dir, "master.m3u8")),
                "url": "/hls/%s/master.m3u8" % self.id, "uptime": int(time.time() - self.started)}

    def stop(self):
        self.stop_flag = True
        for p in reversed(self.procs):
            if p.poll() is None:
                p.terminate()
        deadline = time.time() + 3
        for p in self.procs:
            while p.poll() is None and time.time() < deadline:
                time.sleep(0.1)
            if p.poll() is None:
                p.kill()
                try:
                    p.wait(timeout=2)   # reap it, or it stays a <defunct> zombie (seen 2026-12-13)
                except subprocess.TimeoutExpired:
                    pass
        if self.producer is not None:
            self.producer.join(timeout=4)
        for f in ("/dev/shm/kstream_%s.nv12" % self.id, "/dev/shm/kstream_%s.ts" % self.id):
            try:
                os.remove(f)
            except OSError:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)


_VTT_TIME = re.compile(r"^(?:(\d+):)?(\d+):(\d+)\.(\d+)\s+-->\s+(?:(\d+):)?(\d+):(\d+)\.(\d+)")


def _vtt_secs(h, m, sec, ms):
    return int(h or 0) * 3600 + int(m) * 60 + int(sec) + int(ms) / 1000.0


def start_subs(s, path):
    """Read the chosen text subtitle with its exact source times (ffmpeg -copyts keeps them after the
    input seek) and keep the cues relative to the session offset, i.e. on the player's clock (0 = the
    first frame of the stream). Fills s.subs progressively; s.subs_done when finished."""
    s.subs, s.subs_done = [], False
    sel = str(s.sub_sel)
    if sel.startswith("ext:"):
        src = ["-i", sel[4:], "-map", "0:0"]
    else:
        src = ["-ss", "%.3f" % max(0.0, s.offset - 30), "-copyts", "-i", path, "-map", "0:%d" % int(sel)]
    cmd = [CONFIG["ffmpeg_decode"], "-nostdin", "-hide_banner", "-loglevel", "error", *src,
           "-c:s", "webvtt", "-f", "webvtt", "-"]

    def run():
        try:
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
            s.procs.append(p)
            cue = None
            for line in p.stdout:
                line = line.rstrip("\n")
                m = _VTT_TIME.match(line)
                if m:
                    g = m.groups()
                    cue = [_vtt_secs(*g[:4]) - s.offset, _vtt_secs(*g[4:]) - s.offset, []]
                elif cue is not None:
                    if line.strip():
                        cue[2].append(line)
                    else:
                        if cue[1] > 0 and cue[2]:
                            s.subs.append([round(max(0.0, cue[0]), 3), round(cue[1], 3), "\n".join(cue[2])])
                        cue = None
            if cue is not None and cue[1] > 0 and cue[2]:
                s.subs.append([round(max(0.0, cue[0]), 3), round(cue[1], 3), "\n".join(cue[2])])
            p.wait()
        except Exception as e:
            log("subs %s: %r" % (s.id, e))
        finally:
            s.subs_done = True

    threading.Thread(target=run, daemon=True).start()


class SessionManager:
    """Streams, one per device (browser), at most max_sessions at a time. A device that starts or seeks
    replaces its own stream; a new device beyond the limit stops the stream that has been quiet longest
    (that device is told why). Streams nobody polls for session_idle_s are reaped."""
    def __init__(self):
        self.lock = threading.Lock()
        self.sessions = {}    # id -> Session
        self.ended = {}       # id -> reason, so a device can say why its stream is gone
        self.ended_share = {} # id -> share link id, for the ended streams of guests
        os.makedirs(CONFIG["run_dir"], exist_ok=True)
        for d in glob.glob(os.path.join(CONFIG["run_dir"], "*")):
            shutil.rmtree(d, ignore_errors=True)
        threading.Thread(target=self._reaper, daemon=True).start()
        threading.Thread(target=self._kodi_first, daemon=True).start()

    def _end(self, sid, reason):
        s = self.sessions.pop(sid, None)
        if s:
            s.stop()
            self.ended[sid] = reason
            if s.share:
                self.ended_share[sid] = s.share
            while len(self.ended) > 50:
                old = next(iter(self.ended))
                self.ended.pop(old)
                self.ended_share.pop(old, None)
            log("session %s ended: %s" % (sid, reason))

    def start(self, kind, ident, offset, audio_idx, sub_sel, enc="rkmpp", qname=None, client=None, share=None,
              codec="h264"):
        """share: id of a share link. Such a guest has one stream per link, never the file itself (direct),
        and never takes the place of someone who is signed in; those may take a guest's place."""
        meta = item(kind, ident)
        if not meta:
            raise ValueError("unknown item")
        path = meta["path"]
        if not os.path.exists(path):
            raise ValueError("file not available: %s" % path)
        probe = ffprobe(path)
        if not probe["video"]:
            raise ValueError("no video stream")
        if audio_idx is None:
            audio_idx = default_audio(probe)
        sub_sel = known_sub(path, sub_sel)
        q = quality(qname)
        mode = decide(probe, audio_idx, sub_sel, q)
        if share and mode == "direct":
            mode = "remux"          # same video, but as a stream that can be ended when the link is
        enc = effective_encoder(enc, mode, probe)
        if enc == "unified":
            mode = "transcode-hw"   # decide() marks 10-bit as transcode-sw; the unified chain decodes it in HW
        if codec != "hevc" or enc != "unified" or not CONFIG["allow_hevc"]:
            codec = "h264"          # remux passes H.264 through, x264 makes it
        with self.lock:
            # this device's previous stream (seek / track change / next title) makes way first
            for sid, old in list(self.sessions.items()):
                if old.share == share if share else (client is None or old.client == client):
                    self._end(sid, "replaced on the same device")
            if mode == "direct":
                rel = os.path.relpath(path, CONFIG["media_root"])
                return {"mode": "direct", "url": "/api/direct/%s/%s" % (kind, ident), "offset": 0,
                        "duration": probe["duration"], "title": meta["title"], "path": rel}
            if CONFIG.get("kodi_first") and is_4k(probe) and kodi_playing_4k():
                if not share:
                    self._yield_guest(lambda: sum(1 for x in self.sessions.values() if is_4k(x.probe))
                                      >= int(CONFIG["max_4k_streams_with_kodi_4k"]), lambda x: is_4k(x.probe))
                n4k = sum(1 for x in self.sessions.values() if is_4k(x.probe))
                if n4k >= int(CONFIG["max_4k_streams_with_kodi_4k"]):
                    log("refused 4K stream %r: Kodi is playing 4K, %d 4K stream(s) running" % (meta.get("title"), n4k))
                    raise RuntimeError("The TV is playing a 4K film. While it plays, only %d 4K stream can run "
                                       "(video memory). Try a 1080p title or again after the film."
                                       % int(CONFIG["max_4k_streams_with_kodi_4k"]))
            limit = max(1, int(CONFIG["max_sessions"]))
            if share and len(self.sessions) >= limit:
                raise Refused("The box is busy with other streams. Please try again later.")
            self._yield_guest(lambda: len(self.sessions) >= limit)
            while len(self.sessions) >= limit:
                sid = min(self.sessions, key=lambda k: self.sessions[k].last_seen)
                self._end(sid, "another device started a stream (limit %d at a time)" % CONFIG["max_sessions"])
            if mode == "transcode-sw" and mem_available_kb() < CONFIG["min_mem_available_kb"]:
                raise RuntimeError("not enough free memory for a software-decode session")
            s = Session(kind, ident, meta, probe, offset, audio_idx, sub_sel, mode, enc, q, client, codec)
            s.share = share
            os.makedirs(s.dir)
            self._launch(s, path)
            if sub_sel:
                start_subs(s, path)
            self.sessions[s.id] = s
            return s.info()

    def _yield_guest(self, full, which=lambda x: True):
        """Signed-in people go first: while full(), end guests' streams (the quietest first)."""
        guests = sorted((x for x in self.sessions.values() if x.share and which(x)), key=lambda x: x.last_seen)
        for x in guests:
            if not full():
                break
            self._end(x.id, "someone signed in needed the place")

    def share_session(self, share, sid):
        """The live stream sid if it belongs to this share link (marks it as watched), else None."""
        with self.lock:
            s = self.sessions.get(sid)
            if not s or s.share != share:
                return None
            s.last_seen = time.time()
            return s

    def end_shares(self, keep, reason):
        """End the streams of every share link for which keep(link id) is false."""
        with self.lock:
            for sid in [k for k, v in self.sessions.items() if v.share and not keep(v.share)]:
                self._end(sid, reason)

    def _kodi_first(self):
        """Every 3 s: when Kodi plays 4K, stop the newest 4K streams beyond max_4k_streams_with_kodi_4k so
        Kodi's decoder gets its frame buffers (it retries by itself and picks them up within a second)."""
        while True:
            time.sleep(3)
            if not CONFIG.get("kodi_first") or not kodi_playing_4k():
                continue
            with self.lock:
                four = sorted((x for x in self.sessions.values() if is_4k(x.probe)),
                              key=lambda x: (bool(x.share), x.started))   # guests' streams go first
                for x in four[int(CONFIG["max_4k_streams_with_kodi_4k"]):]:
                    self._end(x.id, "the TV started a 4K film; this 4K stream was stopped to free video memory "
                                    "for it (Kodi first). A 1080p title still works")

    def _reaper(self):
        while True:
            time.sleep(15)   # so an idle stream ends ~session_idle_s after its last poll, not up to a minute later
            with self.lock:
                cutoff = time.time() - CONFIG["session_idle_s"]
                for sid in [k for k, v in self.sessions.items() if v.last_seen < cutoff]:
                    self._end(sid, "idle (no player polled it)")

    def _run_step(self, s, cmd, logf):
        """Run one ffmpeg step to completion, tracking it so stop() can kill it."""
        logf.write("STEP: %s\n" % " ".join(cmd))
        logf.flush()
        p = subprocess.Popen(cmd, stdout=logf, stderr=logf)
        s.procs = [x for x in s.procs if x.poll() is None] + [p]
        while p.poll() is None:
            if s.stop_flag:
                p.terminate()
                try:
                    p.wait(timeout=3)
                except Exception:
                    p.kill()
                return -1
            time.sleep(0.05)
        return p.returncode

    def _launch_chunked(self, s, path):
        """HW encode without DDR contention: per HLS segment, decode a chunk into RAM
        (/dev/shm, decoder only), then HW-encode that buffer (encoder only), then mux
        audio (CPU only). Decode and encode never overlap, so the encoder never reads a
        starved memory bus -> no top-row smear. Sequential rate is ~6x, paced to ~1x."""
        v = s.probe["video"]
        ow, oh, fps = video_geometry(v, s.q[1])
        SEG = float(CONFIG["hls_time"])
        gop = str(int(round(fps * 2)))
        hw = s.mode == "transcode-hw"
        logf = open(os.path.join(s.dir, "ffmpeg.log"), "w", buffering=1)
        vraw = "/dev/shm/kstream_%s.nv12" % s.id
        vts = "/dev/shm/kstream_%s.ts" % s.id
        s.chunked = True
        paced = bool(pace_args())
        lead = CONFIG.get("chunk_lead_seconds", 12)
        dur_total = s.probe["duration"]

        def write_playlist(window, seq, final=False):
            lines = ["#EXTM3U", "#EXT-X-VERSION:6",
                     "#EXT-X-TARGETDURATION:%d" % int(round(SEG + 1)),
                     "#EXT-X-MEDIA-SEQUENCE:%d" % seq, "#EXT-X-PLAYLIST-TYPE:EVENT",
                     "#EXT-X-INDEPENDENT-SEGMENTS"]
            for name, dur in window:
                lines.append("#EXTINF:%.3f," % dur)
                lines.append(name)
            if final:
                lines.append("#EXT-X-ENDLIST")
            tmp = os.path.join(s.dir, "stream_0.m3u8.tmp")
            with open(tmp, "w") as f:
                f.write("\n".join(lines) + "\n")
            os.replace(tmp, os.path.join(s.dir, "stream_0.m3u8"))

        def write_master():
            br = bitrate_bps(s.q[2]) + bitrate_bps(s.q[3])
            with open(os.path.join(s.dir, "master.m3u8"), "w") as f:
                f.write("#EXTM3U\n#EXT-X-VERSION:6\n"
                        "#EXT-X-STREAM-INF:BANDWIDTH=%d,RESOLUTION=%dx%d,CODECS=\"avc1.64001f,mp4a.40.2\"\n"
                        "stream_0.m3u8\n" % (br, ow, oh))

        def producer():
            seg = 0
            seq = 0
            window = []
            try:
                while not s.stop_flag:
                    t0 = s.offset + seg * SEG
                    if dur_total and t0 >= dur_total - 0.1:
                        write_playlist(window, seq, final=True)
                        break
                    seglen = min(SEG, dur_total - t0) if dur_total else SEG
                    # 1) decode chunk -> RAM (decoder only)
                    dec = [CONFIG["ffmpeg_decode"], "-nostdin", "-hide_banner", "-loglevel", "warning",
                           *(["-hwaccel", "v4l2request", "-hwaccel_output_format", "drm_prime",
                              "-extra_hw_frames", str(CONFIG["extra_hw_frames"])] if hw else ["-threads", "8"]),
                           "-ss", "%.3f" % t0, "-i", path, "-t", "%.3f" % (seglen + 0.05),
                           "-map", "0:%d" % v["index"], "-an", "-sn",
                           "-vf", ("hwdownload,format=nv12," if hw else "") + "scale=%d:%d" % (ow, oh),
                           "-pix_fmt", "nv12", "-f", "rawvideo", "-y", vraw]
                    if self._run_step(s, dec, logf) != 0:
                        write_playlist(window, seq, final=True)
                        break
                    # 2) encode RAM -> RAM (encoder ONLY: no concurrent DMA -> no smear)
                    enc = [CONFIG["ffmpeg_encode"], "-nostdin", "-hide_banner", "-loglevel", "warning",
                           "-f", "rawvideo", "-pix_fmt", "nv12", "-s", "%dx%d" % (ow, oh),
                           "-r", "%.3f" % fps, "-i", vraw, "-map", "0:0",
                           "-c:v", "h264_rkmpp", "-b:v", s.q[2], "-g", gop,
                           "-profile:v", "high", "-f", "mpegts", "-y", vts]
                    if self._run_step(s, enc, logf) != 0:
                        if not s.stop_flag:
                            s.error = "encode failed"
                        break
                    # 3) mux video(copy) + audio(aac) -> segment (CPU only, no HW encoder running)
                    segname = "seg_0_%05d.ts" % seg
                    # audio bounded to the chunk (+small margin) so we don't mux the rest of the film;
                    # -shortest ends the segment when the 4s video (copy) ends
                    a_in = ["-ss", "%.3f" % t0, "-t", "%.3f" % (seglen + 0.3), "-i", path] if s.audio_idx is not None else []
                    a_map = ["-map", "1:%d" % s.audio_idx] if s.audio_idx is not None else []
                    a_c = audio_args(s.probe, s.audio_idx, s.q[3]) + (["-shortest"] if s.audio_idx is not None else [])
                    mux = [CONFIG["ffmpeg_decode"], "-nostdin", "-hide_banner", "-loglevel", "warning",
                           "-i", vts, *a_in, "-map", "0:v:0", *a_map, "-c:v", "copy", *a_c,
                           "-muxpreload", "0", "-muxdelay", "0", "-output_ts_offset", "%.3f" % (seg * SEG),
                           "-f", "mpegts", "-y", os.path.join(s.dir, segname)]
                    if self._run_step(s, mux, logf) != 0:
                        if not s.stop_flag:
                            s.error = "mux failed"
                        break
                    window.append((segname, seglen))
                    if seg == 0:
                        write_master()
                    write_playlist(window, seq)
                    seg += 1
                    # pace: keep ~lead seconds of content ahead of real-time playback
                    if paced:
                        ahead = (seg * SEG) - (time.time() - s.started)
                        target = time.time() + max(0.0, ahead - lead)
                        while time.time() < target and not s.stop_flag:
                            time.sleep(0.2)
            except Exception as e:
                s.error = "chunked producer: %s" % e
            finally:
                for f in (vraw, vts):
                    try:
                        os.remove(f)
                    except OSError:
                        pass

        s.producer = threading.Thread(target=producer, daemon=True)
        s.producer.start()

    def _launch(self, s, path):
        # _launch_chunked (sequential decode->RAM->encode) is kept but no longer routed to: the
        # unified one-process chain replaces it (effective_encoder never returns "rkmpp").
        v = s.probe["video"]
        logf = open(os.path.join(s.dir, "ffmpeg.log"), "w")
        ss = ["-ss", "%.3f" % s.offset] if s.offset > 0 else []
        pace = pace_args()
        # audio mapping (input 1 = source file). Subtitles are NOT muxed: ffmpeg's in-stream WebVTT came
        # out 1-2 s early (cues counted from the first subtitle packet after the input seek, video from
        # its own start); they are extracted with exact source times instead (start_subs, /api/subs)
        maps = ["-map", "1:%d" % s.audio_idx] if s.audio_idx is not None else ["-an"]
        sub_args, var_map = [], "v:0,a:0"
        # EVENT playlist: every segment stays until the session stops (a rolling window deleted
        # the segments a paused viewer had not reached yet, and players then jumped to the live edge)
        # browsers take HEVC only from fragmented MP4 tagged hvc1; H.264 stays MPEG-TS as before
        hevc = s.codec == "hevc"
        seg = ["-tag:v", "hvc1", "-hls_segment_type", "fmp4", "-hls_fmp4_init_filename", "init_0.mp4"] if hevc \
            else ["-hls_segment_type", "mpegts"]
        hls = ["-f", "hls", "-hls_time", str(CONFIG["hls_time"]), "-hls_list_size", "0",
               "-hls_playlist_type", "event", "-hls_flags", "independent_segments", *seg,
               "-master_pl_name", "master.m3u8", "-var_stream_map", var_map,
               "-hls_segment_filename", "seg_%v_%05d." + ("mp4" if hevc else "ts"), "stream_%v.m3u8"]
        audio = audio_args(s.probe, s.audio_idx, s.q[3])
        if s.mode == "remux":
            cmd = [CONFIG["ffmpeg_encode"], "-nostdin", "-hide_banner", "-loglevel", "warning", *pace, *ss,
                   "-i", path, "-map", "0:%d" % v["index"], *[m.replace("1:", "0:") for m in maps],
                   "-c:v", "copy", *audio, *sub_args, *hls]
            s.procs.append(subprocess.Popen(cmd, cwd=s.dir, stdout=logf, stderr=logf))
            return
        # Stages 1+2 — decode -> raw NV12 pipe -> video-only encode -> H.264 mpegts pipe
        # (unified: one process does decode + RGA3 scale + h264_rkmpp, no raw pipe)
        if s.enc == "unified":
            dec, enc = None, unified_cmd(path, s.probe, s.offset, s.q, pace, s.codec)
        else:
            dec, enc = transcode_cmds(path, s.probe, s.offset, s.q, s.mode, s.enc, pace)
        # Stage 3 — mux encoded video (copy) + audio (AAC) into HLS. Mainline ffmpeg, no MPP. Input 0 =
        # encoded video from the pipe; input 1 = source file (audio), seeked to the offset so it aligns
        # with the already-offset video.
        mss = ["-ss", "%.3f" % s.offset] if s.offset > 0 else []
        mux_inputs = ["-i", "pipe:0", *mss, "-i", path]
        mux_maps = ["-map", "0:v:0"]
        if s.audio_idx is not None:
            mux_maps += ["-map", "1:%d" % s.audio_idx]
        mux = [CONFIG["ffmpeg_decode"], "-nostdin", "-hide_banner", "-loglevel", "warning",
               "-fflags", "+genpts", *mux_inputs, *mux_maps,
               "-c:v", "copy", *audio, *sub_args, *hls]
        logf.write("DEC: %s\nENC: %s\nMUX: %s\n" % (" ".join(dec or ["(in ENC)"]), " ".join(enc), " ".join(mux)))
        logf.flush()
        if dec is None:   # unified: one process -> mux
            p2 = subprocess.Popen(enc, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=logf)
            p3 = subprocess.Popen(mux, stdin=p2.stdout, cwd=s.dir, stdout=logf, stderr=logf)
            p2.stdout.close()
            s.procs += [p2, p3]
            return
        p1 = subprocess.Popen(dec, stdout=subprocess.PIPE, stderr=logf)
        src = p1.stdout
        tee = None
        if CONFIG["debug_raw_tee"]:   # debug: capture what the encoder receives
            tee = subprocess.Popen(["tee", os.path.join(CONFIG["debug_raw_tee"], s.id + ".nv12")],
                                   stdin=p1.stdout, stdout=subprocess.PIPE, stderr=logf)
            p1.stdout.close()
            src = tee.stdout
        p2 = subprocess.Popen(enc, stdin=src, stdout=subprocess.PIPE, stderr=logf)
        src.close()
        p3 = subprocess.Popen(mux, stdin=p2.stdout, cwd=s.dir, stdout=logf, stderr=logf)
        p2.stdout.close()
        s.procs += [p1, p2, p3] + ([tee] if tee else [])

    def status(self, sid=None):
        """One stream (and mark its device as still there), or without an id the newest one."""
        with self.lock:
            if sid:
                s = self.sessions.get(sid)
                if not s:
                    return {"session": None, "ended": self.ended.get(sid, "unknown stream")}
                s.last_seen = time.time()
                return s.info()
            if not self.sessions:
                return {"session": None}
            s = self.sessions[max(self.sessions, key=lambda k: self.sessions[k].started)]
            s.last_seen = time.time()   # pages from before per-device sessions poll without an id
            return s.info()

    def subs(self, sid, start=0):
        with self.lock:
            s = self.sessions.get(sid)
            if not s:
                return {"cues": [], "next": start, "done": True}
            s.last_seen = time.time()
            cues = list(getattr(s, "subs", None) or [])
            return {"cues": cues[start:], "next": len(cues), "done": bool(getattr(s, "subs_done", True))}

    def all(self):
        with self.lock:
            return [s.info() for s in self.sessions.values()]

    def stop(self, sid=None, client=None):
        """Stop one stream (by id), or all of one device; without either: the newest stream."""
        with self.lock:
            ids = [sid] if sid else [k for k, v in self.sessions.items() if client and v.client == client]
            if not ids and not sid and not client and self.sessions:
                ids = [max(self.sessions, key=lambda k: self.sessions[k].started)]
            for k in ids:
                self._end(k, "stopped")


# ----------------------------------------------------------------------------- downloads
def display_title(meta):
    if meta.get("type") == "episode":
        return "%s S%02dE%02d %s" % (meta.get("show") or "", int(meta.get("season") or 0),
                                     int(meta.get("episode") or 0), meta.get("title") or "")
    return "%s (%s)" % (meta["title"], meta["year"]) if meta.get("year") else meta["title"]


def attachment(filename):
    """Content-Disposition for a download: ASCII fallback + RFC 5987 UTF-8 name."""
    ascii_name = re.sub(r'[^A-Za-z0-9 ._()\-]+', "", filename).strip() or "video"
    return "attachment; filename=\"%s\"; filename*=UTF-8''%s" % (ascii_name, urllib.parse.quote(filename))


class DownloadManager:
    """Prepared MP4 downloads for offline viewing. Jobs queue up and ONE background worker encodes
    them at the lowest CPU priority into download_dir (whole file, unpaced, +faststart); nginx
    serves finished files through the internal /dlcache/ alias. Finished jobs survive a restart via
    a .json sidecar; old files are pruned by age and by total size."""

    def __init__(self):
        self.dir = CONFIG["download_dir"]
        self.lock = threading.Lock()
        self.wake = threading.Event()
        self.jobs = {}          # name -> job; dict order = queue order
        self.procs = []
        self.cancel = None      # name of the running job to abort
        os.makedirs(self.dir, exist_ok=True)
        for f in glob.glob(os.path.join(self.dir, "*.part.mp4")) + glob.glob(os.path.join(self.dir, "*.log")):
            os.remove(f)
        for side in sorted(glob.glob(os.path.join(self.dir, "*.json")), key=os.path.getmtime):
            try:
                job = json.load(open(side))
            except Exception:
                job = {}
            if job.get("name") and os.path.exists(os.path.join(self.dir, job["name"])):
                self.jobs[job["name"]] = job
            else:
                os.remove(side)
        threading.Thread(target=self._worker, daemon=True).start()

    def _path(self, name, ext=""):
        return os.path.join(self.dir, name + ext)

    def add(self, kind, ident, qname, audio_idx, sub_sel):
        meta = item(kind, ident)
        if not meta:
            raise ValueError("unknown item")
        if not os.path.exists(meta["path"]):
            raise ValueError("file not available")
        sub_sel = known_sub(meta["path"], sub_sel)
        q = quality(qname)
        sub = ("_s" + hashlib.sha1(str(sub_sel).encode()).hexdigest()[:6]) if sub_sel else ""
        name = "%s_%d_%s_a%s%s.mp4" % (kind, ident, q[0], "" if audio_idx is None else int(audio_idx), sub)
        title = display_title(meta)
        with self.lock:
            job = self.jobs.get(name)
            if job and job["state"] != "error":
                return dict(job)
            job = {"name": name, "type": kind, "id": ident, "title": title, "quality": q[0],
                   "audio": audio_idx, "sub": sub_sel, "state": "queued", "progress": 0.0, "error": None,
                   "note": "", "created": time.time(), "filename": "%s (%s).mp4" % (title, q[0])}
            self.jobs.pop(name, None)
            self.jobs[name] = job
        self.wake.set()
        return dict(job)

    def list(self):
        self._housekeep()
        out = []
        with self.lock:
            for job in self.jobs.values():
                j = dict(job)
                if j["state"] == "done":
                    try:
                        j["size"] = os.path.getsize(self._path(j["name"]))
                    except OSError:
                        j["size"] = 0
                    j["url"] = "/api/download/file/" + j["name"]
                out.append(j)
        return out[::-1]   # newest first

    def get_done(self, name):
        with self.lock:
            job = self.jobs.get(name)
            return dict(job) if job and job["state"] == "done" else None

    def delete(self, name):
        with self.lock:
            job = self.jobs.pop(name, None)
            if job and job["state"] == "running":
                self.cancel = name
                for p in self.procs:
                    if p.poll() is None:
                        p.kill()
        if not job:   # only names of known jobs ever touch the disk
            return False
        for ext in ("", ".json", ".log"):
            try:
                os.remove(self._path(name, ext))
            except OSError:
                pass
        return job is not None

    def _housekeep(self):
        cutoff = time.time() - CONFIG["download_keep_days"] * 86400
        with self.lock:
            done = [j for j in self.jobs.values() if j["state"] == "done"]
        sizes = {}
        for j in done:
            try:
                sizes[j["name"]] = os.path.getsize(self._path(j["name"]))
            except OSError:
                sizes[j["name"]] = 0
        total = sum(sizes.values())
        for j in sorted(done, key=lambda j: j.get("finished") or j["created"]):
            if (j.get("finished") or j["created"]) < cutoff or total > CONFIG["download_max_gb"] * 1e9:
                log("download prune %s" % j["name"])
                self.delete(j["name"])
                total -= sizes[j["name"]]

    def _worker(self):
        while True:
            self.wake.wait(60)
            self.wake.clear()
            while True:
                with self.lock:
                    job = next((j for j in self.jobs.values() if j["state"] == "queued"), None)
                if not job:
                    break
                if mem_available_kb() < CONFIG["min_mem_available_kb"]:
                    job["note"] = "waiting for free memory"
                    time.sleep(15)
                    continue
                job.update(state="running", note="", progress=0.0)
                try:
                    self._run(job)
                except Exception as e:
                    job.update(state="error", error=str(e))
                    log("download %s failed: %r" % (job["name"], e))

    def _run(self, job):
        meta = item(job["type"], job["id"])
        path = meta["path"]
        probe = ffprobe(path)
        if not probe["video"]:
            raise ValueError("no video stream")
        q = quality(job["quality"])
        audio_idx = job["audio"] if job["audio"] is not None else default_audio(probe)
        sub_sel = job["sub"]
        mode = decide(probe, audio_idx, sub_sel, q)
        dur = probe["duration"] or 1.0
        tmp = self._path(job["name"][:-4], ".part.mp4")
        logf = open(self._path(job["name"], ".log"), "w")
        nice = ["nice", "-n", "19"]
        ext_sub = str(sub_sel)[4:] if sub_sel and str(sub_sel).startswith("ext:") else None
        copy = mode in ("direct", "remux")   # already fits this quality: no video re-encode
        # input 0 = video (the source file, or the encoded pipe); src = index of the source file input
        inputs = ["-i", path] if copy else ["-i", "pipe:0", "-i", path]
        src = 0 if copy else 1
        maps = ["-map", "0:%d" % probe["video"]["index"]] if copy else ["-map", "0:v:0"]
        if audio_idx is not None:
            maps += ["-map", "%d:%d" % (src, int(audio_idx))]
        if sub_sel:
            if ext_sub:
                inputs += ["-i", ext_sub]
                maps += ["-map", "%d:0" % (src + 1)]
            else:
                maps += ["-map", "%d:%d" % (src, int(sub_sel))]
        mux = [*nice, CONFIG["ffmpeg_decode"], "-nostdin", "-hide_banner", "-loglevel", "warning",
               "-progress", "pipe:1", "-nostats", "-fflags", "+genpts", *inputs, *maps, "-c:v", "copy",
               *audio_args(probe, audio_idx, q[3]),
               *(["-c:s", "mov_text"] if sub_sel else []),
               "-movflags", "+faststart", "-f", "mp4", "-y", tmp]
        with self.lock:
            self.cancel = None
            if copy:
                procs = [subprocess.Popen(mux, stdout=subprocess.PIPE, stderr=logf, text=True)]
            else:
                # unified HW chain when the source fits (3 concurrent HW encodes = 2 live sessions +
                # this download tested clean, 2026-12-12); otherwise the x264 pipe as before
                job["enc"] = effective_encoder(CONFIG["default_encoder"], mode, probe)
                if job["enc"] == "unified":
                    enc = unified_cmd(path, probe, 0, q)
                    logf.write("ENC: %s\n" % " ".join(enc))
                    p2 = subprocess.Popen(nice + enc, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=logf)
                    p3 = subprocess.Popen(mux, stdin=p2.stdout, stdout=subprocess.PIPE, stderr=logf, text=True)
                    p2.stdout.close()
                    procs = [p2, p3]
                else:
                    dec, enc = transcode_cmds(path, probe, 0, q, mode, "x264")
                    logf.write("DEC: %s\nENC: %s\n" % (" ".join(dec), " ".join(enc)))
                    p1 = subprocess.Popen(nice + dec, stdout=subprocess.PIPE, stderr=logf)
                    p2 = subprocess.Popen(nice + enc, stdin=p1.stdout, stdout=subprocess.PIPE, stderr=logf)
                    p1.stdout.close()
                    p3 = subprocess.Popen(mux, stdin=p2.stdout, stdout=subprocess.PIPE, stderr=logf, text=True)
                    p2.stdout.close()
                    procs = [p1, p2, p3]
            self.procs = procs
        logf.write("MUX: %s\n" % " ".join(mux))
        logf.flush()
        for line in procs[-1].stdout:   # -progress key=value lines
            if line.startswith("out_time_us=") and line[12:].strip().isdigit():
                job["progress"] = min(0.999, int(line[12:]) / 1e6 / dur)
        rcs = [p.wait() for p in procs]
        logf.close()
        if self.cancel == job["name"]:
            try:
                os.remove(tmp)
            except OSError:
                pass
            return
        if any(rcs) or not os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass
            raise RuntimeError("ffmpeg exit %s (see %s.log)" % (rcs, job["name"]))
        os.replace(tmp, self._path(job["name"]))
        os.remove(self._path(job["name"], ".log"))
        job.update(state="done", progress=1.0, finished=time.time())
        with open(self._path(job["name"], ".json"), "w") as f:
            json.dump(job, f)
        log("download ready %s (%s)" % (job["name"], mode))


# ----------------------------------------------------------------------------- resume sync
def kodi_rpc(method, params):
    req = urllib.request.Request(CONFIG["kodi_rpc"], data=json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
        headers={"Content-Type": "application/json",
                 "Authorization": "Basic " + base64.b64encode(("%s:%s" % (CONFIG["kodi_user"], CONFIG["kodi_pass"])).encode()).decode()})
    with urllib.request.urlopen(req, timeout=3) as r:
        return json.loads(r.read().decode())


def save_progress(kind, ident, position, duration, user=None):
    meta = item(kind, ident)
    if not meta:
        return {"ok": False, "error": "unknown item"}
    if not is_owner(user):
        return save_user_progress(user, kind, ident, position, duration, meta)
    finished = duration and position >= 0.9 * duration
    resume = {"position": 0 if finished else int(position), "total": int(duration or meta.get("total") or 0)}
    try:
        kodi_rpc("JSONRPC.Ping", {})
        method = "VideoLibrary.SetMovieDetails" if kind == "movie" else "VideoLibrary.SetEpisodeDetails"
        params = {("movieid" if kind == "movie" else "episodeid"): ident, "resume": resume}
        if finished:
            params["playcount"] = int(meta.get("playCount") or 0) + 1
        kodi_rpc(method, params)
        return {"ok": True, "via": "kodi", "resume": resume}
    except Exception as e:
        # Kodi not running: write Kodi's bookmark row directly (type 1 = resume point)
        con = sqlite3.connect(db_path(), timeout=5)
        try:
            con.execute("DELETE FROM bookmark WHERE idFile=? AND type=1", (meta["idFile"],))
            if not finished:
                con.execute("INSERT INTO bookmark (idFile,timeInSeconds,totalTimeInSeconds,thumbNailImage,player,playerState,type)"
                            " VALUES (?,?,?,?,?,?,1)", (meta["idFile"], float(position), float(resume["total"]), "", "VideoPlayer", ""))
            else:
                con.execute("UPDATE files SET playCount=COALESCE(playCount,0)+1 WHERE idFile=?", (meta["idFile"],))
            con.execute("UPDATE files SET lastPlayed=datetime('now','localtime') WHERE idFile=?", (meta["idFile"],))
            con.commit()
            return {"ok": True, "via": "sqlite", "resume": resume, "kodi_error": str(e)}
        finally:
            con.close()


# ----------------------------------------------------------------------------- thumb prewarm
def warm_thumbs():
    """Background: fill the thumbnail cache for the browse grids (movies + shows) so live
    requests are cache hits. Flaky hosts (fanart.tv trickles from the box) get one retry."""
    time.sleep(5)
    try:
        items = movies("", 100000, 0) + shows("", 100000, 0)
    except Exception as e:
        log("thumb prewarm: catalogue failed: %r" % e)
        return
    cached = missed = 0
    for it in items:
        if not it.get("poster"):
            continue
        raw = art_url(it["type"], it["id"])
        if not raw:
            continue
        for attempt in (1, 2):
            try:
                if sized_thumb(raw, "small"):
                    cached += 1
                break
            except Exception:
                if attempt == 2:
                    missed += 1
                time.sleep(1)
        time.sleep(0.05)
    log("thumb prewarm done: cached=%d missed=%d of %d" % (cached, missed, len(items)))


# ----------------------------------------------------------------------------- share links
class ShareManager:
    """Links that let someone without an account watch ONE movie or episode until a deadline.
    The code in the link is 192 random bits; only its SHA-256 is stored, so the file does not give working links
    away and a link can be shown once only, when it is made. Guests reach nothing but Handler.guest()."""
    KEEP_S = 30 * 86400         # remember expired links this long, so a visitor reads "expired"

    def __init__(self, poll_s=5):
        self.lock = threading.Lock()
        self.links = {}         # sha256(code) -> {id, type, item, path, title, created, expires, played}
        self.poll_s = poll_s
        try:
            with open(CONFIG["shares_json"]) as f:
                self.links = json.load(f)
        except FileNotFoundError:
            pass
        except Exception as e:
            log("share links unreadable, starting without any: %r" % e)
        threading.Thread(target=self._watch, daemon=True).start()

    @staticmethod
    def key(code):
        return hashlib.sha256(code.encode()).hexdigest()

    def save(self):
        tmp = CONFIG["shares_json"] + ".tmp"
        with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
            json.dump(self.links, f)
        os.replace(tmp, CONFIG["shares_json"])

    def create(self, kind, ident, days):
        if days not in CONFIG["share_days"]:
            raise Refused("Unknown duration")
        meta = item(kind, ident)
        if not meta:
            raise Refused("Only a movie or a single episode can be shared")
        code, now = secrets.token_urlsafe(24), time.time()
        link = {"id": secrets.token_hex(8), "type": kind, "item": ident, "path": meta["path"],
                "title": display_title(meta), "created": int(now), "expires": int(now + days * 86400), "played": 0}
        with self.lock:
            self.links[self.key(code)] = link
            self.save()
        log("share link %s made for %r, %d day(s)" % (link["id"], link["title"], days))
        return {"id": link["id"], "url": CONFIG["share_url"] + code, "title": link["title"], "expires": link["expires"]}

    def list(self):
        now = time.time()
        watching = {s.share for s in list(SESSIONS.sessions.values()) if s.share}
        with self.lock:
            out = [{k: l[k] for k in ("id", "title", "created", "expires", "played")} | {"watching": l["id"] in watching}
                   for l in self.links.values() if l["expires"] > now]
        return sorted(out, key=lambda l: l["expires"])

    def revoke(self, ident):
        with self.lock:
            for k in [k for k, l in self.links.items() if l["id"] == ident]:
                log("share link %s stopped" % ident)
                del self.links[k]
                self.save()
        SESSIONS.end_shares(self.valid, "the link was stopped")

    def find(self, code):
        """(link, "") or (None, why not)"""
        with self.lock:
            link = self.links.get(self.key(code))
        if not link:
            return None, "unknown"
        if link["expires"] <= time.time():
            return None, "expired"
        return link, ""

    def valid(self, ident):
        with self.lock:
            return any(l["id"] == ident and l["expires"] > time.time() for l in self.links.values())

    @staticmethod
    def meta(link):
        """The shared title, or None when it is gone. Kodi can give a freed id to another title, so the file must
        still be the one that was shared."""
        meta = item(link["type"], link["item"])
        return meta if meta and meta["path"] == link["path"] and os.path.exists(meta["path"]) else None

    def info(self, link):
        meta = self.meta(link)
        out = {"title": link["title"], "type": link["type"], "expires": link["expires"], "available": bool(meta),
               "poster": bool(art_url(link["type"], link["item"])) if meta else False}
        if meta:
            probe = ffprobe(meta["path"])
            track = lambda t, key: {"key": key, "lang": t["lang"], "title": t.get("title", ""),
                                    "channels": t.get("channels")}
            out.update(duration=probe["duration"], default_audio=default_audio(probe),
                       audio=[track(a, a["index"]) for a in probe["audio"]],
                       subs=[track(x, str(x["index"])) for x in probe["subs"] if x["text"]]
                       + [track(x, "ext:%d" % i) for i, x in enumerate(external_subs(meta["path"]))],
                       qualities=list(CONFIG["qualities"]), default_quality=quality(None)[0])
        return out

    def play(self, link, body):
        meta = self.meta(link)
        if not meta:
            raise Refused("This video is not available at the moment.")
        # everything a guest sends becomes a number or a known name: "ext:<path>" would name any file on the box
        offset = float(body.get("offset") or 0)
        audio, sub = body.get("audio"), str(body.get("sub") or "")
        if sub.startswith("ext:"):
            sub = "ext:" + external_subs(meta["path"])[abs(int(sub[4:]))]["path"]
        elif sub:
            sub = str(abs(int(sub)))
        res = SESSIONS.start(link["type"], link["item"], offset if 0 < offset < 360000 else 0.0,
                             None if audio is None else abs(int(audio)), sub or None, CONFIG["default_encoder"],
                             str(body.get("quality") or ""), share=link["id"])
        if not self.valid(link["id"]):          # stopped or expired while the stream was starting
            SESSIONS.end_shares(self.valid, "the link ended")
            raise Refused("This link has ended.")
        with self.lock:
            link["played"] = int(time.time())
            self.save()
        return self.public(res)

    @staticmethod
    def public(info):
        return {k: info[k] for k in ("session", "offset", "duration", "produced", "complete", "alive", "ready")}

    def status(self, link, sid):
        s = SESSIONS.share_session(link["id"], sid)
        if s:
            return self.public(s.info())
        why = SESSIONS.ended.get(sid, "") if SESSIONS.ended_share.get(sid) == link["id"] else ""
        return {"session": None, "ended":
                "This link was opened in another browser." if why.startswith("replaced") else
                "Nothing was watched for a while." if why.startswith("idle") else
                "The box needed the room for something else. Please try again later." if why else "The stream has ended."}

    def _watch(self):
        """A stream that is running ends within poll_s of its link's deadline."""
        while True:
            time.sleep(self.poll_s)
            try:
                SESSIONS.end_shares(self.valid, "the link expired")
                with self.lock:
                    old = [k for k, l in self.links.items() if l["expires"] < time.time() - self.KEEP_S]
                    for k in old:
                        del self.links[k]
                    if old:
                        self.save()
            except Exception as e:
                log("share links: %r" % e)


# ----------------------------------------------------------------------------- torrent repair
class Refused(Exception):
    """A request that is understood but not allowed right now; the text is shown to the user."""
    confirm = False


class NeedsConfirm(Refused):
    """Allowed when the user, having read the text, asks again with "confirm": true."""
    confirm = True


class RepairManager:
    """Repairs torrents: verify everything, then start, which downloads only the bad blocks. While that runs
    Transmission names the file <video>.part, so Kodi can't open it.
    Two kinds qualify: those Transmission itself reports ("Piece #N is corrupt"), and those with a file the health
    patrol flagged (job["flagged"]; Transmission only notices damage when it reads or verifies the bad part).
    Never one with deleted files ("No data found", or some of its files gone): that would download them again."""
    KEEP_CLEAN_S = 90 * 86400   # remember "verified, nothing bad": then the release itself is bad (broken_media)
    FIELDS = ["hashString", "name", "status", "error", "errorString", "recheckProgress", "leftUntilDone",
              "sizeWhenDone", "desiredAvailable", "peersSendingToUs", "rateDownload", "trackerStats"]
    ACTIVE = ("checking", "downloading")

    def __init__(self, poll_s=3, settle_s=20, keep_s=86400):
        self.lock = threading.RLock()
        self.poll_s, self.settle_s, self.keep_s = poll_s, settle_s, keep_s
        self.session_id = ""
        self.running = False
        try:
            with open(CONFIG["repairs_json"]) as f:
                self.jobs = json.load(f)
        except (OSError, ValueError):
            self.jobs = {}

    def rpc(self, method, **args):
        for _ in range(2):
            req = urllib.request.Request(CONFIG["transmission_rpc"],
                                         json.dumps({"method": method, "arguments": args}).encode(),
                                         {"Content-Type": "application/json",
                                          "X-Transmission-Session-Id": self.session_id})
            try:
                with urllib.request.urlopen(req, timeout=15) as r:
                    res = json.load(r)
            except urllib.error.HTTPError as e:
                if e.code != 409:
                    raise
                self.session_id = e.headers.get("X-Transmission-Session-Id") or ""
                continue
            if res.get("result") != "success":
                raise RuntimeError("Transmission: %s" % res.get("result"))
            return res.get("arguments") or {}
        raise RuntimeError("Transmission refused the session id")

    def torrents(self, hashes=None):
        args = {"fields": self.FIELDS}
        if hashes is not None:
            args["ids"] = list(hashes)
        return {t["hashString"]: t for t in self.rpc("torrent-get", **args)["torrents"]}

    @staticmethod
    def corrupt(t):
        return t["error"] == 3 and "is corrupt" in t["errorString"]

    @staticmethod
    def kodi_playing():
        try:
            with open(CONFIG["hw_status_json"]) as f:
                return bool((json.load(f).get("kodi") or {}).get("playing"))
        except (OSError, ValueError):
            return False

    @staticmethod
    def kodi_file():
        """The file Kodi is playing (also paused), None when it plays no video or is off."""
        try:
            players = kodi_rpc("Player.GetActivePlayers", {})["result"]
        except (OSError, ValueError):       # Kodi is not running
            return None
        for p in players:
            if p["type"] == "video":
                item = kodi_rpc("Player.GetItem", {"playerid": p["playerid"], "properties": ["file"]})
                return item["result"]["item"].get("file") or "?"
        return None

    def check_viewers(self, h, confirmed):
        """A repair renames and rewrites the bad file, so never under someone who is watching it. Another film on the TV
        may only stutter: verifying reads the same drive at full speed."""
        t = self.rpc("torrent-get", ids=[h], fields=["downloadDir", "files"])["torrents"]
        files = {os.path.realpath(os.path.join(x["downloadDir"], f["name"])) for x in t for f in x["files"]}
        tv = self.kodi_file()
        if tv and any(os.path.realpath(p) in files for p in re.sub("^stack://", "", tv).split(" , ")):
            raise Refused("Kodi is playing this download right now. Try again after it.")
        if any(os.path.realpath(s.meta["path"]) in files for s in list(SESSIONS.sessions.values())):
            raise Refused("Someone is streaming this download right now. Try again later.")
        if tv and not confirmed:
            raise NeedsConfirm("Kodi is playing: it may stutter for a moment.")

    def save(self):
        tmp = CONFIG["repairs_json"] + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.jobs, f)
        os.replace(tmp, CONFIG["repairs_json"])

    def list(self):
        ts = self.torrents()
        with self.lock:
            out = []
            for h, t in ts.items():
                j = self.jobs.get(h)
                if self.corrupt(t) and not (j and j["phase"] in self.ACTIVE):
                    j = {"phase": "corrupt"}
                if not j or (j["phase"] not in self.ACTIVE and time.time() - j.get("t1", time.time()) > self.keep_s):
                    continue
                out.append({"hash": h, "name": t["name"], "size": t["sizeWhenDone"], "phase": j["phase"],
                            "flagged": bool(j.get("flagged")), "error": t["errorString"], "checked": round(t["recheckProgress"], 3),
                            "left": t["leftUntilDone"], "bad": j.get("bad"), "available": t["desiredAvailable"],
                            "sending": t["peersSendingToUs"], "rate": t["rateDownload"], "stopped": t["status"] == 0,
                            "seeders": max([x.get("seederCount", -1) for x in t["trackerStats"]] or [-1])})
        out.sort(key=lambda r: r["name"].lower())
        return {"allowed": True, "kodi_playing": self.kodi_playing(), "items": out}

    def start(self, h, confirmed=False):
        if not re.match(r"^[0-9a-f]{40}$", h):
            raise Refused("Unknown download")
        self.check_viewers(h, confirmed)
        flagged = h in {i["torrent"]["hash"] for i in broken_media({"verify"})["items"]}
        with self.lock:
            if self.jobs.get(h, {}).get("phase") in self.ACTIVE:
                return
            t = self.torrents([h]).get(h)
            if not t:
                raise Refused("This download is no longer in Transmission")
            corrupt = self.corrupt(t)
            if not corrupt and not flagged:
                raise Refused("Neither Transmission nor the health check reports this one as damaged")
            self.rpc("torrent-verify", ids=[h])
            self.jobs[h] = {"phase": "checking", "t0": time.time(), "seen": False, "flagged": not corrupt}
            self.save()
            log("repair: verifying %s" % t["name"])
        self.watch()

    def step(self):
        """Advance every running repair once; True while any is still running."""
        with self.lock:
            now = time.time()
            for h in [h for h, j in self.jobs.items()
                      if j["phase"] not in self.ACTIVE and now - j.get("t1", 0) >
                      (self.KEEP_CLEAN_S if self.is_clean(j) else self.keep_s)]:
                del self.jobs[h]
            active = [h for h, j in self.jobs.items() if j["phase"] in self.ACTIVE]
            if not active:
                self.save()
                return False
            ts = self.torrents(active)
            for h in active:
                j, t = self.jobs[h], ts.get(h)
                if not t:
                    j.update(phase="gone", t1=now)
                    continue
                if t["status"] in (1, 2):           # queued for / busy verifying
                    j["seen"] = True
                    continue
                if j["phase"] == "checking":
                    if not j["seen"] and now - j["t0"] < self.settle_s:
                        continue                    # verify asked for, not picked up yet
                    if t["error"] == 3:
                        j.update(phase="failed", t1=now)
                        continue
                    j.update(phase="downloading", bad=t["leftUntilDone"])
                    if t["leftUntilDone"] or not j.get("flagged"):  # nothing bad: leave it stopped if it was
                        self.rpc("torrent-start", ids=[h])
                    log("repair: %s has %d bad bytes" % (t["name"], t["leftUntilDone"]))
                if t["error"] == 3:
                    j.update(phase="failed", t1=now)
                elif t["leftUntilDone"] == 0:
                    j.update(phase="fixed", t1=now)
                    log("repair: %s is complete" % t["name"])
            self.save()
            return any(j["phase"] in self.ACTIVE for j in self.jobs.values())

    @staticmethod
    def is_clean(j):
        return j["phase"] == "fixed" and bool(j.get("flagged")) and not j.get("bad")

    def clean_since(self, h):
        """When this torrent was last verified without finding anything bad (0 = never)."""
        with self.lock:
            j = self.jobs.get(h)
            return j.get("t1", 0) if j and self.is_clean(j) else 0

    def watch(self):
        with self.lock:
            if self.running:
                return
            self.running = True
        threading.Thread(target=self._watch, daemon=True).start()

    def _watch(self):
        while True:
            try:
                with self.lock:
                    if not self.step():
                        self.running = False
                        return
            except Exception as e:                  # Transmission restarting: keep trying
                log("repair: %r" % e)
            time.sleep(self.poll_s)


# ----------------------------------------------------------------------------- broken media list
BROKEN_ACTIONS = {
    "redownload": "The file is broken and can't be repaired: Transmission no longer has it, or verified it as intact, so "
                  "the release itself is bad (torrent.verified_intact: get a DIFFERENT release). Download this title again, "
                  "then remove the old file and update the Kodi library.",
    "verify": "Transmission still has this download (torrent.hash). Verify it first: if that finds bad blocks, starting the "
              "torrent fetches only those. If it finds none, the release itself is bad: get a different release.",
    "unknown": "The file is broken, but Transmission is not running now, so it is unknown whether it can be repaired. Don't "
               "download it again yet: ask for this list again when Transmission runs.",
    "check": "A few errors, may be hardly visible. Let a person look at the file before replacing it.",
    "ignore": "False alarm, the file plays normally. Do nothing.",
    "wait": "The file was replaced after the last health check. Do nothing until it has been checked again.",
}
# one message per opened file that says nothing about damage: encoder info text, a VBR MP3 frame cut by the seek,
# parameter sets repeated later in the stream
HARMLESS = re.compile(r"SEI type \d+ size \d+ truncated|\[mp3float .*Error while decoding MPEG audio frame|"
                      r"VPS \d+ does not exist")
STUB_BYTES = 5 << 20


def zero_tail(path, span=1 << 20):
    """Bytes of nothing but zeros at the end of the file (looks at the last MiB only)."""
    with open(path, "rb") as f:
        f.seek(max(0, os.path.getsize(path) - span))
        buf = f.read()
    return len(buf) - len(buf.rstrip(b"\0"))


def mp4_padding(path):
    """Bytes in top-level 'free'/'skip' boxes: zero-filled there is normal, not damage."""
    total, pos, size = 0, 0, os.path.getsize(path)
    with open(path, "rb") as f:
        for _ in range(1000):
            f.seek(pos)
            head = f.read(16)
            if len(head) < 8:
                break
            n, kind = int.from_bytes(head[:4], "big"), head[4:8]
            if n == 1:
                n = int.from_bytes(head[8:16], "big")
            elif n == 0:
                n = size - pos
            if n < 8:
                break
            if kind in (b"free", b"skip"):
                total += n
            pos += n
    return total


def judge(row, details, in_torrent):
    """(action, reason) for one flagged file. Pure rules on the stored check plus a look at the file's ends."""
    path, verdict = row["path"], row["verdict"]
    st = os.stat(path)
    if verdict == "MISSING" or st.st_size != row["size"] or abs(st.st_mtime - (row["mtime"] or 0)) > 1:
        return "wait", "The file changed since the last check"
    broken = "verify" if in_torrent else "redownload"
    if os.path.basename(path).startswith("~uTorrentPartFile"):
        return broken, "Not a video: a leftover of an unfinished torrent; there is no usable file for this title"
    if st.st_size < STUB_BYTES:
        return broken, "The file is only %d kB" % (st.st_size // 1000)
    if verdict in ("READ_ERROR", "CHANGED", "DAMAGED"):
        text = (row["summary"] or "").strip()
        if text.startswith("ffprobe failed"):
            text = "The file can't be opened (unreadable header)"
        return broken, text
    # WARNING
    ext = os.path.splitext(path)[1].lower()
    tail = zero_tail(path) if ext in (".mkv", ".avi", ".ts") else 0
    if tail >= 4096:
        return broken, "The end of the file is empty (last %d kB): the download never finished" % (tail // 1000)
    samples = (details.get("decode") or {}).get("samples") or []
    first = [s.get("first") or "" for s in samples]
    zero = row["zero_blocks"] or 0
    if zero and not (row["severe"] or row["other"]) and ext in (".mp4", ".m4v", ".mov") and mp4_padding(path) >= zero << 20:
        return "ignore", "The empty part is normal padding inside the MP4"
    if (samples and not zero and all(HARMLESS.search(f) for f in first)
            and all(s["severe"] <= 1 and s["other"] <= 5 and not s.get("audio") for s in samples)):
        return "ignore", "The same harmless message at every position"
    hit = [s for s in samples if s["severe"] or s["other"] >= 5 or s.get("audio")]
    if sum(s["other"] + s["severe"] for s in hit) >= 100:
        return broken, "Heavy errors around %s" % ", ".join("%d%%" % s["at"] for s in hit)
    where = "at every position checked" if hit and len(hit) == len(samples) else \
        "around " + ", ".join("%d%%" % s["at"] for s in hit) if hit else ""
    reason = ("%s %s" % ((row["summary"] or "Warnings").strip(), where)).strip()
    return ("verify" if in_torrent else "check"), reason


def media_facts(kind, ident):
    """Title, year, season/episode and the online ids: what is needed to find the same title again."""
    if kind == "movie":
        r = rows("SELECT c00 AS title, substr(premiered,1,4) AS year FROM movie_view WHERE idMovie=?", (ident,))
        ids = [("ids", "movie", ident)]
    else:
        r = rows("SELECT e.c00 AS title, e.strTitle AS show, substr(s.c05,1,4) AS show_year, e.idShow,"
                 " CAST(e.c12 AS INTEGER) AS season, CAST(e.c13 AS INTEGER) AS episode"
                 " FROM episode_view e LEFT JOIN tvshow s ON s.idShow = e.idShow WHERE e.idEpisode=?", (ident,))
        ids = [("ids", "episode", ident)] + ([("show_ids", "tvshow", r[0].pop("idShow"))] if r else [])
    out = r[0] if r else {}
    for key, media_type, i in ids:
        out[key] = {u["type"].lower(): u["value"] for u in rows(
            "SELECT type, value FROM uniqueid WHERE media_type=? AND media_id=?", (media_type, i))
            if u["type"].lower() in ("imdb", "tmdb", "tvdb") and u["value"]}
    return out


def torrent_files():
    """{real path of a finished or running download: torrent}, None when Transmission does not answer."""
    try:
        found = REPAIRS.rpc("torrent-get", fields=["hashString", "name", "downloadDir", "percentDone", "error",
                                                   "errorString", "files", "wanted", "trackerStats"])["torrents"]
    except Exception as e:
        log("broken: Transmission: %r" % e)
        return None
    out = {}
    for t in found:
        # error 3 without "is corrupt" = files deleted on purpose: the torrent can't be used to repair anything
        if t["error"] == 3 and "is corrupt" not in t["errorString"]:
            continue
        info = {"hash": t["hashString"], "name": t["name"], "percent_done": round(100 * t["percentDone"], 1),
                "seeders": max([x.get("seederCount", -1) for x in t["trackerStats"]] or [-1]),
                "wanted": [os.path.join(t["downloadDir"], f["name"]) for f, w in zip(t["files"], t["wanted"]) if w]}
        for f in t["files"]:
            out[os.path.realpath(os.path.join(t["downloadDir"], f["name"]))] = info
    return out


def torrent_state(t, checked):
    """What the torrent of a file flagged at `checked` is good for (public part of torrent_files())."""
    out = {k: v for k, v in t.items() if k != "wanted"}
    out["verified_intact"] = REPAIRS.clean_since(t["hash"]) > checked
    out["files_deleted"] = not all(os.path.exists(p) for p in t["wanted"])
    return out


def broken_media(action=None, verdict=None):
    """Everything the health patrol flagged, each with what to do about it."""
    con = sqlite3.connect("file:%s?mode=ro" % CONFIG["health_db"], uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        flagged = [dict(r) for r in con.execute(
            "SELECT path, kind, kodi_id, title, size, mtime, last_checked, verdict, summary, details, zero_blocks, severe,"
            " other FROM files WHERE in_library=1 AND verdict IS NOT NULL AND verdict != 'OK' ORDER BY title")]
    finally:
        con.close()
    if not os.path.isdir(CONFIG["media_root"]):
        raise Refused("The media drive is not connected.")
    torrents = torrent_files()
    items = []
    for r in flagged:
        if not os.path.exists(r["path"]):       # deleted on purpose: never ask to download it again
            continue
        t = (torrents or {}).get(os.path.realpath(r["path"]))
        t = t and torrent_state(t, r["last_checked"] or 0)
        repairable = bool(t) and not t["verified_intact"] and not t["files_deleted"]
        details = json.loads(r["details"] or "{}")
        try:
            act, reason = judge(r, details, repairable)
        except OSError as e:
            act, reason = "check", "Could not look at the file: %s" % e.strerror
        if torrents is None and act == "redownload":    # maybe a repair is enough: don't fetch it all again
            act = "unknown"
        items.append({"action": act, "reason": reason, "verdict": r["verdict"], "type": r["kind"], "id": r["kodi_id"],
                      "label": r["title"], **media_facts(r["kind"], r["kodi_id"]), "path": r["path"],
                      "size": r["size"], "video": (details.get("header") or {}).get("video"),
                      "checked": time.strftime("%Y-%m-%d", time.localtime(r["last_checked"])),
                      "torrent": t})
    order = list(BROKEN_ACTIONS)
    items.sort(key=lambda i: (order.index(i["action"]), i["label"].lower()))
    counts = {a: sum(i["action"] == a for i in items) for a in order}
    items = [i for i in items if (not action or i["action"] in action) and (not verdict or i["verdict"] in verdict)]
    return {"transmission": torrents is not None, "actions": BROKEN_ACTIONS, "counts": counts, "items": items}


def broken_csv(items, transmission=True):
    """The list as a spreadsheet; the BOM makes Excel read it as UTF-8."""
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["What to do", "Title", "Type", "Year", "Season", "Episode", "Episode title", "Problem", "Quality", "Size (MB)",
                "IMDb", "TMDB", "TVDB", "Checked", "In Transmission", "File"])
    for i in items:
        ids, tv = i.get("ids") or {}, i["type"] == "episode"
        w.writerow([i["action"], i.get("show" if tv else "title") or i["label"], i["type"],
                    i.get("show_year" if tv else "year"), i.get("season"), i.get("episode"), i.get("title") if tv else "",
                    i["reason"], i["video"], round((i["size"] or 0) / 1e6), ids.get("imdb"), ids.get("tmdb"), ids.get("tvdb"),
                    i["checked"], "yes" if i["torrent"] else "no" if transmission else "unknown", i["path"]])
    return b"\xef\xbb\xbf" + out.getvalue().encode()


# ----------------------------------------------------------------------------- http
SESSIONS = SessionManager()
DOWNLOADS = DownloadManager()
REPAIRS = RepairManager()
SHARES = ShareManager()


class Handler(BaseHTTPRequestHandler):
    server_version = "kodi-stream/0.1"

    def log_message(self, fmt, *args):
        # the code of a share link is a key: not in the log
        log("%s %s" % (self.address_string(), re.sub(r"(/share/)[^/? ]+", r"\1...", fmt % args)))

    def user(self):
        """Signed-in person (Nellika sign-in header); '' on the LAN site = the owner."""
        u = (self.headers.get("X-Auth-User") or "").strip().lower()
        return u if re.match(r"^[a-z0-9][a-z0-9._-]{0,31}$", u) else ""

    def is_owner(self):
        """Stricter than user(): a sign-in name that user() can't parse is not the owner."""
        return (self.headers.get("X-Auth-User") or "").strip().lower() in ("", CONFIG["owner_user"])

    def send_json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n).decode() or "{}") if n else {}

    # ---- guests: everything someone with a share link can reach, and nothing else
    GUEST_GET = re.compile(r"/api/share/([A-Za-z0-9_-]{32})(?:/?|/(info|poster|session|subs|hls\.min\.js|"
                           r"hls/(\d{10,20})/((?:master|stream_0)\.m3u8|seg_0_\d{5,9}\.ts)))")
    GUEST_POST = re.compile(r"/api/share/([A-Za-z0-9_-]{32})/(play|stop)")
    GUEST_WHY = {"expired": (410, "This link has expired."), "unknown": (404, "This link does not work (any more).")}

    def guest(self, routes):
        """Answer a request that comes with a share link; False when it is an ordinary one.
        The VPS marks the traffic it lets in without a sign-in with X-Share-Guest. That mark matters: for the rest
        of this API a request without X-Auth-User is the owner's, so a marked one never gets there."""
        u = urllib.parse.urlparse(self.path)
        if not u.path.startswith("/api/share/"):
            if self.headers.get("X-Share-Guest") is None:
                return False
            self.send_json({"error": "not found"}, 404)
            return True
        try:
            self.answer_guest(routes.fullmatch(u.path), urllib.parse.parse_qs(u.query))
        except Refused as e:
            self.send_json({"error": str(e)}, 409)
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:      # the text may hold a path: for the log only
            log("share request failed: %r" % e)
            self.send_json({"error": "This can't be played right now."}, 500)
        return True

    def answer_guest(self, m, q):
        if not m:
            return self.send_json({"error": "not found"}, 404)
        what = m.group(2)
        link, why = SHARES.find(m.group(1))
        if not what:                # the page itself, also for a dead link: it explains
            return self.send_guest_page(self.GUEST_WHY[why][0] if why else 200)
        if not link:
            code, text = self.GUEST_WHY[why]
            return self.send_json({"error": text}, code)
        if what == "info":
            return self.send_json(SHARES.info(link))
        if what == "play":
            return self.send_json(SHARES.play(link, self.read_json()))
        if what == "session":
            return self.send_json(SHARES.status(link, q.get("id", [""])[0]))
        if what in ("subs", "stop"):
            sid = str(self.read_json().get("session") or "") if what == "stop" else q.get("id", [""])[0]
            own = SESSIONS.share_session(link["id"], sid)
            if what == "stop":
                if own:
                    SESSIONS.stop(sid)
                return self.send_json({"ok": True})
            start = max(0, int(q.get("from", ["0"])[0] or 0))
            return self.send_json(SESSIONS.subs(sid, start) if own else {"cues": [], "next": start, "done": True})
        if what == "hls.min.js":
            return self.accel("/hls.min.js", "text/javascript", "private, max-age=86400")
        if what == "poster":
            raw = art_url(link["type"], link["item"]) if SHARES.meta(link) else None
            got = sized_thumb(raw, "large") if raw else None
            if not got:
                return self.send_json({"error": "not found"}, 404)
            return self.accel("/thumbcache/" + urllib.parse.quote(os.path.basename(got[0])), got[1],
                              "private, max-age=3600")
        sid, name = m.group(3), m.group(4)      # a file of the guest's own stream
        if not SESSIONS.share_session(link["id"], sid):
            return self.send_json({"error": "not found"}, 404)
        return self.accel("/hls/%s/%s" % (sid, name),
                          "video/mp2t" if name.endswith(".ts") else "application/vnd.apple.mpegurl", "no-store")

    def accel(self, uri, ctype, cache):
        """Let nginx send a file: this uri is one of its own locations."""
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", cache)
        self.send_header("X-Accel-Redirect", uri)
        self.end_headers()

    def send_guest_page(self, code):
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "share.html"), "rb") as f:
            body = f.read()
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; "
                         "connect-src 'self'; media-src 'self' blob:; worker-src blob:; base-uri 'none'; "
                         "form-action 'none'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.guest(self.GUEST_GET):
            return
        u = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(u.query)
        p = u.path
        try:
            if p == "/api/health":
                return self.send_json({"ok": True, "db": os.path.basename(db_path()), "session": SESSIONS.status(),
                                       "sessions": SESSIONS.all(),
                                       "mem_available_kb": mem_available_kb()})
            if p == "/api/me":
                return self.send_json({"user": self.user() or CONFIG["owner_user"],
                                       "name": urllib.parse.unquote(self.headers.get("X-Auth-Name") or "")})
            if p in ("/api/movies", "/api/shows"):
                arg = lambda k, d="": q.get(k, [d])[0]
                fn = movies if p == "/api/movies" else shows
                return self.send_json(fn(arg("q"), int(arg("limit", 60)), int(arg("offset", 0)),
                                         arg("sort", "added"), arg("genre"), arg("unwatched") == "1", self.user()))
            if p == "/api/genres":
                return self.send_json(genres("tvshow" if q.get("type", ["movie"])[0] in ("tvshow", "show") else "movie"))
            m = re.match(r"^/api/shows/(\d+)/episodes$", p)
            if m:
                return self.send_json(episodes(int(m.group(1)), self.user()))
            m = re.match(r"^/api/item/(movie|episode)/(\d+)$", p)
            if m:
                meta = item(m.group(1), int(m.group(2)), self.user())
                if not meta:
                    return self.send_json({"error": "not found"}, 404)
                available = os.path.exists(meta["path"])
                probe = ffprobe(meta["path"]) if available else None
                if probe:
                    probe["subs"] += external_subs(meta["path"])
                    v = probe.pop("video")
                    probe["video"] = {"codec": v.get("codec_name"), "width": v.get("width"), "height": v.get("height"),
                                      "pix_fmt": v.get("pix_fmt"), "index": v.get("index")} if v else None
                meta.update({"available": available, "probe": probe,
                             "size": os.path.getsize(meta["path"]) if available else 0,
                             "qualities": list(CONFIG["qualities"]), "default_quality": quality(None)[0]})
                return self.send_json(meta)
            m = re.match(r"^/api/(direct|download/original)/(movie|episode)/(\d+)$", p)
            if m:
                meta = item(m.group(2), int(m.group(3)))
                if not meta or not os.path.exists(meta["path"]):
                    return self.send_json({"error": "not found"}, 404)
                rel = os.path.relpath(meta["path"], CONFIG["media_root"])
                self.send_response(200)
                if m.group(1) == "direct":
                    self.send_header("Content-Type", "video/mp4")
                else:
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Disposition", attachment(os.path.basename(meta["path"])))
                self.send_header("X-Accel-Redirect", "/media/" + urllib.parse.quote(rel))
                self.end_headers()
                return
            if p == "/api/shares":
                return self.send_json({"allowed": True, "days": CONFIG["share_days"], "items": SHARES.list()}
                                      if self.is_owner() else {"allowed": False, "items": []})
            if p == "/api/repairs":
                return self.send_json(REPAIRS.list() if self.is_owner() else {"allowed": False, "items": []})
            if p == "/api/broken":
                if not self.is_owner():
                    return self.send_json({"error": "Only the owner can see this"}, 403)
                pick = lambda k: {x.strip() for x in ",".join(q.get(k, [])).split(",") if x.strip()}
                want, verdicts = pick("action"), {v.upper() for v in pick("verdict")}
                if want - set(BROKEN_ACTIONS):
                    return self.send_json({"error": "action must be one of: " + ", ".join(BROKEN_ACTIONS)}, 400)
                try:
                    res = broken_media(want, verdicts)
                except Refused as e:
                    return self.send_json({"error": str(e)}, 503)
                as_file = q.get("download", [""])[0]
                if as_file not in ("csv", "json"):
                    return self.send_json(res)
                data = broken_csv(res["items"], res["transmission"]) if as_file == "csv" else json.dumps(res, indent=1, ensure_ascii=False).encode()
                self.send_response(200)
                self.send_header("Content-Type", ("text/csv" if as_file == "csv" else "application/json") + "; charset=utf-8")
                self.send_header("Content-Disposition", attachment(time.strftime("broken-media-%Y-%m-%d.") + as_file))
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
                return
            if p == "/api/downloads":
                du = shutil.disk_usage(CONFIG["download_dir"])
                return self.send_json({"jobs": DOWNLOADS.list(), "free_gb": round(du.free / 1e9, 1)})
            m = re.match(r"^/api/download/file/([\w.-]+\.mp4)$", p)
            if m:
                job = DOWNLOADS.get_done(m.group(1))
                if not job:
                    return self.send_json({"error": "not found"}, 404)
                self.send_response(200)
                self.send_header("Content-Type", "video/mp4")
                self.send_header("Content-Disposition", attachment(job["filename"]))
                self.send_header("X-Accel-Redirect", "/dlcache/" + urllib.parse.quote(job["name"]))
                self.end_headers()
                return
            m = re.match(r"^/api/thumb/(movie|show|episode)/(\d+)$", p)
            if m:
                raw = art_url(m.group(1), int(m.group(2)))
                got = None
                if raw:
                    try:
                        got = sized_thumb(raw, q.get("size", [""])[0])
                    except Exception as e:
                        log("thumb %s failed: %r" % (raw[:80], e))
                if not got:
                    return self.send_json({"error": "no art"}, 404)
                cpath, ctype = got
                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Cache-Control", "public, max-age=%d, immutable" % CONFIG["thumb_max_age"])
                self.send_header("X-Accel-Redirect", "/thumbcache/" + urllib.parse.quote(os.path.basename(cpath)))
                self.end_headers()
                return
            if p == "/api/subs":
                return self.send_json(SESSIONS.subs(q.get("id", [""])[0], int(q.get("from", ["0"])[0] or 0)))
            if p == "/api/session":
                return self.send_json(SESSIONS.status(q.get("id", [""])[0] or None))
            return self.send_json({"error": "not found"}, 404)
        except Exception as e:
            log("GET %s failed: %r" % (p, e))
            return self.send_json({"error": str(e)}, 500)

    def do_POST(self):
        if self.guest(self.GUEST_POST):
            return
        p = urllib.parse.urlparse(self.path).path
        try:
            body = self.read_json()
            if p == "/api/play":
                res = SESSIONS.start(body["type"], int(body["id"]), float(body.get("offset") or 0),
                                     body.get("audio"), body.get("sub") or None,
                                     (body.get("enc") if (CONFIG.get("allow_hw_encoder") and body.get("enc") in ("auto", "x264", "rkmpp"))
                                      else CONFIG["default_encoder"]), body.get("quality"),
                                     str(body.get("client") or "")[:64] or None,
                                     codec="hevc" if body.get("video") == "hevc" else "h264")
                return self.send_json(res)
            if p == "/api/download":
                return self.send_json(DOWNLOADS.add(body["type"], int(body["id"]), body.get("quality"),
                                                    body.get("audio"), body.get("sub") or None))
            if p == "/api/download/delete":
                return self.send_json({"ok": DOWNLOADS.delete(str(body.get("name") or ""))})
            if p in ("/api/shares", "/api/shares/revoke"):
                # JSON only: see /api/repair
                if not self.is_owner() or not (self.headers.get("Content-Type") or "").startswith("application/json"):
                    return self.send_json({"error": "Only the owner can share"}, 403)
                if p == "/api/shares/revoke":
                    SHARES.revoke(str(body.get("id") or ""))
                    return self.send_json({"ok": True})
                try:
                    return self.send_json(SHARES.create(body.get("type"), int(body["id"]), body.get("days")))
                except Refused as e:
                    return self.send_json({"error": str(e)}, 409)
            if p == "/api/repair":
                # a JSON content type can't be sent cross-site without a CORS preflight, which we never answer
                if not self.is_owner() or not (self.headers.get("Content-Type") or "").startswith("application/json"):
                    return self.send_json({"error": "Only the owner can repair downloads"}, 403)
                try:
                    REPAIRS.start(str(body.get("hash") or ""), body.get("confirm") is True)
                except Refused as e:
                    return self.send_json({"error": str(e), "confirm": e.confirm}, 409)
                return self.send_json({"ok": True})
            if p == "/api/stop":
                SESSIONS.stop(str(body.get("session") or "") or None, str(body.get("client") or "")[:64] or None)
                return self.send_json({"ok": True})
            if p == "/api/progress":
                return self.send_json(save_progress(body["type"], int(body["id"]), float(body.get("position") or 0),
                                                    float(body.get("duration") or 0), self.user()))
            return self.send_json({"error": "not found"}, 404)
        except Exception as e:
            log("POST %s failed: %r" % (p, e))
            return self.send_json({"error": str(e)}, 500)


if __name__ == "__main__":
    log("kodi-stream on %s:%d, db %s, run dir %s" % (CONFIG["bind"], CONFIG["port"], db_path(), CONFIG["run_dir"]))
    threading.Thread(target=warm_thumbs, daemon=True).start()
    REPAIRS.watch()     # continue a repair that was running when the service stopped
    ThreadingHTTPServer((CONFIG["bind"], CONFIG["port"]), Handler).serve_forever()
