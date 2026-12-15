#!/usr/bin/env python3
"""kodi-artwork: keep the library's artwork as files beside the media on the LaCie.

Kodi's art table mostly holds web links. This service downloads each picture once, stores it under
Kodi's own naming next to the video / show, and points Kodi at the file through JSON-RPC (it never
writes Kodi's database itself). Existing files are never overwritten. It waits while Kodi plays or
kodi-stream streams, and rescans for new titles every few minutes. Actor photos are left out.

  kodi-artwork.py              run as a service
  kodi-artwork.py --dry-run    print what would be stored where
  kodi-artwork.py --once [N]   one pass (at most N titles), then exit
"""
import base64
import collections
import concurrent.futures
import glob
import hashlib
import json
import os
import re
import socket
import sqlite3
import ssl
import subprocess
import sys
import threading
import time
import urllib.request

from PIL import Image

MOUNT = "/var/media/lacie"
MEDIA = MOUNT + "/Media"
SETS = MEDIA + "/Movie Sets Artwork"          # movie sets have no folder of their own
TMP = MOUNT + "/.kodi-artwork-tmp"            # same disk: a finished file is linked into place
STATE = "/home/pi/kodi-artwork"               # undo log + retry times
DB_GLOB = "/home/pi/.kodi/userdata/Database/MyVideos*.db"
RPC = "http://127.0.0.1:8080/jsonrpc"
HEALTH = "http://127.0.0.1:8090/api/health"
TYPES = ("poster", "fanart", "clearlogo", "clearart", "banner", "landscape", "discart", "keyart", "characterart")
SLOW = "assets.fanart.tv"                     # 1-10 KB/s from here; through a tunnel when there is one
TUNNEL = ("127.0.0.1", 18443)
SCAN_EVERY = 300
MIN_FREE = 50 * 10**9
IDS = {"movie": ("SetMovieDetails", "movieid"), "tvshow": ("SetTVShowDetails", "tvshowid"),
       "season": ("SetSeasonDetails", "seasonid"), "episode": ("SetEpisodeDetails", "episodeid"),
       "set": ("SetMovieSetDetails", "setid")}
EXT = {"JPEG": ".jpg", "PNG": ".png", "WEBP": ".webp", "GIF": ".gif"}

lock = threading.Lock()
direct = threading.Lock()                     # without the tunnel: one slow download at a time
_tunnel_lock = threading.Lock()
stats = collections.Counter()


def log(msg):
    print(msg, flush=True)


def rpc(method, params=None):
    req = urllib.request.Request(RPC, json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                                                  "params": params or {}}).encode(),
                                 {"Content-Type": "application/json",
                                  "Authorization": "Basic " + base64.b64encode(b"kodi:kodi").decode()})
    with urllib.request.urlopen(req, timeout=30) as r:
        out = json.load(r)
    if "error" in out:
        raise RuntimeError("%s: %s" % (method, out["error"]))
    return out["result"]


def busy():
    """Reason to wait, or None. Anything we cannot check counts as busy."""
    if not os.path.ismount(MOUNT):
        return "LaCie not mounted"
    s = os.statvfs(MOUNT)
    if s.f_bavail * s.f_frsize < MIN_FREE:
        return "LaCie nearly full"
    try:
        if rpc("Player.GetActivePlayers"):
            return "Kodi is playing"
    except Exception as e:
        return "Kodi not reachable (%s)" % type(e).__name__
    try:
        with urllib.request.urlopen(HEALTH, timeout=10) as r:
            if json.load(r).get("sessions"):
                return "kodi-stream is streaming"
    except Exception:
        pass                                  # stream service down: nothing to disturb
    return None


def wait_idle():
    said = None
    while True:
        why = busy()
        if not why:
            return
        if why != said:
            log("waiting: " + why)
            said = why
        time.sleep(20)


def rows(sql, args=()):
    path = max(glob.glob(DB_GLOB), key=lambda p: int(re.search(r"(\d+)\.db$", p).group(1)))
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def video_base(path):
    """Path prefix for a video's artwork: '<video name>-', or '<folder>/' for disc folders."""
    if not path.startswith(MEDIA + "/") or "://" in path:
        return None
    folder, name = os.path.split(path)
    if name.lower().endswith((".ifo", ".bdmv")):
        while os.path.basename(folder).upper() in ("VIDEO_TS", "BDMV"):
            folder = os.path.dirname(folder)
        return folder + "/"
    return os.path.splitext(path)[0] + "-"


def wanted():
    """[(media_type, id, {type: (url, path without extension)})] for art that is still a web link."""
    art = collections.defaultdict(dict)
    for mt, mid, t, url in rows("SELECT media_type, media_id, type, url FROM art WHERE url LIKE 'http%'"):
        if mt in IDS and (t in TYPES or (mt == "episode" and t == "thumb")):
            art[mt, mid][t] = url
    base = {}
    for i, p in rows("SELECT idMovie, strPath||strFileName FROM movie_view"):
        base["movie", i] = video_base(p)
    shows = {}
    for i, p in rows("SELECT idShow, strPath FROM tvshow_view"):
        if p and p.startswith(MEDIA + "/") and p.rstrip("/").count("/") > MEDIA.count("/") + 1:
            shows[i] = base["tvshow", i] = p.rstrip("/") + "/"
    for i, show, n in rows("SELECT idSeason, idShow, season FROM seasons"):
        if show in shows:
            base["season", i] = shows[show] + {-1: "season-all", 0: "season-specials"}.get(n, "season%02d" % n) + "-"
    used = set()
    for i, p, s, e in rows("SELECT idEpisode, strPath||strFileName, CAST(c12 AS INTEGER), CAST(c13 AS INTEGER)"
                           " FROM episode_view ORDER BY CAST(c12 AS INTEGER), CAST(c13 AS INTEGER)"):
        b = video_base(p)
        if b in used:                         # several episodes in one file: each keeps its own picture
            b += "S%02dE%02d-" % (s, e)
        used.add(b)
        base["episode", i] = b
    for i, name in rows("SELECT idSet, strSet FROM sets"):
        base["set", i] = "%s/%s/" % (SETS, re.sub(r'[\\/:*?"<>|]', "_", name).strip(". ") or "set %d" % i)
    order = list(IDS)
    out = []
    for (mt, mid), types in sorted(art.items(), key=lambda x: (order.index(x[0][0]), -x[0][1])):
        b = base.get((mt, mid))
        if b:
            out.append((mt, mid, {t: (u, b + t) for t, u in types.items()}))
    return out


# ---------------------------------------------------------------- retry times + undo log
def load_retry():
    try:
        with open(STATE + "/retry.json") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


retry = {}


def failed(url, why, gone):
    with lock:
        n = retry.get(url, {}).get("n", 0) + 1
        wait = 7 * 86400 if gone else min(86400, 1800 * 2 ** min(n, 6))
        retry[url] = {"n": n, "at": time.time() + wait, "why": why}
        stats["failed"] += 1


def save_retry():
    with lock:
        with open(STATE + "/retry.json.tmp", "w") as f:
            json.dump(retry, f)
        os.replace(STATE + "/retry.json.tmp", STATE + "/retry.json")


# ---------------------------------------------------------------- download + store
_tunnel = {"at": 0, "up": False}


def tunnel_up():
    """True when fanart.tv answers through the tunnel (a full TLS handshake: the local end of an
    SSH tunnel accepts connections even when the far end is down). Checked at most every 30 s."""
    with _tunnel_lock:
        if time.time() - _tunnel["at"] > 30:
            try:
                with socket.create_connection(TUNNEL, timeout=10) as c:
                    with ssl.create_default_context().wrap_socket(c, server_hostname=SLOW):
                        up = True
            except OSError:
                up = False
            if up != _tunnel["up"]:
                log("fanart.tv: " + ("through the tunnel" if up else "direct (slow)"))
            _tunnel.update(at=time.time(), up=up)
        return _tunnel["up"]


def download(url):
    """Fetch to TMP (resuming an earlier part); return (path, extension) of a verified image, or None."""
    tmp = "%s/%s" % (TMP, hashlib.sha1(url.encode()).hexdigest())
    cmd = ["curl", "-fsSL", "--max-filesize", "40000000", "--connect-timeout", "20", "-A", "kodi-artwork/1.0",
           "-C", "-", "-o", tmp, "-w", "%{http_code}"]
    slow = SLOW in url and not tunnel_up()
    if SLOW in url and not slow:
        cmd += ["--connect-to", "%s:443:%s:%d" % ((SLOW,) + TUNNEL)]
    cmd += ["-m", "1200" if slow else "120", url]
    if slow:
        with direct:
            r = subprocess.run(cmd, capture_output=True, text=True)
    else:
        r = subprocess.run(cmd, capture_output=True, text=True)
    code = r.stdout.strip()[-3:]
    if r.returncode and code != "416":        # 416: the earlier part was already complete
        failed(url, (r.stderr.strip() or "curl %d" % r.returncode)[:160], code in ("403", "404", "410"))
        return None
    try:
        with Image.open(tmp) as im:
            im.load()
            return tmp, EXT[im.format]
    except Exception as e:
        if os.path.exists(tmp):
            os.unlink(tmp)
        failed(url, "not a usable image: %r" % e, False)
        return None


def readable(path):
    try:
        with Image.open(path) as im:
            im.load()
        return True
    except Exception:
        return False


def store(url, stem):
    """Put url's picture at stem + extension; return the path. A file already there is kept and used."""
    for ext in (".jpg", ".png", ".jpeg", ".webp"):
        if os.path.exists(stem + ext):
            if readable(stem + ext):
                stats["already there"] += 1
                return stem + ext
            failed(url, "unreadable file already at " + stem + ext, True)
            return None
    folder = os.path.dirname(stem)
    if stem.startswith(SETS + "/"):
        for d in (SETS, folder):
            if not os.path.isdir(d):
                os.mkdir(d)
                os.chmod(d, 0o2775)
    if not os.path.isdir(folder):
        failed(url, "folder missing: " + folder, False)
        return None
    got = download(url)
    if not got:
        return None
    tmp, ext = got
    owner = os.stat(folder)
    os.chown(tmp, owner.st_uid, owner.st_gid)
    os.chmod(tmp, 0o664)
    if not os.path.ismount(MOUNT):
        return None
    try:
        os.link(tmp, stem + ext)              # fails if the name exists: never overwrites
        stats["stored"] += 1
        stats["bytes"] += os.path.getsize(tmp)
    except FileExistsError:
        pass
    os.unlink(tmp)
    return stem + ext


def process(job):
    mt, mid, art = job
    try:
        new = {}
        for t, (url, stem) in art.items():
            if retry.get(url, {}).get("at", 0) > time.time():
                continue
            wait_idle()
            path = store(url, stem)
            if path:
                new[t] = path
        if not new:
            return
        with lock:
            # the title may have been refreshed or removed meanwhile: only replace the links we fetched
            now = dict(rows("SELECT type, url FROM art WHERE media_type=? AND media_id=?", (mt, mid)))
            new = {t: p for t, p in new.items() if now.get(t) == art[t][0]}
            if not new:
                return
            with open(STATE + "/original-links.jsonl", "a") as f:
                f.write(json.dumps({"type": mt, "id": mid, "links": {t: art[t][0] for t in new}, "files": new}) + "\n")
            method, key = IDS[mt]
            rpc("VideoLibrary." + method, {key: mid, "art": new})
            stats["linked"] += len(new)
            time.sleep(0.05)
    except Exception as e:
        stats["errors"] += 1
        log("%s %s: %r" % (mt, mid, e))


def one_pass(limit=None):
    jobs = wanted()
    now = time.time()
    jobs = [j for j in jobs if any(retry.get(u, {}).get("at", 0) <= now for u, _ in j[2].values())][:limit]
    if not jobs:
        return
    stats.clear()
    log("%d titles with artwork to store (%d pictures)" % (len(jobs), sum(len(j[2]) for j in jobs)))
    # slow host apart from the rest, so it never holds up the others
    split = lambda j, slow: (j[0], j[1], {t: x for t, x in j[2].items() if (SLOW in x[0]) == slow})
    with concurrent.futures.ThreadPoolExecutor(3) as a, concurrent.futures.ThreadPoolExecutor(4) as b:
        fs = [a.submit(process, s) for s in (split(j, False) for j in jobs) if s[2]]
        fs += [b.submit(process, s) for s in (split(j, True) for j in jobs) if s[2]]
        last = time.time()
        for n, _ in enumerate(concurrent.futures.as_completed(fs), 1):
            if time.time() - last > 60:
                last = time.time()
                save_retry()
                log("progress %d/%d: %s" % (n, len(fs), dict(stats)))
    save_retry()
    log("pass done: %s" % dict(stats))


def main():
    if "--dry-run" in sys.argv:
        for mt, mid, art in wanted():
            for t, (url, stem) in art.items():
                print(mt, mid, t, url, "->", stem)
        return
    os.makedirs(STATE, exist_ok=True)
    retry.update(load_retry())
    wait_idle()
    os.makedirs(TMP, exist_ok=True)
    if "--once" in sys.argv:
        rest = sys.argv[sys.argv.index("--once") + 1:]
        return one_pass(int(rest[0]) if rest else None)
    while True:
        wait_idle()
        try:
            one_pass()
        except Exception as e:
            log("pass failed: %r" % e)
        time.sleep(SCAN_EVERY)


if __name__ == "__main__":
    main()
