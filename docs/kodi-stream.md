# kodi-stream — runbook (MVP deployed 2026-09-12)

On-demand HLS streaming of the Kodi library for phones/laptops. Plan + design:
`docs/plan-hls-streaming-service-2026-09-12.md`. Source of truth in this repo: `services/kodi-stream/`.

## Auth — cookie login (2026-09-12, iOS home-screen friendly)
`stream.nellika.io` used HTTP Basic auth, which iOS home-screen (standalone) web apps cannot autofill
from Keychain. Added a **cookie login** on the VPS: an HTML form with `autocomplete=username`/
`current-password` → iOS offers to save & autofill it, validates against the shared `torrent-add.htpasswd`
(via `htpasswd -vi`), sets a signed (HMAC) 90-day cookie. nginx `satisfy any` accepts the cookie
(`auth_request` → `/_authcheck`) OR Basic auth (fallback for existing/programmatic clients); no auth →
`error_page 401` redirects to `/_login`. Files (repo `services/kodi-stream/vps/`): `stream-auth.py`
(stdlib service, `127.0.0.1:8091`, systemd `stream-auth.service`), `stream.nellika.io.conf`, key at
`/etc/stream-auth.key`. Only the stream vhost changed; `torrent-add.nellika.io` is a separate vhost,
untouched. Logout: `/_logout`.

## Where
- URL: **https://stream.nellika.io** (VPS nginx: wildcard cert + Basic auth "Torrent Services", same
  credentials as torrent-add) → frps → frpc `[kodi-stream]` → box nginx `127.0.0.1:8088`.
- Box: `/opt/kodi-stream/stream-api.py` (systemd `kodi-stream.service`, user pi, groups video/render/
  media, `MemoryMax=1200M Nice=10 CPUWeight=50`), API on `127.0.0.1:8090`; nginx site
  `/etc/nginx/sites-available/kodi-stream` (page + `/hls/` + `/api/` proxy + internal `/media/`
  alias of `/var/media/lacie/Media` for direct play); run dir `/home/pi/kodi-stream-run/<session>/`
  (rolling window, wiped on stop/start); page `/opt/kodi-stream/static/` (index.html + hls.js 1.5.17).
- Config overrides: `/opt/kodi-stream/config.json` (see `CONFIG` in the script: bitrates,
  `qualities`, `direct_max_bitrate`, `pace_readrate`, `download_*`, Kodi RPC creds, ffmpeg paths).

## How it plays (decision per item, `decide()` in the script)
| source | mode | who does the work |
|---|---|---|
| H.264 ≤1280w ≤3.5 Mbps 8-bit + AAC in MP4/MOV, no subtitle chosen | `direct` | nginx serves the file (range requests) |
| same class but MKV / non-AAC audio / subtitle chosen | `remux` | `-c:v copy`, audio→AAC, HLS |
| H.264/HEVC 8- or 10-bit 4:2:0 (encoder `auto`, the default since 2026-12-12) | `transcode-hw`, enc `unified` | ONE `/opt/ffmpeg-unified` process: v4l2request decode → RGA3 `scale_rkrga` → `h264_rkmpp` → mpegts pipe → mainline mux + AAC |
| other 8-bit HW codecs (VP9/VP8/MPEG-2/AV1), or encoder `x264` chosen | `transcode-hw`, enc `x264` | mainline ffmpeg v4l2request decode → NV12 pipe → libx264 |
| XviD / VC-1 / anything else | `transcode-sw`, enc `x264` | mainline ffmpeg SW decode (8 thr) → same pipe (refused if MemAvailable < 800 MB) |
Sessions are HLS **EVENT** playlists (since 2026-10-31): every segment stays until Stop, encoded as
fast as the box can (`pace_readrate: 0`; N = `-readrate N`; legacy `pace_realtime: true` = 1x), so a
paused viewer never loses the place and a slow link can buffer ahead (~1.1 GB/h at 720p in the run
dir, wiped on stop/start). Before this the window was 8 x 4 s with `-re` + `delete_segments`: a pause
longer than ~30 s let the unseen segments be deleted and the player jumped to the live edge.
**x265 (since 2026-12-28).** `/api/play` takes `"video": "hevc"`; the unified chain then encodes with `hevc_rkmpp`
(same VEPU580, same load, 8-bit Main) at `hevc_bitrates` (720p 1.5 Mbps instead of 2.5, same measured quality) and the
session is fMP4 HLS tagged `hvc1` (`init_0.mp4` + `seg_0_*.mp4`). Sources outside the unified chain, direct/remux, share
links, downloads and pages that don't ask stay H.264; `allow_hevc: false` switches it off. The page's **Format** choice
(title sheet + player) is per device: Auto = x265 when the browser claims it and it really played here. `watchHevc()`
goes back to H.264 at the same position when there is no picture (5 s), it hangs (8 s) or > 30 % of the frames drop
(20 s) and remembers it (`localStorage ks.hevc` = ok/bad); a TV asks "Is the picture good?" after 10 s. iPhones report
`totalVideoFrames` 0 always, so pictures are counted with `requestVideoFrameCallback`. The encoder is not bit-repeatable
(idle runs differ too): judge it with SSIM, not checksums. Known, H.264 too: with copied AAC audio the video can start a
few seconds after the sound (audio starts at the previous keyframe; Waterworld at 900 s: 3.6 s).
Seek inside the produced range = plain player seek; outside it = new session at the offset (page keeps
absolute time). Quality per session: `720p` 2.5 Mbps / `540p` 1.2 Mbps / `360p` 0.6 Mbps
(`qualities`); a source only plays direct/remux when it already fits the chosen quality. Text subtitles (embedded or `.srt` beside the
file) → WebVTT rendition in the HLS master (hls.js/Safari render; default track on). Resume: page
posts every 30 s / on pause / stop / page hide → Kodi JSON-RPC `SetMovieDetails`/`SetEpisodeDetails`
(playcount +1 at ≥90 %), or the `bookmark` table if Kodi is down.

## Verified 2026-09-12 (through box nginx)
catalogue (movies/search/shows/episodes), item probe, `transcode-hw` (3086 @600 s, ready in ~4 s,
+8 s produced in 8 s), `remux` (2270), `transcode-sw` 10-bit (3088), subtitles (2464 eng → master
`EXT-X-MEDIA:TYPE=SUBTITLES` + `stream_0_vtt.m3u8` + `.vtt`), `direct` (3020: 206 partial,
video/mp4), stop wipes run dir, resume round-trip via Kodi, 0 kernel encoder events.

## Operate
```
ssh kodi_root systemctl status kodi-stream nginx     # health
curl -s http://127.0.0.1:8088/api/health             # on the box
journalctl -u kodi-stream -f                         # API log (one line per request)
cat /home/pi/kodi-stream-run/*/ffmpeg.log            # live session: DEC/ENC command lines + errors
systemctl restart kodi-stream                        # kills the session too
```
Redeploy after editing the repo copy: `scp services/kodi-stream/* kodi:/home/pi/scratch/kodi-stream-deploy/`
then as root copy into `/opt/kodi-stream` / `/etc/nginx/sites-available/kodi-stream` /
`/etc/systemd/system/kodi-stream.service`, `nginx -t && systemctl reload nginx`,
`systemctl restart kodi-stream`.

## 2026-09-12 evening — "artifacts on moving objects" (Danny's phone) → ROOT CAUSE + FIX
Symptom: horizontal smears following motion, on several movies. Method: PSNR of encodes against the
identical raw frames (`ffmpeg … -lavfi psnr`, per-frame stats), contact sheets, and isolating each
stage. Findings (John Wick 2, 30 s, 720p, 2.5 Mbps):
| stage | result |
|---|---|
| `h264_rkmpp` fed from a raw FILE | min 39 dB, median 55, 0 bad frames — encoder + driver are fine |
| raw → pipe → encoder, unpaced | clean (0 bad) |
| raw → pipe → encoder, `-re` paced | 3 bad frames of 679 (encoder dislikes slow feed, minor) |
| HW decode (v4l2request) → file, unpaced | **bit-exact** with SW decode |
| HW decode → file, `-re` paced | bursts of torn frames (487-493, 602-6xx) — **the culprit** |
| HW decode `-re` + `-extra_hw_frames 12` → file | **bit-exact** |
| full paced pipeline + extra_hw_frames 12 | 4 low frames / 720 (cut + hard stretch, same in unpaced) |
| full pipeline unpaced + extra_hw_frames 12 | 0 bad, median 50 dB |
Root cause: when the HW decoder is throttled (pacing or pipe back-pressure) its V4L2 capture pool
runs dry and buffers still being read by `hwdownload` are recycled → torn frames → encoded faithfully
→ smears on motion. Fix deployed: decoder always runs with `-extra_hw_frames 12` (config
`extra_hw_frames`). Also added `pace_realtime=false` mode (no `-re`, keep all segments of the session,
`hls_list_size 0`) for max quality at the cost of a burst of CPU/disk per session (~1.1 GB/h, wiped on
stop). Burst pacing via SIGSTOP is NOT viable (the encoder's async frame/packet matching breaks).
Same lesson as Kodi's DRMPRIME `extra_hw_frames` (V4L2 `VIDEO_MAX_FRAME` = 32 caps DPB+extra).

## 2026-09-12 — HW-encoder smear: full investigation, root cause, and DECISION (SW encode)
Danny's remote playback smeared on the top ~1/8 of the frame on moving scenes, on every player.
After a long, at times misled, investigation the cause is now understood and the shipping decision made.

### ROOT CAUSE — DDR / memory-bus contention starves the VEPU580 encoder
The `h264_rkmpp` (VEPU580) encoder loses memory-bus arbitration whenever anything else touches DDR,
and reads stale reference data, smearing the top macroblock rows of inter frames. Proven by encoding
the SAME clean raw under different concurrent load (streaky frames / 866):

| concurrent activity while encoding a clean file | streaks |
|---|---|
| nothing (idle box) | **0** |
| the stream's own decoder running (decode+encode concurrent) | 10–17 |
| Kodi decoding 4K | 152 |
| Kodi + 2 extra decoders | 281 |

The decoder (rkvdec) is tolerant — it stalls and waits for the bus, so Kodi playback and the decoded
frames themselves are always clean (verified 0). Only the encoder, whose real-time reconstruction
cannot stall, corrupts. This is why it is confined to the top rows (its reference reads).

### What did NOT fix it (with evidence, so we don't repeat)
- **MPP single task slot (`task_cnt=1`, mpp.c patch): HARMFUL, reverted.** It made even an idle file
  encode 158 streaks (was 0). An earlier "48→6 fix" claim was a measurement confounded by Kodi state.
  The original dual-core MPP encodes a file cleanly (0); it is restored and is the correct MPP.
- **QoS priority (driver patch):** `QOS_PRIORITY` @ `0xfdf60000` (offset 0x08) default reads
  `0x80000000` (FlexNoC high-bit format, NOT the 2-bit field first assumed). `0x3` made it WORSE
  (489), `0xffffffff` best under heavy load (91) but **no help at light contention** (realistic
  6 stayed 6). Left as a live-tunable module param `rkvenc.qos_priority` (default 0 = no write).
- CACHABLE input buffers, larger pinned hwframe pool, every rate-control mode, `-flags +low_delay`,
  pacing (`-re`), bigger input `-thread_queue_size` / RAM ring buffer — none eliminated it.
- ⚠️ The kernel device-tree row-cache buffer is NOT the cause; a p4/DTB reflash would do nothing
  (the encoder external line buffer is only used above 4096 px wide; inactive at 720p).

### What helped most — chunked sequential decode→RAM→encode (Danny's idea)
Per HLS segment: HW-decode ~4s into `/dev/shm` (decoder only) → HW-encode that RAM buffer (encoder
only) → mux audio (CPU only). Decode and encode never overlap, so the encoder is not starved.
**Standalone: 0 streaks at 6.7x real time, zero SSD writes (RAM).** Implemented in `stream-api.py`
(`_launch_chunked`, `SessionManager._run_step`) and it is kept, dormant, behind `allow_hw_encoder`.
BUT in real playback nginx serves segments to the client concurrently with the encode, and that light
I/O is enough to bring a few smeared frames back — still visible on the iPhone. So it is close but
not clean enough to ship as the default.
- Bug fixed along the way: the chunked mux had no audio duration bound, so each 4s segment muxed the
  whole film's audio (a 114 MB "segment", "up and not playing"). Fixed with `-t seglen -shortest`.

### DECISION (2026-09-12): ship SOFTWARE encode (x264)
`default_encoder=x264`, `allow_hw_encoder=False`. `libx264 -preset veryfast` 720p is clean on every
player, ~1 CPU core at real time, HW decode still used for 8-bit sources. For 10-bit sources decode is
software anyway (see below), so a software 720p encode on top is cheap and the pragmatic choice.
The chunked HW path stays in the code for when the encoder-contention or the 10-bit path is solved.

### 10-bit and the NV15 path — THE NEXT THING TO WORK ON
10-bit HEVC HW decode works for **Kodi playback** (rkvdec → NV15 → display plane, zero copy). It does
NOT work for the **streaming re-encode** path: the decoded 10-bit frame is NV15 (10-bit packed) and it
must reach system RAM as 8-bit to feed the encoder — `hwdownload` of NV15 fails with EINVAL (-22) in
the mainline v4l2 ffmpeg (tried nv12, p010le, raw). So 10-bit streams decode in software.
- **The split to bridge:** decode runs in **mainline ffmpeg** (v4l2request, has the NV15 V4L2 path but
  cannot download/convert it here); the **NV15→NV12 resize/convert (RGA / `*_rkrga` filters) lives in
  ffmpeg-rockchip** (`/opt/ffmpeg-rkmpp`, our encoder build; history: bridged by the unified build 2026-12-12, which
  became the box's ONLY ffmpeg on 2026-12-13, see below). The two are separate binaries joined by a
  RAM pipe, and NV15 cannot make that trip. (Danny's note to verify: "NV15 resizing is in the v4l2
  mainline ffmpeg and not in our encoder ffmpeg" — confirm which build actually has a working NV15
  scale before building on it.)
- **Path to work on:** get NV15→NV12 (with resize) onto the decode side — e.g. a single ffmpeg that
  does v4l2request decode AND rkrga/RGA convert, or add RGA to the decode build, or add an NV15
  download/convert to mainline. Then 10-bit could be HW-decoded and re-encoded, and (if the encoder
  contention is also solved via the chunked path) fully hardware end to end.

### State left on the box
- MPP: **original dual-core restored** (the good one). Single-task copy parked `.singletask-hold`.
- rkvenc driver: carries the harmless `qos_priority` module param (default 0). rebuildable module.
- Service: `default_encoder=x264`, `allow_hw_encoder=False`; page has native `<video controls>` now.

## Known limits / next
- One session for everyone; a new Play anywhere kills the current one.
- Image subtitles (PGS/VobSub) not offered (phase 3 burn-in). ASS styling is flattened to WebVTT.
- Seek restarts the encoder (2-4 s). 10-bit sources cost CPU (SW decode) — fine at 1x pace.
- Encoder single-core (`max_cores=1`) — plenty. Never live-reload `rkvenc`.
- Phase 2: next-episode, watched filter, "continue watching" row, external `.srt` for episodes,
  low-bitrate variant, HEVC variant for Safari, frp bandwidth check.

## Thumbnail caching (2026-09-17)
Posters in the Kodi `art` table come from mixed hosts (image.tmdb.org — full-size `original`,
assets.fanart.tv, thetvdb.com over **http**) and some are **local file paths**. Loaded straight from
the browser that meant large downloads, http mixed-content blocked on the https site, and local
posters that never resolved. Fixed with a caching thumbnail **proxy** on the box (three layers):

1. **Site/app** — the catalogue returns `poster: /api/thumb/<kind>/<id>` instead of the raw URL.
   `GET /api/thumb/(movie|show|episode)/<id>` resolves the real art URL from the box's own DB (so it
   is not an open proxy), downsizes TMDB `original` → `w342`, fetches remote images (or copies local
   ones) into `/home/pi/kodi-stream-thumbs` once, and answers `X-Accel-Redirect: /thumbcache/<file>`
   with `Cache-Control: public, max-age=31536000, immutable`. Also repairs the previously-broken
   local + http posters.
2. **nginx (box)** — internal `location /thumbcache/` serves the cached file from disk (the app's
   immutable Cache-Control is forwarded through the redirect). The CDN is hit at most once per poster.
3. **Browser** — the immutable 1-year Cache-Control means each device re-uses its cache with no
   network after first view.

Deploy: `cp stream-api.py /opt/kodi-stream/ && cp nginx-kodi-stream.conf /etc/nginx/sites-available/kodi-stream`,
`install -d -o pi -g pi /home/pi/kodi-stream-thumbs`, `nginx -t && systemctl reload nginx`,
`systemctl restart kodi-stream`. (index.html unchanged — it already uses `it.poster` with lazy load.)
Optional later: VPS `proxy_cache` on `/api/thumb/` for first-load on a new device (needs the auth
block replicated on that location). To purge: `rm -rf /home/pi/kodi-stream-thumbs/*`.

### Deployed 2026-09-17 + robustness
Live on the box (reached via the frp SSH jump `ssh -J nell_remote_root root@127.0.0.1 -p 6043`).
Verified: posters now `/api/thumb/...`; local + http posters fixed (200, immutable); TMDB downsized
(~56 KB). Two robustness additions after finding **fanart.tv trickles intermittently from the box**
(one fetch 6 KB/s, the next 343 KB/s): (1) the remote fetch has a 15 s total budget so a stall fails
fast (logged `thumb fetch budget exceeded`) instead of hanging nginx to a 504; (2) a background
`warm_thumbs()` thread pre-fills the cache for movies + shows on startup (one retry per poster), so
browse grids are cache hits and flaky fanart posters get another chance. Persistently-flaky fanart
posters fill in on a later request/restart. Cache: `/home/pi/kodi-stream-thumbs` (purge = empty it).
Open item: box↔assets.fanart.tv is intermittently slow (route/OVH); not blocking (retries + cache).

**2026-12-15:** posters of new titles stayed blank because fanart.tv gave 1-10 KB/s. `ensure_thumb()` now first
copies Kodi's own cached artwork (`Textures*.db` -> `userdata/Thumbnails`), and only then downloads; if a full
fanart.tv image fails it takes the small `/preview/` version. A preview stays in the cache until purged.

**Two sizes:** `/api/thumb/<kind>/<id>?size=small` (360 px wide, browse grid) and `?size=large` (500 px, opened
movie / show / episode). `sized_thumb()` makes each once with Pillow (`python3-pil`) and caches it beside the source
as `<sha1>.w360.jpg` / `.w500.jpg`; never upscaled. Without `size` the source image is served. Widths: `thumb_widths`.

## Artwork on the LaCie (2026-12-15)
Kodi's `art` table holds web links for most artwork. `kodi-artwork.py` (service `kodi-artwork`, root, idle priority)
stores every picture except actor photos beside the media and points Kodi at the file through JSON-RPC:
`<video>-poster.jpg`, `<show>/poster.jpg`, `<show>/season01-poster.jpg`, `<episode>-thumb.jpg`, and
`Media/Movie Sets Artwork/<set>/poster.jpg` for movie sets. Never overwrites; waits while Kodi plays or a stream
runs; rescans every 5 minutes, so new titles are picked up.
- fanart.tv is 1-10 KB/s from home but fast from nell_remote. If `127.0.0.1:18443` on the box is open (an SSH
  tunnel to `assets.fanart.tv:443` via nell_remote, used for the first bulk run) it goes through there; otherwise one
  slow, resumable download at a time.
- Undo: `/home/pi/kodi-artwork/original-links.jsonl` has every replaced link; full database backup from before in
  `/home/pi/kodi-db-backup/`. Failed pictures and their retry times: `/home/pi/kodi-artwork/retry.json`.

## Downloads + weak-link playback (2026-10-31)
- **Pause jump fixed**: EVENT playlists (see "How it plays"); hls.js `startPosition 0`, no live-latency
  chasing, `maxBufferLength 120`; Safari native starts the EVENT playlist at 0 on `loadedmetadata`.
  The player bar shows `buffered m:ss · box: +m:ss` (device buffer / how far the box has encoded).
- **Quality picker** in the detail sheet and the player bar (remembered per browser).
- **Downloads** (⬇ tab): `Original` = the source file via `X-Accel-Redirect /media/` + attachment
  (`/api/download/original/<kind>/<id>`, resumable). `Prepare MP4` queues a job (`POST /api/download`):
  one worker, `nice 19`, same decode → x264 pipe as streaming (video copied when it already fits),
  AAC, text subs as `mov_text`, `+faststart` → `/home/pi/kodi-stream-dl/` served by nginx
  `internal /dlcache/`. Jobs: `GET /api/downloads`, `POST /api/download/delete`. Pruned after
  `download_keep_days` (7) / above `download_max_gb` (30); finished jobs survive restarts (`.json` sidecar).

## Sign-in v2: passkeys + phone (QR) sign-in for TVs/tablets (2026-10-31)
VPS service `stream-auth` (`vps/stream-auth.py`, venv `/opt/stream-auth/venv` = python3.11 + `webauthn` +
`segno`, sqlite `/var/lib/stream-auth/auth.db`; deploy with `vps/deploy.sh`).
- **Own account, not shared:** stream no longer uses the transmission/torrent-add htpasswd and the vhost
  dropped its Basic-auth fallback. Account `danny`; stream-only password file `/etc/stream-auth.htpasswd`
  (fallback only). Old stateless cookies stay valid until expiry and map to `danny`
  (`STREAM_AUTH_OWNER`); visiting a page upgrades them to a listed session.
- **Passkeys** (WebAuthn, discoverable, rp id `nellika.io` so later *.nellika.io apps can share them).
  Bootstrap without a password: `/opt/stream-auth/venv/bin/python /opt/stream-auth/stream-auth.py enroll danny`
  → one-time 24 h link `/_enroll?t=…`. New stream password: `… stream-auth.py passwd danny` (prints once).
- **Phone sign-in for a TV / tablet:** `/_login` on a wide screen shows a QR + code (`/_auth/pair/start`,
  5 min, rate limited per IP); the signed-in phone opens `/_pair?c=CODE`, sees the device + IP, names it
  and allows it for today / 1 week / long-term (90 d). The screen polls `/_auth/pair/poll` with its secret
  and gets its own session cookie once (one-time hand-over).
- **Devices:** `/_devices` (👤 in the player, nellika.io only) lists sessions (kind, IP, last used, expiry)
  and passkeys, with revoke/remove; type a TV code there too. Every device is a server-side session
  (only the token hash is stored), so revoke is immediate.
- Safety: JSON API requires `Content-Type: application/json` + same Origin (CSRF); password login rate
  limited (10 failures / 15 min / IP); open-redirect guard on `next`.

## TV remote navigation (2026-10-31, LG hotel TV: webOS/NetCast browser, Chrome 87)
- Native `<select>` lists close within seconds on LG and cannot be scrolled with a remote: every select
  (detail sheet audio/subtitles/quality/encoder, header sort/genre) is a button opening our own picker
  (`#pmenu`: centred dialog, or bottom-right inside the player so it works in fullscreen). The hidden
  `<select>` still holds the value.
- Arrow keys: spatial focus inside the topmost layer (picker > player bar > detail sheet > page). Thumbnails:
  left/right = previous/next title in reading order (wraps rows), up/down = the title above/below; OK opens,
  Back (461 / Esc) closes the picker / detail sheet / episode list. Focus returns to the card after Close / Stop.
- Colour buttons (403-406): red/green/yellow = subtitles/audio/quality (player + detail), library: Movies /
  Shows / Search. Blue (LG's "four squares" key) = back to the titles everywhere: stop the player, close the
  picker / detail sheet, episodes -> shows, Downloads -> Movies, else top of the grid. The remote's Stop key
  (413) stops too; focus lands on the title that played. TVs show a coloured dot on those controls (UA
  sniff, `?tv=1` forces it).

### What the LG hotel TV browser actually does (measured 2026-10-31 with a key log to the access log)
UA `Mozilla/5.0 (Linux; NetCast; U) ... Chrome/87.0.3945.79 ... SmartTV/10.0 Colt/2.0`.
- **Arrows never reach the page**: they only move the Magic Remote pointer. None of LG's page APIs to
  switch the pointer off exist (`NetCastMouseOff`, `NetCastGetMouseOnOff`, `PalmSystem`, `webOSSystem`,
  `hcap` all undefined), so D-pad / thumbnail-jumping is impossible in this browser (only packaged webOS /
  Pro:Centric apps get it). The page is therefore pointer-first on TVs: bigger thumbnails, hover = focus,
  pickers open at the control that opened them.
- **Colour keys** red 403 / yellow 405 / blue 406 (and 416) arrive **only while the page has keyboard
  focus**, i.e. after the first click into it. A fresh load leaves focus in the TV's address bar.
- **The TV's Back key** only navigates history (handled: every layer is a history entry, popstate closes
  the top one; colour keys keep working afterwards). On the main screen a guard entry asks "Press Back
  again to leave" so one Back no longer drops you into the TV browser.
- **Scroll wheel = browsing**: the Magic Remote wheel does reach the page. One notch = next / previous
  thumbnail (or picker row) with the page following; OK then opens / picks the wheel selection wherever
  the hand is (click redirect). Moving the cursor > 80 px returns to plain pointer mode.
- TV pages reload themselves when a new `BUILD` is deployed (they otherwise run a cached copy for hours).

### Final TV behaviour (confirmed on the LG hotel TV, 2026-10-31)
- The remote's arrows drive the browser's cursor (no events reach the page). Everything else arrives
  once the page has focus: a full-screen "Press OK to start" layer takes the first OK.
- **Key mode**: any remote key (colours, ⏪/⏩, ▶, Back) switches to key mode; OK (which is really a
  click at the cursor) then presses the highlighted control instead of what is under the cursor; a
  cursor move > 80 px returns to cursor mode. Only trusted clicks are redirected (the page's own
  `el.click()` calls must reach their target, or red/yellow in the player would press ⏸).
- The TV fires each OK as **two clicks**: a repeat trusted click within 450 ms is dropped.
- ⏪/⏩ (or the wheel) select titles / list rows / detail buttons; ▶ or OK opens. Opening a title with a
  resume point shows "Resume m:ss / Play from start" straight away.
- Colours: red Movies / subtitles, green Shows / audio, yellow search / quality, blue close / stop;
  Back closes the top layer (twice on the main screen to leave).

## Several devices at once (2026-11-01)
Started on the tablet while the phone was playing -> the phone got "stream error": the service ran ONE
session and every /api/play stopped it. Now `SessionManager` keeps one stream per device (browser id
`client`, kept in localStorage `ks.client`), up to `max_sessions` (2) at a time. A device that seeks or
switches tracks replaces only its own stream; a new device beyond the limit stops the stream polled
least recently, and that player shows "Stopped: another device started a stream". `/api/session?id=`
polls (and keeps alive) one stream; streams not polled for `session_idle_s` (30 min) are reaped;
`/api/stop {session, client}` stops only your own. Pages without a client id behave as before (single
stream). `/api/health` lists all sessions. Two parallel 720p encodes: load ~3.7 on 8 cores, ~380 MB.

## Subtitles with exact timing (2026-11-01)
In-stream WebVTT came out 1-2 s early: after the input -ss, ffmpeg counted subtitle cues from the first
subtitle packet (+4.0 s in the measured case) while video/audio started at their own PTS (5.4 s), and
without X-TIMESTAMP-MAP hls.js aligned on the video -> 5.4 - 4.0 = 1.4 s early (varies with keyframes).
Now HLS carries video + audio only. `start_subs()` reads the chosen text subtitle with
`ffmpeg -ss <offset-30> -copyts ... -c:s webvtt` (exact source times, ~1 s for a whole episode), keeps
cues relative to the session offset (= the player clock) and serves them at `/api/subs?id=&from=`; the
page adds them to one `<video>` text track (works with hls.js and Safari native HLS).

## Sign-in moved to its own repo (2026-11-02)
The universal sign-in (nellika-auth: service, nginx snippets, auth.nellika.io vhost, deploy, tests, docs)
now lives in [nellika-auth](https://github.com/Nellika-Scratch-Pad/nellika-auth) (`~/git/nellika-auth`), split off at
kodi-stream `fe7d3b0`. This repo keeps only the stream.nellika.io vhost (`vps/stream.nellika.io.conf`,
deployed with `vps/deploy.sh`, which refuses until nellika-auth is installed) and the per-person progress
in `stream-api.py`. The sections above about stream-auth / sign-in v2 are history.

## HW encode is back: the unified one-process chain (2026-12-12)
The September smear was the **two-process** chain starving the VEPU580: mainline decode, then
`hwdownload`, then a raw pipe, then the ffmpeg-rockchip encoder. The 10-bit NV15 bridge built on the
box gives ONE ffmpeg (`/opt/ffmpeg-unified`, ffmpeg-rockchip 8.1 + LibreELEC v4l2-request patches)
that does v4l2request decode → RGA3 `scale_rkrga` → `h264_rkmpp`, with frames staying in DMA buffers.

Tested with the same `streak.py` metric as September, plus per-frame PSNR against a software reference:

| test | September chain | unified chain |
|---|---|---|
| encode alone | 0 | 0 |
| + 1–2 background 4K 10-bit HW decodes, high-motion clips | 10–281 | 0 |
| + Kodi playing 4K on the TV (scanout on) | 152 | 0 |
| + Kodi 4K + 2 extra decoders | 281 | 0 |
| two kodi-stream sessions encoding at once | – | 0 |

- PSNR against software is about 45 dB mean, with no low frames.
- Speeds: H.264 1080p about 6x, 4K 10-bit HEVC → 720p about 5.6x, two sessions about 4x each.
- Through the API, a 10-bit HEVC film produced 416 s of video in 25 s.

Code (`stream-api.py`):
- `default_encoder` `auto`. `effective_encoder()` picks `unified` when `unified_ok(probe)`, i.e. the
  codec is in `unified_codecs`, the pix_fmt is in `unified_pix_fmts`, the binary exists and `/dev/rga`
  exists. Otherwise it picks `x264`.
- `unified_cmd()` builds the single-input video command. `force_original_aspect_ratio=0` makes the
  output match `video_geometry()`.
- Audio is muxed downstream as before (the encoder stays single-input).
- `allow_hw_encoder` is True; the page offers "Auto (HW when possible)" and "SW (x264)".
- The chunked path (`_launch_chunked`) is kept in the code but nothing routes to it any more.

Prepared **downloads** switched too, the same day: `DownloadManager._run` uses `effective_encoder(default_encoder)`,
and `job["enc"]` records the choice.
- **Concurrency check:** 3 HW encodes at once (2 live sessions + 1 download at `nice 19`) gave
  0 streaks, about 3.5x real time each. `nice` doesn't slow the HW work.
- **End to end:** The Bear S05E01 (10-bit HEVC, 21.75 min) was prepared at 720p in 112 s (about
  11.7x), with a live session running alongside. Duration matched the source exactly.
- **False positives on dark fades:** `streak.py` flagged 129 of the download's frames. They were
  near-black fades (mean top-row luma 4–7), where the gradient ratio is noise; pixels matched a
  software encode within 0.2 levels.

**CPU per second of video** (The Bear, 5.1 EAC3):

| stage | CPU |
|---|---|
| unified video chain | 4% of a core |
| audio 5.1 EAC3 → AAC stereo (software) | 4.7% |
| mux | 0.2% |
| old SW-decode + x264 path | 322% |

Because sessions and downloads run unpaced (8–12x), each shows as about one core for a short burst.
`pace_readrate: 2` would spread a live session to about 20% of a core.


## Load, pacing, decoder steering, 4 sessions (2026-12-13)
The kernel side now has busy counters for every block (status page `/status/`, collector `hw-status` in the
kodi-mediacenter repo). They showed unpaced sessions running at ~18x real time: rkvdec and the VEPU580 at
~100 %, the RGA3 interrupt threads ~20 % CPU each and the audio muxer ~110 % CPU per 5.1 stream.

- **Pacing 3x** (`pace_readrate 3`, `pace_initial_burst 20` → `-readrate 3 -readrate_initial_burst 20`).
  48–60 s buffered after 15 s. Unlike September's two-process chain, pacing does NOT tear frames on the
  unified chain: paced and unpaced 30 s encodes are identical (PSNR vs a SW reference, streak count 0) on
  Nuts (VPU121 and rkvdec) and You Can See Everything (10-bit HEVC).
- **Audio copy** (`audio_args()`): stereo/mono AAC is copied (muxer 2 % CPU); everything else is decoded,
  downmixed and AAC-encoded (5.1: ~6 % of a core at 1x, ~30 % at 3x). Sessions and downloads.
- **H.264 steering** (`decoder_device()`, `steer_h264`, `steer_rkvdec_max_busy` 70): v4l2request
  auto-detect always took the single-core VPU121 for H.264. When VPU121 already has a session (from
  `/run/hw-status/status.json` plus picks of the last 15 s), the unified chain gets
  `-hwaccel_device <rkvdec media node>`. Needs the libavutil patch in `/opt/ffmpeg-unified`
  (kodi-mediacenter `docs/patches/ffmpeg-unified-v4l2request-hwaccel-device.patch`). rkvdec H.264 runs
  7.1x vs 1.4x on a shared VPU121; output identical on clean sections. Logged as `h264 decode -> …`.
- **`max_sessions` 4** (was 2). Measured with Kodi + 4 streams (3 H.264, 1 10-bit HEVC): rkvdec 54 %,
  VPU121 81 % (one stream), encoder cores ~25 % each, RGA3 32/19 %, CPU 25 %, 47 °C.
- **Stream id per browser tab** (`sessionStorage`, BUILD `pertab-1`): "one stream per device" used a
  per-browser id, so a second tab replaced the first ("replaced on the same device"). A reload keeps the
  tab's id; "Duplicate tab" copies it.
- Restarting kodi-stream ends live sessions without telling the player (it freezes). A fifth session ends
  the oldest ("another device started a stream").
- **Closing a tab stops its stream** (BUILD `stopclose-1`): `pagehide` sends `/api/stop` by beacon. Before,
  closed tabs left sessions encoding (at 3x) until `session_idle_s` (30 min). A page restored from the
  back/forward cache reloads.
  Firefox sent nothing with sendBeacon (switched off by privacy settings/extensions), so the exit POSTs use
  `fetch(..., {keepalive: true})` first (`postOnExit`, BUILD `stopclose-2`), and `session_idle_s` went
  1800 → 300 → **120** (reaper every 15 s) as the safety net: an open page polls `/api/session` every 5 s
  even when paused, background tabs at least once a minute. Firefox drops the exit POST when the whole
  window/app is closed (tab close and reload do send it). Trade-off: a phone locked > 2 min loses its
  stream and shows "Stopped"; Play resumes at the saved position.

## Kodi first (2026-12-13)
A 4K 10-bit decode holds ~430 MB of frame buffers (~20 MB × ~22: DPB + `extra_hw_frames 12`). With Kodi playing
4K and two 4K streams running, Kodi's decoder got no memory (`rkvdec … dma alloc of size 19701760 failed`, Kodi
rebuilding its decoder every 0.23 s, no picture). Rule: while hw-status shows Kodi playing a film wider than
2560 px, at most `max_4k_streams_with_kodi_4k` (1) 4K stream runs. New 4K streams beyond that are refused with a
message; a 3 s watcher stops the newest extra ones ("the TV started a 4K film…"). 1080p streams are not
affected.

**Later the same day: the limit is 2.** Two other things had taken the memory (the GitHub mirror backup ran at
boot and held 1.3 GB in `git`; the Outline mirror app held ~420 MB; both fixed on the box). Then the unified chain
went to 4 spare frames (`extra_hw_frames_unified: 4`): 4, 6 and 12 gave bit-identical output (750/750 frames,
0 differing, median PSNR 41.7 dB vs a software reference, with Kodi 4K + a stream running); a 4K stream now holds
~250-360 MB instead of ~360-500 MB. The two-process chain keeps `extra_hw_frames 12`. Proven load: Kodi 4K + two 4K
streams + two 1080p H.264 streams for 15 min, both decoders at ~100 %, CPU ~30 %, 0 kernel/Kodi errors.
The decoder frames come out of the 1 GB CMA; with rkvdec at 100 % a third 4K stream would not keep up anyway.
Note: the `rkvdec … dma alloc … failed` lines are preceded by `iova: … already mapped … cannot remap`, i.e. an
IOMMU address clash in the driver under pressure, not only "out of memory" (open, see the notebook TODO).

**Idle reaper vs. a playing tab (2026-12-13).** In The Grey was stopped as "idle (no player polled it)" while it
played: the page polled `/api/session` only from its 1 s ticker, which stops when the player layer is not shown and
is throttled in background tabs, while hls.js kept loading segments. Now every loaded fragment also polls
(`pollSession()` on `Hls.Events.FRAG_LOADED`, at most every 5 s). Old open tabs need one reload.

## One ffmpeg (2026-12-13)
Every ffmpeg/ffprobe the app starts is `/opt/ffmpeg-unified` (ffmpeg-rockchip 8.1 + LibreELEC v4l2-request/postproc
+ libx264; Kodi links the same libraries). The CONFIG keys `ffmpeg_decode`, `ffprobe`, `ffmpeg_encode`, `ffmpeg_x264`,
`ffmpeg_unified` still exist so one can be overridden in `config.json`, but all point there. Tested after the switch:
HW transcode 4K HEVC→720p and 1080p H.264→720p, x264 (XviD), remux. Build recipe: kodi-mediacenter
`docs/REPRODUCE-6.19-stack.md` section 3.

## Repair button for damaged downloads (2026-12-16)

`/health/` shows "Damaged downloads" with a **Repair** button per torrent (page: `kodi-mediacenter`,
`services/library-health/www/`; logic: `RepairManager` in `stream-api.py`).

- `GET /api/repairs` lists them, `POST /api/repair {"hash": ...}` starts one. Owner only (LAN, or sign-in
  `owner_user`). Refused while Kodi plays or someone streams a file of that same torrent. While Kodi plays something
  else it may stutter (a verify reads the drive at full speed): 409 with `"confirm": true`, send `"confirm": true` to go on.
- Repair = `torrent-verify`, then `torrent-start`: Transmission downloads only the bad blocks. Transmission has no
  per-block check. State is kept in `/home/pi/kodi-stream-repairs.json`, so a restart continues where it was.
- While a repair runs Transmission names the video `<name>.part`: Kodi can't open it, and a library clean in that
  time would drop the title. With no seeders it stays that way, so the page then asks for a second tap.
- What qualifies: the error "Piece #N is corrupt", or a file the health check flagged while its torrent is still in
  Transmission (`action: verify` below, **Verify & repair** in the page's problem list): Transmission notices damage only
  when it reads or verifies the bad part. Verified and nothing bad = the release itself is bad; that is remembered for
  90 days (`torrent.verified_intact`) and the action becomes `redownload` or `check`.
- Refused when some files of the torrent were deleted: a repair would download them again. "No data found" means the files were deleted; verify + start would
  download the whole torrent again, so the API refuses it.

## List of broken media for an AI or script (2026-12-26)

`GET /api/broken` returns every file the library patrol flagged (`health.db` of kodi-mediacenter `library-health`, read
only), with title, year, season/episode, imdb/tmdb/tvdb ids, path, quality, the matching torrent, and an `action`:

| action | meaning |
|---|---|
| `redownload` | broken, and not in Transmission any more, or verified there as intact (then: a different release) |
| `verify` | Transmission still has it (`torrent.hash`): verify first, only bad blocks are fetched; nothing bad = bad release |
| `unknown` | broken, but Transmission is off, so no telling whether a repair is enough: ask again when it runs |
| `check` | a few errors: a person should look first |
| `ignore` | false alarm (padding, harmless decoder messages) |
| `wait` | file replaced since the last check |

- `?download=csv` / `?download=json` = the same list as a file (links on the health page).
- Filters: `?action=redownload,verify`, `?verdict=DAMAGED`. The answer explains the actions itself (`actions`).
- On the LAN: `http://kodi.local/api/broken`. Through stream.nellika.io only for `owner_user`, after sign-in.
- Deleted files are not listed, also when Kodi still has the title.
- The list only reads: it starts no download and deletes nothing. While Transmission is off (`transmission: false`) every
  `redownload` and `verify` becomes `unknown`: a `verify` must not look like a `redownload`. 503 = the media drive is gone.

## Share links: one title for someone without an account (2026-12-26)
Owner only: open a movie or episode → **Share** → 1 day / 1 week → `https://stream.nellika.io/s/<code>`. The list with
**Stop sharing** is under Downloads. Logic: `ShareManager` and `Handler.guest()` in `stream-api.py`; page: `static/share.html`.

- **Code:** 192 random bits. `/home/pi/kodi-stream-shares.json` (0600) keeps only the SHA-256, so a link is shown once,
  when it is made. The service log hides codes; the nginx access logs (VPS, box) do contain them.
- **Way in:** `location ~ ^/s/…` in `vps/stream.nellika.io.conf` is the only part without a sign-in: a closed list of
  paths, rewritten to `/api/share/<code>/…`. It overwrites `X-Auth-*` (a request *without* `X-Auth-User` is the owner's)
  and sets `X-Share-Guest`; the box answers a request with that mark from `/api/share/` only. The box nginx is unchanged:
  segments, poster and hls.js go out through `X-Accel-Redirect` after the check.
- **Guests** get no library ids or file paths, write no progress (their browser remembers the position itself) and never
  get the original file: a title that would play `direct` is remuxed to HLS, so that expiry can end it. No download
  button; as with any video on the web, someone who knows how can still record the stream.
- **Streams:** one per link (opening it elsewhere ends the first). All places taken: the guest is refused. A signed-in
  person who needs a place takes a guest's first; the same goes for the 4K limit while the TV plays 4K.
- **End:** every request checks the deadline, and a running stream ends within 5 s of it. Stop sharing works at once.
- A link belongs to the file that was shared: when Kodi's id points to another file (title replaced by another copy, id
  reused), it says "not available".
- API (owner, JSON): `GET /api/shares`, `POST /api/shares {"type","id","days"}`, `POST /api/shares/revoke {"id"}`.
- Deploy: `scripts/deploy.sh` (box), then `vps/deploy.sh`.
