# kodi-stream

On-demand HLS streaming of a [Kodi](https://kodi.tv) library to phones and laptops, running on the
Kodi box itself (NanoPC-T6 / RK3588). Browse the library (movies + TV), press play, and watch a 720p
H.264 + AAC HLS stream with subtitle and audio-track selection, resume shared with Kodi, behind an
iOS-Keychain-friendly cookie login. Companion to [torrent-adder](https://github.com/dgoo2308/torrent-adder).

## What it does
- **Catalogue** from Kodi's `MyVideos*.db` (read-only): movies, shows, seasons, episodes, posters, search,
  sort (recently added / title / release / top rated / recently watched), genre and unwatched filters,
  infinite scroll over the whole library.
- **Playback** decided per item: direct play, remux, or transcode on the fly at 720p / 540p / 360p,
  as an HLS EVENT playlist encoded ahead of playback (pause keeps its place, slow links buffer ahead;
  wiped on stop).
- **Downloads**: the original file, or a phone-friendly MP4 prepared on the box at the chosen quality
  (⬇ tab, pruned after a week).
- **Player** (single page, `static/index.html` + vendored hls.js): full-movie seek, ±skip, audio &
  subtitle pickers, fullscreen, auto-hiding controls; seeking/track-change restart the transcode at the point.
- **Resume + watched** shared with Kodi for the owner (JSON-RPC when Kodi runs, the library DB
  `bookmark`/`files` rows when it does not); every other signed-in person has their own progress.
- **Access**: reverse-proxied via frp to the nell_remote VPS behind the Nellika sign-in
  ([nellika-auth](https://github.com/Nellika-Scratch-Pad/nellika-auth), auth.nellika.io: passkeys, TV sign-in with
  your phone, invite-only accounts, revocable devices). At home: `http://kodi.local` (avahi mDNS), no
  login, private IPv4 ranges only (`nginx-kodi-stream-lan.conf`, a separate server block so the frp
  target is untouched; it drops any client `X-Auth-*` header, so home devices count as the owner).

## Encoder note (important)
Since 2026-12-12 the default encoder is **`auto`**. H.264 and HEVC sources, 8-bit or 10-bit 4:2:0, go through
**one** `/opt/ffmpeg-unified` process: V4L2 HW decode → RGA3 `scale_rkrga` → `h264_rkmpp`.
The frames never leave DMA buffers. Every other source (XviD, VC-1, 4:2:2, …) falls back to software x264.

The old two-process HW chain smeared under DDR contention. The unified chain scored **0 streaky
frames** under every load tested:
- Kodi playing 4K plus two extra 4K decoders
- two sessions at once

It needs the vendor RGA3 driver (`rga3.ko`, `/dev/rga`), which loads at boot. Box-side build and
test record: kodi-mediacenter `docs/nv15-bridge-unified-ffmpeg-2026-12-12.md`.
Full investigation and decisions: [`docs/kodi-stream.md`](docs/kodi-stream.md).

## Layout
- `stream-api.py` — the service (stdlib `ThreadingHTTPServer`): catalogue, session manager, resume sync.
- `static/` — the player page + vendored `hls.min.js`.
- `nginx-kodi-stream.conf` — box nginx site for the frp tunnel (127.0.0.1:8088: static + `/hls/` + `/api/` proxy + internal `/media/`, `/thumbcache/`, `/dlcache/`).
- `nginx-kodi-stream-lan.conf` — box nginx site for the LAN (`:80`, `kodi.local`); same locations, keep the two in step.
- `kodi-stream.service` — systemd unit (user `pi`, memory/CPU caps).
- `vps/` — VPS side: the `stream.nellika.io` nginx vhost (`include`s the nellika-auth snippets) and
  `vps/deploy.sh`. The sign-in service itself lives in [nellika-auth](https://github.com/Nellika-Scratch-Pad/nellika-auth)
  (`~/git/nellika-auth`).

## Deploy (summary)
Box: copy `stream-api.py` + `static/` to `/opt/kodi-stream/`, install the nginx site and systemd unit,
`systemctl enable --now kodi-stream`. LAN: `nginx-kodi-stream-lan.conf` → `/etc/nginx/sites-available/kodi-stream-lan`,
symlink into `sites-enabled`, `nginx -t && systemctl reload nginx` (all of this: `scripts/deploy.sh`).
VPS: deploy nellika-auth first (`~/git/nellika-auth/deploy.sh`), then the vhost with `vps/deploy.sh`.
See `docs/kodi-stream.md` for the full runbook.

## Related
- [nanopc-t6-kodi](https://github.com/dgoo2308/nanopc-t6-kodi) — the NanoPC-T6 (RK3588) box this streams
  from: mainline 6.19, V4L2 HW decode, VEPU580 + RGA3 transcoding, rebuild guide, patches, configs and the
  hardware status page. (Replaces the archived kodi-h265-nanopi-t6.)
- [nellika-auth](https://github.com/Nellika-Scratch-Pad/nellika-auth) — the Nellika sign-in (auth.nellika.io) this uses.
- [torrent-adder](https://github.com/dgoo2308/torrent-adder) — companion web app on the same box/tunnel.
- [kodi-mcp-server](https://github.com/dgoo2308/kodi-mcp-server) — MCP server for Kodi integration.
