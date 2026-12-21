# immich-share-proxy

Reverse proxy for [Immich](https://immich.app) that turns the native **Share**
button into an rclone push: when a share is created, the photo is copied to an
rclone remote and the resulting public URL is injected into the share's
description (plus a response header and an optional webhook).

```
browser ──> proxy :9000 ──> immich :2283
                │
                ├── POST /api/shared-links  (create share, get its key)
                ├── rclone copyto  <asset>  <remote>:<folder>/share/<shareKey>/<file>
                └── PATCH /api/shared-links/:id  (inject URL into description)
```

## Requirements

- Python 3.11+, `rclone` on `PATH` (configured remote), Immich reachable
  locally.

## Configuration

| Env var | Default | Meaning |
|---|---|---|
| `RCLONE_REMOTE` | *required* | rclone remote name, e.g. `gdrive` |
| `IMMICH_UPSTREAM` | `http://127.0.0.1:2283` | Immich's address as the proxy sees it |
| `PROXY_HOST` / `PROXY_PORT` | `0.0.0.0` / `9000` | proxy listen address (clients use this) |
| `RCLONE_FOLDER` | `immich-shares` | bucket/folder inside the remote |
| `RCLONE_BIN` | `rclone` | rclone executable |
| `RCLONE_EXPIRE` | – | passed as `rclone link --expire` |
| `RCLONE_TIMEOUT_S` | `120` | per-rclone-call timeout |
| `S3_PUBLIC_BASE` | – | public S3 base URL; enables native share links (see below) |
| `URL_TEMPLATE` | – | fallback URL, placeholders `{remote}` `{path}` `{folder}` |
| `SHARE_WEBHOOK_URL` | – | POST share result there after success |
| `MAX_ASSETS` | `20` | cap per share request |
| `INJECT_DESCRIPTION` | `true` | append URL to share description |
| `TLS_CERT` / `TLS_KEY` | – | serve HTTPS on the proxy port (both required) |




### manual changes after AI edits 
- shifted proxy to port 2283 for compat with mobile apps and all
- shifted immich to port 2284 changeable via env


# if you need to deploy it do it yourself idm 
- bring your own b2 config put remote name in RCLONE_REMOTE
- folder name is same as your bucket name in most cases(do check by uploading a couple files)
- your url should be like https://NAME.s3.ZONE.backblazeb2.com/share/HASH/NAME.jpg 
- S3_PUBLIC_BASE is just https://NAME.s3.ZONE.backblazeb2.com ( create a url via rclone and paste it)


# FUTURE TODOs
- autodelete ( b2 free has 10GB limit will do once i hit atleast 50%) ( images are hardly 2MB each so i assume 2500 images hence it should last me a good couple of years before i need anything )
- a cache server (i wont be sharing it to public just some freinds and family but for sharing with public you might want a cache server)
