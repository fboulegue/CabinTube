# CabinTube

[![Build](https://github.com/fboulegue/CabinTube/actions/workflows/build.yml/badge.svg)](https://github.com/fboulegue/CabinTube/actions/workflows/build.yml)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED.svg)](docker-compose.yml)
[![TypeScript](https://img.shields.io/badge/TypeScript-Fastify%20%2B%20React-3178C6.svg)](https://www.typescriptlang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Self-hosted YouTube playlist library, local media cache, and custom **MP4Box / WebCodecs** web player designed for **Tesla in-car browsers**.

---

## Features

- **Playlist Sync & Auto-Caching** — Periodically syncs a configured YouTube playlist via `yt-dlp` and automatically caches the newest entries locally.
- **On-Demand & Shortcut Queue** — Add individual YouTube URLs on the fly alongside synced playlist videos.
- **Local MP4/Audio Streaming** — Serves cached media and HTTP Range streams directly from your host, avoiding flaky cellular playback on the road.
- **Custom Web Player** — React + Vite frontend (`cabintube-web`) paired with a Fastify API (`cabintube-api`) behind an Nginx reverse proxy.
- **Docker-Ready** — Single `docker compose up -d --build` setup with persistent `/data` storage.

## Architecture

```text
Browser (Tesla / Desktop)
   │
   ▼  HTTP :6060
cabintube-web (Nginx + React/Vite)
   │  /api/* proxy
   ▼  HTTP :8787
cabintube-api (Node 24 + Fastify + yt-dlp + ffmpeg)
   │
   ▼
./data/ (library.json, queue.json, videos/)
```

## Quick Start

1. Copy the environment template and configure your YouTube playlist ID:
   ```bash
   cp .env.example .env
   ```
2. Edit `.env` and set `PLAYLIST_ID` (optional — if omitted, playlist auto-sync stays idle and you can still add videos manually).
3. Build and start the containers:
   ```bash
   docker compose up -d --build
   ```
4. Open `http://<your-host>:6060` in your browser.

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `PLAYLIST_ID` | *(empty)* | YouTube playlist ID to monitor and sync |
| `AUTO_CACHE_COUNT` | `5` | Number of latest playlist entries to cache automatically |
| `PLAYLIST_SYNC_MS` | `60000` | Sync interval in milliseconds (`>= 15000`) |
| `TZ` | `Europe/Berlin` | Container timezone |
| `WEB_PORT` | `6060` | Exposed host port for the web UI |
| `API_PORT` | `8787` | Exposed host port for the Fastify API |

## Project Structure

- `api/` — Fastify TypeScript backend, `yt-dlp` metadata/download pipeline, and persistent JSON store
- `web/` — React + Vite + `mp4box` frontend served via Nginx
- `docker-compose.yml` — Multi-container orchestration for `cabintube-api` and `cabintube-web`

## License

MIT — see [LICENSE](LICENSE).
