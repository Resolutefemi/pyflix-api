# pyflix-api

Shared Rust (`axum`) backend for PyFlix (app + web), powered directly by `moviebox-tui`.

## Endpoints

- `GET /health` — status & available providers
- `GET /api/moviebox/search?provider=moviebox|4khdhub|dramachi|addons&q=<query>&page=1`
- `GET /api/moviebox/details?provider=<p>&id=<id>`
- `GET /api/moviebox/streams?provider=<p>&id=<id>&season=1&episode=1`
- `GET /api/movies` (`?q=`, `?genre=`, `?id=`, `?curated=nollywood`)
- `GET /api/anime` (`?q=`, `?genre=`, `?limit=`) — AniList GraphQL + Kitsu fallback
- `GET /api/releases` (`?id=tt...`, `?q=`, `?kind=movie|series`) — Torrentio + ApiBay fallback
- `GET /api/extensions` — Senpwai extensions catalog + server vs device WebView routing

## Deploy (Pxxl / Render)

- Uses `Dockerfile` and binds to `$PORT` (default `8080`).
- Zero database required (in-memory TTL cache).
