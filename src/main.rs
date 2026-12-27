use axum::{
    body::Body,
    extract::{Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use moviebox_tui::{providers::models::ProviderKind, service::MovieBoxService};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;

#[derive(Clone)]
struct CacheEntry {
    value: Value,
    expires_at: Instant,
}

#[derive(Clone)]
struct AppState {
    http: Client,
    mb: Arc<MovieBoxService>,
    mb_ready: Arc<tokio::sync::OnceCell<()>>,
    cache: Arc<RwLock<HashMap<String, CacheEntry>>>,
}

impl AppState {
    fn new() -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("PyFlix-API/1.0")
            .build()
            .expect("reqwest client");
        Self {
            http,
            mb: Arc::new(MovieBoxService::new()),
            mb_ready: Arc::new(tokio::sync::OnceCell::new()),
            cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    async fn ensure_moviebox(&self, kind: ProviderKind) {
        if matches!(kind, ProviderKind::MovieBox) {
            let mb = self.mb.clone();
            let _ = self
                .mb_ready
                .get_or_init(|| async move {
                    let _ = mb.init_moviebox().await;
                })
                .await;
        }
    }

    async fn get_cached(&self, key: &str) -> Option<Value> {
        let guard = self.cache.read().await;
        guard.get(key).and_then(|e| {
            if e.expires_at > Instant::now() {
                Some(e.value.clone())
            } else {
                None
            }
        })
    }

    async fn set_cached(&self, key: String, value: Value, ttl_secs: u64) {
        let mut guard = self.cache.write().await;
        if guard.len() > 500 {
            let now = Instant::now();
            guard.retain(|_, v| v.expires_at > now);
        }
        guard.insert(
            key,
            CacheEntry {
                value,
                expires_at: Instant::now() + Duration::from_secs(ttl_secs),
            },
        );
    }
}

fn parse_provider(name: &str) -> ProviderKind {
    match name.to_ascii_lowercase().as_str() {
        "4khdhub" => ProviderKind::FourKHdHub,
        "dramachi" => ProviderKind::Dramachi,
        "addons" => ProviderKind::Addons,
        _ => ProviderKind::MovieBox,
    }
}

async fn health() -> impl IntoResponse {
    Json(json!({
        "ok": true,
        "service": "pyflix-api",
        "version": env!("CARGO_PKG_VERSION"),
        "providers": ["moviebox", "4khdhub", "dramachi", "addons", "cinemeta", "anilist", "kitsu", "torrentio", "apibay", "nyaa"]
    }))
}

#[derive(Deserialize)]
struct MovieBoxSearchParams {
    provider: Option<String>,
    q: String,
    page: Option<usize>,
}

async fn moviebox_search(
    State(state): State<AppState>,
    Query(p): Query<MovieBoxSearchParams>,
) -> impl IntoResponse {
    let provider = p.provider.unwrap_or_else(|| "moviebox".to_string());
    let page = p.page.unwrap_or(1).max(1);
    let q = p.q.trim().to_string();
    if q.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Missing query parameter 'q'" })),
        );
    }

    let cache_key = format!("mb:search:{provider}:{page}:{}", q.to_lowercase());
    if let Some(hit) = state.get_cached(&cache_key).await {
        return (StatusCode::OK, Json(hit));
    }

    let kind = parse_provider(&provider);
    state.ensure_moviebox(kind).await;

    match state.mb.search_typed(kind, &q, page).await {
        Ok(items) => {
            let body = json!({ "ok": true, "provider": provider, "items": items });
            state.set_cached(cache_key, body.clone(), 600).await;
            (StatusCode::OK, Json(body))
        }
        Err(err) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "ok": false, "provider": provider, "error": err.to_string() })),
        ),
    }
}

#[derive(Deserialize)]
struct MovieBoxDetailsParams {
    provider: Option<String>,
    id: String,
}

async fn moviebox_details(
    State(state): State<AppState>,
    Query(p): Query<MovieBoxDetailsParams>,
) -> impl IntoResponse {
    let provider = p.provider.unwrap_or_else(|| "moviebox".to_string());
    let id = p.id.trim().to_string();
    if id.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Missing query parameter 'id'" })),
        );
    }

    let cache_key = format!("mb:details:{provider}:{id}");
    if let Some(hit) = state.get_cached(&cache_key).await {
        return (StatusCode::OK, Json(hit));
    }

    let kind = parse_provider(&provider);
    state.ensure_moviebox(kind).await;

    match state.mb.details_typed(kind, &id).await {
        Ok(item) => {
            let body = json!({ "ok": true, "provider": provider, "item": item });
            state.set_cached(cache_key, body.clone(), 900).await;
            (StatusCode::OK, Json(body))
        }
        Err(err) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "ok": false, "provider": provider, "error": err.to_string() })),
        ),
    }
}

#[derive(Deserialize)]
struct MovieBoxStreamsParams {
    provider: Option<String>,
    id: String,
    season: Option<usize>,
    episode: Option<usize>,
}

async fn moviebox_streams(
    State(state): State<AppState>,
    Query(p): Query<MovieBoxStreamsParams>,
) -> impl IntoResponse {
    let provider = p.provider.unwrap_or_else(|| "moviebox".to_string());
    let id = p.id.trim().to_string();
    let season = p.season.unwrap_or(0);
    let episode = p.episode.unwrap_or(0);
    if id.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "Missing query parameter 'id'" })),
        );
    }

    let cache_key = format!("mb:streams:{provider}:{id}:{season}:{episode}");
    if let Some(hit) = state.get_cached(&cache_key).await {
        return (StatusCode::OK, Json(hit));
    }

    let kind = parse_provider(&provider);
    state.ensure_moviebox(kind).await;

    let mut last_err: Option<String> = None;
    let attempts = if season == 0 && episode == 0 {
        vec![(0usize, 0usize), (1, 1)]
    } else {
        vec![(season, episode)]
    };

    for (s, e) in attempts {
        match state.mb.episode_streams(kind, &id, s, e).await {
            Ok(releases) if !releases.is_empty() => {
                let body = json!({
                    "ok": true,
                    "provider": provider,
                    "season": s,
                    "episode": e,
                    "releases": releases
                });
                state.set_cached(cache_key, body.clone(), 300).await;
                return (StatusCode::OK, Json(body));
            }
            Ok(_) => {
                last_err = None;
            }
            Err(err) => {
                last_err = Some(err.to_string());
            }
        }
    }

    if let Some(err) = last_err {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "ok": false, "provider": provider, "error": err })),
        )
    } else {
        (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "provider": provider,
                "season": season,
                "episode": episode,
                "releases": []
            })),
        )
    }
}

#[derive(Deserialize)]
struct StreamProxyParams {
    url: String,
    name: Option<String>,
}

fn is_allowed_media_host(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    h == "hakunaymatata.com"
        || h.ends_with(".hakunaymatata.com")
        || h == "pdkvzojivp.xyz"
        || h.ends_with(".pdkvzojivp.xyz")
}

async fn moviebox_stream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(p): Query<StreamProxyParams>,
) -> Response {
    let Ok(parsed) = reqwest::Url::parse(p.url.trim()) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Invalid url" }))).into_response();
    };
    let host = parsed.host_str().unwrap_or("");
    if parsed.scheme() != "https" || !is_allowed_media_host(host) {
        return (StatusCode::FORBIDDEN, Json(json!({ "error": "Host not allowed" }))).into_response();
    }

    let raw_name = p.name.unwrap_or_else(|| "pyflix-video.mp4".to_string());
    let safe_name: String = raw_name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ' '))
        .collect();
    let filename = if safe_name.ends_with(".mp4") || safe_name.ends_with(".mkv") {
        safe_name
    } else if safe_name.trim().is_empty() {
        "pyflix-video.mp4".to_string()
    } else {
        format!("{}.mp4", safe_name.trim())
    };

    let mut req = state
        .http
        .get(parsed)
        .header(header::USER_AGENT, "PyFlix/2.0");
    if let Some(range) = headers.get(header::RANGE) {
        req = req.header(header::RANGE, range);
    }

    let upstream = match req.send().await {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    let status = StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if !upstream.status().is_success() && status != StatusCode::PARTIAL_CONTENT {
        return (
            status,
            Json(json!({ "error": format!("Upstream HTTP {}", upstream.status()) })),
        )
            .into_response();
    }

    let mut builder = Response::builder()
        .status(status)
        .header(
            header::CONTENT_TYPE,
            upstream
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("video/mp4"),
        )
        .header(
            header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        )
        .header(header::ACCEPT_RANGES, "bytes");

    if let Some(len) = upstream.headers().get(header::CONTENT_LENGTH) {
        builder = builder.header(header::CONTENT_LENGTH, len);
    }
    if let Some(cr) = upstream.headers().get(header::CONTENT_RANGE) {
        builder = builder.header(header::CONTENT_RANGE, cr);
    }

    let stream = upstream.bytes_stream();
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[derive(Deserialize)]
struct MoviesParams {
    q: Option<String>,
    genre: Option<String>,
    id: Option<String>,
    curated: Option<String>,
}

async fn movies(
    State(state): State<AppState>,
    Query(p): Query<MoviesParams>,
) -> impl IntoResponse {
    let url = if let Some(id) = p.id.as_deref().filter(|s| !s.is_empty()) {
        format!("https://v3-cinemeta.strem.io/meta/movie/{}.json", urlencoding::encode(id))
    } else if let Some(q) = p.q.as_deref().filter(|s| !s.trim().is_empty()) {
        format!(
            "https://v3-cinemeta.strem.io/catalog/movie/top/search={}.json",
            urlencoding::encode(q.trim())
        )
    } else if let Some(genre) = p.genre.as_deref().filter(|s| !s.trim().is_empty()) {
        format!(
            "https://v3-cinemeta.strem.io/catalog/movie/top/genre={}.json",
            urlencoding::encode(genre.trim())
        )
    } else if p.curated.as_deref() == Some("nollywood") {
        let curated = json!({
            "ok": true,
            "curated": "nollywood",
            "metas": [
                { "id": "tt52219324", "type": "movie", "name": "Jagun Jagun 2", "year": "2026" },
                { "id": "tt0460791", "type": "movie", "name": "The Fall", "year": "2006" },
                { "id": "tt28503848", "type": "movie", "name": "Jagun Jagun", "year": "2023" },
                { "id": "tt26761775", "type": "movie", "name": "The Black Book", "year": "2023" },
                { "id": "tt27722575", "type": "movie", "name": "Gangs of Lagos", "year": "2023" },
                { "id": "tt29623480", "type": "movie", "name": "A Tribe Called Judah", "year": "2023" }
            ]
        });
        return (StatusCode::OK, Json(curated));
    } else {
        "https://v3-cinemeta.strem.io/catalog/movie/top.json".to_string()
    };

    if let Some(hit) = state.get_cached(&url).await {
        return (StatusCode::OK, Json(hit));
    }

    match state.http.get(&url).send().await {
        Ok(res) if res.status().is_success() => match res.json::<Value>().await {
            Ok(data) => {
                state.set_cached(url, data.clone(), 600).await;
                (StatusCode::OK, Json(data))
            }
            Err(err) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": err.to_string() })),
            ),
        },
        Ok(res) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("Cinemeta HTTP {}", res.status()) })),
        ),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": err.to_string() })),
        ),
    }
}

#[derive(Deserialize)]
struct AnimeParams {
    q: Option<String>,
    genre: Option<String>,
    limit: Option<u32>,
}

async fn anime(
    State(state): State<AppState>,
    Query(p): Query<AnimeParams>,
) -> impl IntoResponse {
    let q = p.q.unwrap_or_default().trim().to_string();
    let genre = p.genre.unwrap_or_default().trim().to_string();
    let limit = p.limit.unwrap_or(20).clamp(1, 50);
    let cache_key = format!("anime:{}:{}:{}", q.to_lowercase(), genre.to_lowercase(), limit);
    if let Some(hit) = state.get_cached(&cache_key).await {
        return (StatusCode::OK, Json(hit));
    }

    // Primary: AniList GraphQL
    let query = r#"
        query ($search: String, $genre: String, $perPage: Int) {
          Page(page: 1, perPage: $perPage) {
            media(type: ANIME, search: $search, genre: $genre, sort: TRENDING_DESC) {
              id
              title { romaji english }
              coverImage { large }
              seasonYear
              averageScore
              episodes
              format
              genres
              description(asHtml: false)
            }
          }
        }
    "#;
    let mut vars = serde_json::Map::new();
    vars.insert("perPage".to_string(), json!(limit));
    if !q.is_empty() {
        vars.insert("search".to_string(), json!(q));
    }
    if !genre.is_empty() {
        vars.insert("genre".to_string(), json!(genre));
    }

    if let Ok(res) = state
        .http
        .post("https://graphql.anilist.co")
        .json(&json!({ "query": query, "variables": vars }))
        .send()
        .await
    {
        if res.status().is_success() {
            if let Ok(body) = res.json::<Value>().await {
                if let Some(media) = body.pointer("/data/Page/media") {
                    let out = json!({ "ok": true, "source": "anilist", "items": media });
                    state.set_cached(cache_key, out.clone(), 600).await;
                    return (StatusCode::OK, Json(out));
                }
            }
        }
    }

    // Fallback: Kitsu API
    let kitsu_url = if !q.is_empty() {
        format!(
            "https://kitsu.io/api/edge/anime?filter[text]={}&page[limit]={}",
            urlencoding::encode(&q),
            limit
        )
    } else if !genre.is_empty() {
        format!(
            "https://kitsu.io/api/edge/anime?filter[categories]={}&sort=-userCount&page[limit]={}",
            urlencoding::encode(&genre),
            limit
        )
    } else {
        format!("https://kitsu.io/api/edge/trending/anime?limit={limit}")
    };

    match state.http.get(&kitsu_url).send().await {
        Ok(res) if res.status().is_success() => match res.json::<Value>().await {
            Ok(data) => {
                let items = data.get("data").cloned().unwrap_or_else(|| json!([]));
                let out = json!({ "ok": true, "source": "kitsu", "items": items });
                state.set_cached(cache_key, out.clone(), 600).await;
                (StatusCode::OK, Json(out))
            }
            Err(err) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "ok": false, "error": err.to_string() })),
            ),
        },
        Ok(res) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": format!("Kitsu HTTP {}", res.status()) })),
        ),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "ok": false, "error": err.to_string() })),
        ),
    }
}

#[derive(Deserialize)]
struct ReleasesParams {
    id: Option<String>,
    q: Option<String>,
    kind: Option<String>,
}

async fn releases(
    State(state): State<AppState>,
    Query(p): Query<ReleasesParams>,
) -> impl IntoResponse {
    let imdb_id = p.id.unwrap_or_default().trim().to_string();
    let q = p.q.unwrap_or_default().trim().to_string();
    let kind = p.kind.unwrap_or_else(|| "movie".to_string());
    let cache_key = format!("rel:{kind}:{imdb_id}:{}", q.to_lowercase());
    if let Some(hit) = state.get_cached(&cache_key).await {
        return (StatusCode::OK, Json(hit));
    }

    // 1. Torrentio (when IMDb ID is provided)
    if imdb_id.starts_with("tt") {
        let t_type = if kind == "series" { "series" } else { "movie" };
        let t_url = format!("https://torrentio.strem.fun/stream/{t_type}/{imdb_id}.json");
        if let Ok(res) = state.http.get(&t_url).send().await {
            if res.status().is_success() {
                if let Ok(data) = res.json::<Value>().await {
                    let streams = data
                        .get("streams")
                        .and_then(|v| v.as_array())
                        .cloned()
                        .unwrap_or_default();
                    if !streams.is_empty() {
                        let out = json!({ "ok": true, "source": "torrentio", "releases": streams });
                        state.set_cached(cache_key, out.clone(), 300).await;
                        return (StatusCode::OK, Json(out));
                    }
                }
            }
        }
    }

    // 2. Fallback: ApiBay
    if !q.is_empty() {
        let url = format!("https://apibay.org/q.php?q={}", urlencoding::encode(&q));
        if let Ok(res) = state.http.get(&url).send().await {
            if res.status().is_success() {
                if let Ok(data) = res.json::<Value>().await {
                    let out = json!({ "ok": true, "source": "apibay", "releases": data });
                    state.set_cached(cache_key, out.clone(), 300).await;
                    return (StatusCode::OK, Json(out));
                }
            }
        }
    }

    (
        StatusCode::OK,
        Json(json!({ "ok": true, "source": "none", "releases": [] })),
    )
}

#[derive(Serialize)]
struct ExtensionRuntimeInfo {
    id: &'static str,
    name: &'static str,
    runs_on: &'static str,
    requires_browser: bool,
    browser_hosts: Vec<&'static str>,
}

async fn extensions(State(state): State<AppState>) -> impl IntoResponse {
    let index_url =
        "https://raw.githubusercontent.com/Devil-May-Code/senpwai-extensions/main/index.json";
    let upstream = match state.get_cached(index_url).await {
        Some(hit) => hit,
        None => match state.http.get(index_url).send().await {
            Ok(res) if res.status().is_success() => match res.json::<Value>().await {
                Ok(data) => {
                    state.set_cached(index_url.to_string(), data.clone(), 1800).await;
                    data
                }
                Err(_) => json!({ "extensions": [] }),
            },
            _ => json!({ "extensions": [] }),
        },
    };

    let routing = vec![
        ExtensionRuntimeInfo {
            id: "nyaa",
            name: "Nyaa",
            runs_on: "server_or_device",
            requires_browser: false,
            browser_hosts: vec![],
        },
        ExtensionRuntimeInfo {
            id: "animeheaven",
            name: "AnimeHeaven",
            runs_on: "server_or_device",
            requires_browser: false,
            browser_hosts: vec![],
        },
        ExtensionRuntimeInfo {
            id: "animepahe",
            name: "AnimePahe",
            runs_on: "device_webview",
            requires_browser: true,
            browser_hosts: vec!["animepahe.pw", "pahe.win", "kwik.cx"],
        },
        ExtensionRuntimeInfo {
            id: "tokyoinsider",
            name: "TokyoInsider",
            runs_on: "device_webview",
            requires_browser: true,
            browser_hosts: vec!["www.tokyoinsider.com"],
        },
    ];

    Json(json!({
        "ok": true,
        "routing": routing,
        "index": upstream
    }))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pyflix_api=info,tower_http=info".into()),
        )
        .init();

    let state = AppState::new();
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/", get(health))
        .route("/health", get(health))
        .route("/api/moviebox/search", get(moviebox_search))
        .route("/api/moviebox/details", get(moviebox_details))
        .route("/api/moviebox/streams", get(moviebox_streams))
        .route("/api/moviebox/stream", get(moviebox_stream))
        .route("/api/movies", get(movies))
        .route("/api/anime", get(anime))
        .route("/api/releases", get(releases))
        .route("/api/extensions", get(extensions))
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8080);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("pyflix-api listening on http://{addr}");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind port");
    axum::serve(listener, app).await.expect("serve");
}
