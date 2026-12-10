use crate::{
    api::{self, Miner},
    cache::{CachedSite, DetailKey, DetailPages, Hot, Page, Site},
    db::{self, BlockId},
    html, Result,
};
use axum::{
    extract::{
        rejection::{PathRejection, QueryRejection},
        Path, Query, Request, State,
    },
    http::{header, HeaderMap, HeaderValue, StatusCode, Uri},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc};
use tokio::sync::Semaphore;

#[derive(Clone)]
struct App {
    archive: Arc<PathBuf>,
    site: Arc<Site>,
    readers: Arc<Semaphore>,
}

pub fn router(archive: PathBuf, site: Arc<Site>) -> Router {
    let mut app = Router::new()
        .route("/miner/{id}", get(miner))
        .route("/share/{id}", get(share))
        .route("/block/{id}", get(block))
        .route("/api/v1/miner/{id}", get(api_miner))
        .route("/api/v1/share/{id}", get(api_share))
        .route("/api/v1/block/{id}", get(api_block))
        .route("/calculator", get(calculator))
        .route("/search", get(search));
    for (path, route) in [
        ("/", Hot::Home),
        ("/shares", Hot::Shares),
        ("/blocks", Hot::Blocks),
        ("/miners", Hot::Miners),
        ("/diagnostics", Hot::Diagnostics),
        ("/api", Hot::Api),
        ("/api/v1/health", Hot::Health),
        ("/api/v1/pool", Hot::Pool),
        ("/api/v1/window", Hot::Window),
        ("/api/v1/shares", Hot::ApiShares),
        ("/api/v1/blocks", Hot::ApiBlocks),
        ("/api/v1/diagnostics", Hot::ApiDiagnostics),
    ] {
        app = app.route(
            path,
            get(
                move |State(app): State<App>, headers: HeaderMap| async move {
                    serve(app.site.current().page(route), &headers)
                },
            ),
        );
    }

    app.fallback(|State(app): State<App>, uri: Uri| async move {
        let path = uri.path();
        let json = path == "/api/v1" || path.starts_with("/api/v1/");
        app.error(StatusCode::NOT_FOUND, "Not found", json)
    })
    .layer(middleware::from_fn(security_headers))
    .with_state(App {
        archive: Arc::new(archive),
        site,
        readers: Arc::new(Semaphore::new(4)),
    })
}

async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value.as_bytes().starts_with(b"text/html"))
    {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("default-src 'none'; style-src 'unsafe-inline'"),
        );
    }
    response
}

fn matches_etag(headers: &HeaderMap, etag: &HeaderValue) -> bool {
    let etag = etag.as_bytes();
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|tag| {
            let tag = tag.trim();
            tag == "*" || tag.strip_prefix("W/").unwrap_or(tag).as_bytes() == etag
        })
}

fn serve(page: &Page, headers: &HeaderMap) -> Response {
    let mut response = if matches_etag(headers, &page.etag) {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        page.body.clone().into_response()
    };
    response
        .headers_mut()
        .insert(header::ETAG, page.etag.clone());
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=10"),
    );
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(page.content_type),
    );
    response
}

impl App {
    fn error(&self, status: StatusCode, message: &str, json: bool) -> Response {
        if json {
            let body = serde_json::to_vec(&api::Error { error: message })
                .expect("serialize error response");
            (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
        } else {
            (
                status,
                [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                html::error(&self.site.current().context, status.as_u16(), message),
            )
                .into_response()
        }
    }
}

fn hex_param(input: &str, len: usize) -> Option<String> {
    (input.len() == len && input.bytes().all(|c| c.is_ascii_hexdigit()))
        .then(|| input.to_ascii_lowercase())
}

fn height_param(input: &str) -> Option<u64> {
    (input.len() <= 20 && input.bytes().all(|c| c.is_ascii_digit()))
        .then(|| input.parse::<u64>().ok())
        .flatten()
}

fn block_param(input: &str) -> Option<BlockId> {
    hex_param(input, 64)
        .map(BlockId::Hash)
        .or_else(|| height_param(input).map(BlockId::Height))
}

macro_rules! detail_route {
    ($handler:ident, $json:literal, $parse:expr, $message:literal) => {
        async fn $handler(
            State(app): State<App>,
            path: std::result::Result<Path<String>, PathRejection>,
            headers: HeaderMap,
        ) -> Response {
            let id = match path {
                Ok(Path(id)) => id,
                Err(rejection) => return app.error(rejection.status(), $message, $json),
            };
            let Some(key) = ($parse)(&id) else {
                return app.error(StatusCode::BAD_REQUEST, $message, $json);
            };
            detail(app, key, headers, $json).await
        }
    };
}

fn miner_param(id: &str) -> Option<DetailKey> {
    hex_param(id, 66).map(DetailKey::Miner)
}
fn share_param(id: &str) -> Option<DetailKey> {
    hex_param(id, 64).map(DetailKey::Share)
}
fn block_key(id: &str) -> Option<DetailKey> {
    block_param(id).map(DetailKey::Block)
}

detail_route!(
    miner,
    false,
    miner_param,
    "Invalid account (expected 66 hex chars)"
);
detail_route!(
    api_miner,
    true,
    miner_param,
    "Invalid account (expected 66 hex chars)"
);
detail_route!(
    share,
    false,
    share_param,
    "Invalid share ID (expected 64 hex chars)"
);
detail_route!(
    api_share,
    true,
    share_param,
    "Invalid share ID (expected 64 hex chars)"
);
detail_route!(
    block,
    false,
    block_key,
    "Invalid block ID (expected 64 hex chars or height)"
);
detail_route!(
    api_block,
    true,
    block_key,
    "Invalid block ID (expected 64 hex chars or height)"
);

async fn detail(app: App, key: DetailKey, headers: HeaderMap, json: bool) -> Response {
    let snapshot = app.site.current();
    let cached = app.site.detail(snapshot.revision, &key);
    match cached {
        Some(pages) => serve_detail(&pages, &headers, json),
        None => {
            let revision = snapshot.revision;
            let archive = app.archive.clone();
            let reader_key = key.clone();
            match read_db(&app, json, move || {
                render_detail(&archive, &snapshot, &reader_key)
            })
            .await
            {
                Ok(Some(pages)) => {
                    let pages = Arc::new(pages);
                    app.site.save_detail(revision, key, pages.clone());
                    serve_detail(&pages, &headers, json)
                }
                Ok(None) => app.error(StatusCode::NOT_FOUND, "Not found", json),
                Err(response) => response,
            }
        }
    }
}

fn serve_detail(pages: &DetailPages, headers: &HeaderMap, json: bool) -> Response {
    serve(if json { &pages.json } else { &pages.html }, headers)
}

fn render_detail(
    path: &std::path::Path,
    snapshot: &CachedSite,
    key: &DetailKey,
) -> Result<Option<DetailPages>> {
    let mut conn = db::reader(path)?;
    let tx = conn.transaction()?;
    let pages = match key {
        DetailKey::Share(id) => {
            let Some(share) = db::share(&tx, id)? else {
                return Ok(None);
            };
            DetailPages {
                html: Page::html(html::share(&snapshot.context, &share)),
                json: Page::json(&share)?,
            }
        }
        DetailKey::Block(id) => {
            let Some(block) = db::block_detail(&tx, id)? else {
                return Ok(None);
            };
            DetailPages {
                html: Page::html(html::block(&snapshot.context, &block)),
                json: Page::json(&block)?,
            }
        }
        DetailKey::Miner(account) => {
            let window = &snapshot.snapshot.window;
            let active_window = window
                .accounts
                .iter()
                .find(|entry| &entry.account == account);
            let history = db::miner(&tx, account)?;
            if active_window.is_none() && history.shares.is_empty() && history.payouts.is_empty() {
                return Ok(None);
            }
            let miner = Miner {
                account,
                window_available: window.available,
                active_window,
                history,
            };
            DetailPages {
                html: Page::html(html::miner(&snapshot.context, &miner)),
                json: Page::json(&miner)?,
            }
        }
    };
    Ok(Some(pages))
}

async fn read_db<T: Send + 'static>(
    app: &App,
    json: bool,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> std::result::Result<T, Response> {
    let Ok(permit) = app.readers.clone().try_acquire_owned() else {
        let mut response = app.error(StatusCode::SERVICE_UNAVAILABLE, "Archive busy", json);
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        return Err(response);
    };
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await;
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(err)) => {
            log::warn!("archive read: {err}");
            Err(app.error(StatusCode::SERVICE_UNAVAILABLE, "Archive unavailable", json))
        }
        Err(err) => {
            log::error!("archive reader: {err}");
            Err(app.error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Archive read failed",
                json,
            ))
        }
    }
}

#[derive(Deserialize)]
struct Search {
    q: String,
}

async fn search(
    State(app): State<App>,
    query: std::result::Result<Query<Search>, QueryRejection>,
) -> Response {
    let invalid = || {
        app.error(
            StatusCode::BAD_REQUEST,
            "Invalid query (expected account, hash, or height)",
            false,
        )
    };
    let Ok(Query(Search { q })) = query else {
        return invalid();
    };
    let q = q.trim();
    if let Some(account) = hex_param(q, 66) {
        return Redirect::to(&format!("/miner/{account}")).into_response();
    }
    match block_param(q) {
        Some(BlockId::Height(height)) => Redirect::to(&format!("/block/{height}")).into_response(),
        Some(BlockId::Hash(id)) => {
            let archive = app.archive.clone();
            let block_id = BlockId::Hash(id.clone());
            match read_db(&app, false, move || {
                Ok(db::block(&db::reader(&archive)?, &block_id)?.is_some())
            })
            .await
            {
                Ok(true) => Redirect::to(&format!("/block/{id}")).into_response(),
                Ok(false) => Redirect::to(&format!("/share/{id}")).into_response(),
                Err(response) => response,
            }
        }
        None => invalid(),
    }
}

#[derive(Deserialize)]
struct Calculator {
    gps: Option<String>,
}

async fn calculator(
    State(app): State<App>,
    query: std::result::Result<Query<Calculator>, QueryRejection>,
) -> Response {
    let gps = query.ok().and_then(|Query(params)| {
        params.gps.map_or(Some(None), |input| {
            if input.len() > 32 {
                return None;
            }
            let value = input.parse::<f64>().ok()?;
            (0.001..=1_000_000.0)
                .contains(&value)
                .then_some(Some(value))
        })
    });
    let Some(gps) = gps else {
        return app.error(
            StatusCode::BAD_REQUEST,
            "Invalid GPS (expected 0.001 to 1,000,000)",
            false,
        );
    };
    let snapshot = app.site.current();
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        html::calculator(
            &snapshot.context,
            &snapshot.snapshot.pool,
            &snapshot.snapshot.window,
            gps,
        ),
    )
        .into_response()
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
