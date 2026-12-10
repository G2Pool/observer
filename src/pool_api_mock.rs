use super::{account, id};
use crate::{client::PoolClient, db::Share};
use axum::{
    extract::State,
    http::{header, HeaderMap, HeaderValue, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, task::JoinHandle};

pub const PREFIX: &str = "/mock/pool";
pub const POOL_ID: u64 = 0x8f7;

#[derive(Debug)]
pub struct Request {
    pub path: String,
    pub if_none_match: Option<String>,
    pub status: StatusCode,
}

#[derive(Default)]
struct Responses {
    endpoints: HashMap<String, (Option<String>, Value)>,
    requests: Vec<Request>,
}

pub struct MockPool {
    address: SocketAddr,
    responses: Arc<Mutex<Responses>>,
    server: JoinHandle<()>,
}

impl MockPool {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let responses = Arc::new(Mutex::new(Responses::default()));
        let app = Router::new()
            .fallback(get(respond))
            .with_state(responses.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mock = Self {
            address,
            responses,
            server,
        };
        mock.set("/v1/health", Some("health-1"), health());
        mock.set("/v1/pool", Some("pool-1"), pool(None));
        mock.set("/v1/window", Some("window-1"), window());
        mock
    }

    pub fn client(&self) -> PoolClient {
        format!("http://{}{PREFIX}/", self.address).parse().unwrap()
    }

    pub fn set(&self, path: &str, etag: Option<&str>, body: Value) {
        let etag = etag.map(|tag| format!("\"{tag}\""));
        self.responses
            .lock()
            .unwrap()
            .endpoints
            .insert(path.into(), (etag, body));
    }

    pub fn remove(&self, path: &str) {
        self.responses.lock().unwrap().endpoints.remove(path);
    }

    pub fn set_share(&self, share: &Share, grin_hash: u64) {
        self.set(
            &format!("/v1/share/{}", share.work_id),
            None,
            json!({
                "work_id": share.work_id, "parent_id": share.parent_id, "uncles": share.uncles,
                "anchor_height": share.anchor_height, "anchor_hash": share.anchor_hash,
                "timestamp": share.timestamp, "share_difficulty": share.share_difficulty,
                "grin_difficulty": share.grin_difficulty, "account": share.account,
                "is_block": share.is_block, "grin_hash": id(grin_hash), "fees": share.fees,
                "finder_value": share.finder_value,
            }),
        );
    }

    pub fn set_headers(&self, from: u64, to: u64, hash: impl Fn(u64) -> String) {
        let headers: Vec<_> = (from..=to)
            .map(|height| json!({"height": height, "hash": hash(height)}))
            .collect();
        self.set(
            &format!("/v1/grin/headers?from={from}&to={to}"),
            None,
            json!({"headers": headers}),
        );
    }

    pub fn take_requests(&self) -> Vec<Request> {
        std::mem::take(&mut self.responses.lock().unwrap().requests)
    }

    pub async fn stop(mut self) {
        self.server.abort();
        assert!((&mut self.server).await.unwrap_err().is_cancelled());
    }
}

impl Drop for MockPool {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn respond(
    State(responses): State<Arc<Mutex<Responses>>>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let target = uri.path_and_query().unwrap().as_str();
    let path = target.strip_prefix(PREFIX).unwrap_or(target);
    let if_none_match = headers
        .get(header::IF_NONE_MATCH)
        .map(|value| value.to_str().unwrap().to_owned());
    let mut responses = responses.lock().unwrap();
    let response = match target
        .strip_prefix(PREFIX)
        .and_then(|path| responses.endpoints.get(path))
    {
        Some((etag, body)) => {
            let mut response = if etag.is_some() && *etag == if_none_match {
                StatusCode::NOT_MODIFIED.into_response()
            } else {
                (
                    [(header::CONTENT_TYPE, "application/json")],
                    body.to_string(),
                )
                    .into_response()
            };
            if let Some(etag) = etag {
                response
                    .headers_mut()
                    .insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
            }
            response
        }
        None => StatusCode::NOT_FOUND.into_response(),
    };
    responses.requests.push(Request {
        path: path.into(),
        if_none_match,
        status: response.status(),
    });
    response
}

pub fn health() -> Value {
    json!({"state": "running", "native_syncing": false, "native_sync_status": "Synchronized",
        "pool_recovering": false, "native_peers": 8, "pool_peers": 3})
}

pub fn pool(tip: Option<u64>) -> Value {
    json!({"name": "Pool API test", "pool_id": id(POOL_ID), "network": "user-testing",
        "subsidy": 60_000_000_000u64, "tip_id": tip.map(id), "share_difficulty": 20,
        "share_graphs": 42.0, "grin_height": null, "grin_hash": null, "grin_prev_hash": null,
        "grin_canonical_head": false, "grin_difficulty": 100, "pool_gps": 20.0,
        "grin_gps": 200.0, "network_pct": 10.0, "uncle_rate_pct": 25.0,
        "avg_share_interval_secs": 7.5})
}

pub fn native_pool(tip: Option<u64>, height: u64, hash: u64, prev_hash: u64) -> Value {
    let mut pool = pool(tip);
    pool["grin_height"] = json!(height);
    pool["grin_hash"] = json!(id(hash));
    pool["grin_prev_hash"] = json!(id(prev_hash));
    pool["grin_canonical_head"] = json!(true);
    pool
}

pub fn window() -> Value {
    json!({"available": true, "receipts": 4, "receipt_limit": 300, "total_units": 8,
        "next_finder_units": 2, "accounts": [{"account": account(0xabc), "shares": 4,
        "units": 6, "window_pct": 75.0, "payable_pct": 5.0, "payable": 3_012_345_678u64,
        "estimated_gps": 20.0, "forfeitures": ["wrong denomination amount"]}]})
}
