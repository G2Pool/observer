use super::*;
use crate::{
    api::{
        BlockCounts, BlockEffort, Diagnostics, Health, Pool, ShareCounts, Shares, Snapshot,
        TelemetryHour, TelemetrySample, Window, WindowAccount,
    },
    indexer::Indexer,
    test_support::{self as fixture, pool_api_mock as upstream, TestDir},
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, net::SocketAddr, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

struct Server(SocketAddr, JoinHandle<()>);

impl Server {
    async fn start(app: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        Self(
            address,
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
        )
    }

    async fn request(&self, path: &str, extra_headers: &str) -> Reply {
        let address = self.0;
        tokio::time::timeout(Duration::from_secs(5), async move {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{extra_headers}\r\n").as_bytes()).await.unwrap();
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).await.unwrap();
            let text = String::from_utf8(bytes).unwrap();
            let (head, body) = text.split_once("\r\n\r\n").unwrap();
            let mut lines = head.split("\r\n");
            let status = lines.next().unwrap().split_ascii_whitespace().nth(1).unwrap().parse().unwrap();
            let headers = lines.map(|line| {
                let (key, value) = line.split_once(':').unwrap();
                (key.to_ascii_lowercase(), value.trim().to_owned())
            }).collect();
            Reply { status, headers, body: body.to_owned() }
        }).await.unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.1.abort();
    }
}

struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

impl Reply {
    fn get(&self, name: &str) -> &str {
        self.headers.get(name).unwrap()
    }
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

fn snapshot() -> Snapshot {
    let mut share = fixture::share(100, None, 4_200);
    share.is_main = true;
    share.is_block = true;
    share.height = 14_208;
    let mut block = fixture::block(0xabc, 11, Some(64.0));
    block.status = db::BlockStatus::Confirmed;
    block.confirmations = 7;
    let mut pending = fixture::block(0xabe, 9, None);
    pending.status = db::BlockStatus::Pending;
    let mut snapshot = Snapshot {
        archive_revision: 0,
        pool: Pool {
            name: "Alpha <script>alert('pool')</script>".into(),
            network: "testnet".into(),
            tip_id: Some(share.work_id.clone()),
            share_height: Some(share.height),
            share_difficulty: Some(4_200),
            grin_height: Some(3_104_512),
            grin_difficulty: Some(42_000),
            network_pct: Some(10.0),
            avg_share_interval_secs: Some(10.1),
            uncle_rate_pct: Some(4.2),
            effort: db::Effort {
                current_pct: Some(64.2),
                avg_10_pct: Some(98.4),
                avg_50_pct: Some(101.2),
                avg_all_pct: Some(99.7),
                ..db::Effort::default()
            },
            pool_gps: Some(100.0),
            grin_gps: Some(1_000.0),
            share_graphs: Some(420.0),
            subsidy_grin: 60.0,
            ..Pool::default()
        },
        health: Health {
            state: "running".into(),
            upstream_status: "ok".into(),
            last_poll_at: Some(1_700_001_900),
            native_syncing: false,
            native_sync_status: "Synchronized".into(),
            pool_recovering: false,
            native_peers: 8,
            pool_peers: 3,
            ..Health::default()
        },
        shares: Shares {
            main: vec![share],
            side: Vec::new(),
        },
        blocks: vec![block, fixture::block(0xabd, 10, None), pending],
        window: Window {
            available: true,
            receipts: 300,
            total_units: 200,
            next_finder_units: 20,
            accounts: vec![WindowAccount {
                account: fixture::account(0xabc),
                shares: 17,
                units: 12,
                window_pct: 6.0,
                estimated_grin: 1_234.5,
                estimated_gps: Some(3.4),
                forfeitures: vec!["invalid owner authorization".into()],
                ..WindowAccount::default()
            }],
            ..Window::default()
        },
        diagnostics: Diagnostics::default(),
    };
    snapshot.diagnostics = Diagnostics::with_live(
        &snapshot.pool,
        &snapshot.window,
        snapshot.shares.main.first(),
    );
    snapshot.diagnostics.update_health(&snapshot.health);
    snapshot.diagnostics.anchor_lag = Some(4);
    snapshot.diagnostics.shares_24h = ShareCounts {
        main: 95,
        side: 5,
        side_rate_pct: 5.0,
    };
    snapshot.diagnostics.blocks_all = BlockCounts {
        confirmed: 7,
        pending: 2,
        orphaned: 1,
        orphan_rate_pct: 12.5,
    };
    snapshot.diagnostics.total_confirmed_reward_grin = 420.0;
    snapshot.diagnostics.missing_payouts_count = 3;
    snapshot
}

#[tokio::test]
async fn hot_routes_serve_the_exact_cached_bytes_and_honor_conditional_requests_without_sql() {
    let dir = TestDir::new();
    let db_path = dir.path().join("does-not-exist.sqlite");
    let site = Arc::new(Site::new(snapshot()).unwrap());
    let http = Server::start(router(db_path.clone(), site.clone())).await;
    let snapshot = site.current();

    for (path, route, html) in [
        ("/", Hot::Home, true),
        ("/shares", Hot::Shares, true),
        ("/blocks", Hot::Blocks, true),
        ("/miners", Hot::Miners, true),
        ("/diagnostics", Hot::Diagnostics, true),
        ("/api", Hot::Api, true),
        ("/api/v1/health", Hot::Health, false),
        ("/api/v1/pool", Hot::Pool, false),
        ("/api/v1/window", Hot::Window, false),
        ("/api/v1/shares", Hot::ApiShares, false),
        ("/api/v1/blocks", Hot::ApiBlocks, false),
        ("/api/v1/diagnostics", Hot::ApiDiagnostics, false),
    ] {
        let expected = snapshot.page(route);
        let response = http.request(path, "").await;
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(response.body.as_bytes(), expected.body.as_ref());
        assert_eq!(response.get("content-type"), expected.content_type);
        assert_eq!(response.get("cache-control"), "public, max-age=10");
        assert_eq!(response.get("x-content-type-options"), "nosniff");
        if html {
            assert_eq!(
                response.get("content-security-policy"),
                "default-src 'none'; style-src 'unsafe-inline'"
            );
            assert!(!response.body.contains("<script"));
        }
        let etag = response.get("etag");
        let request = format!("If-None-Match: \"previous\", W/{etag}\r\n");
        let cached = http.request(path, &request).await;
        assert_eq!(cached.status, 304, "{path}");
        assert!(cached.body.is_empty());
        assert_eq!(cached.get("etag"), etag);
        assert_eq!(cached.get("cache-control"), "public, max-age=10");
        assert_eq!(cached.get("x-content-type-options"), "nosniff");
        if html {
            assert_eq!(
                cached.get("content-security-policy"),
                response.get("content-security-policy")
            );
        }
    }
    assert!(!db_path.exists());
}

#[tokio::test]
async fn diagnostics_serves_empty_and_populated_charts_and_json() {
    let dir = TestDir::new();
    let site = Arc::new(Site::new(Snapshot::default()).unwrap());
    let http = Server::start(router(dir.path().join("absent.sqlite"), site.clone())).await;
    let empty = http.request("/diagnostics", "").await;
    assert_eq!(empty.status, 200);
    assert!(!empty.body.contains("<svg "));
    let empty = http.request("/api/v1/diagnostics", "").await.json();
    assert_eq!(empty["telemetry_24h"], json!([]));
    assert_eq!(empty["block_efforts"], json!([]));

    let mut next = snapshot();
    next.health.pool_peers = 0;
    next.diagnostics.update_health(&next.health);
    next.diagnostics.telemetry_24h = vec![
        TelemetrySample {
            bucket: 1_700_001_300,
            timestamp: 1_700_001_340,
            pool_gps: Some(100.0),
            pool_peers: 3,
            native_peers: 8,
            share_difficulty: Some(4_200),
            uncle_rate_pct: Some(2.0),
            anchor_lag: Some(1),
            ..TelemetrySample::default()
        },
        TelemetrySample {
            bucket: 1_700_001_600,
            timestamp: 1_700_001_640,
            pool_gps: Some(110.0),
            pool_peers: 0,
            native_peers: 8,
            share_difficulty: Some(6_200),
            uncle_rate_pct: Some(4.0),
            anchor_lag: Some(4),
            ..TelemetrySample::default()
        },
    ];
    next.diagnostics.telemetry_7d = vec![TelemetryHour {
        hour: 1_699_999_200,
        pool_gps: Some(105.0),
        pool_gps_min: Some(100.0),
        pool_gps_max: Some(110.0),
        pool_gps_samples: 2,
        samples: 2,
        ..TelemetryHour::default()
    }];
    next.diagnostics.block_efforts = [100.0, 200.0, 215.0]
        .into_iter()
        .enumerate()
        .map(|(offset, effort)| BlockEffort {
            grin_height: 11 + offset as u64,
            work_id: fixture::id(0xabc + offset as u64),
            effort_pct: Some(effort),
        })
        .collect();
    site.publish(next).unwrap();

    let result = http.request("/diagnostics", "").await;
    assert_eq!(result.status, 200);
    assert_eq!(
        result.get("content-security-policy"),
        "default-src 'none'; style-src 'unsafe-inline'"
    );
    assert!(result.body.contains("<svg "));
    assert!(result
        .body
        .contains(&format!("href=\"/block/{}\"", fixture::id(0xabe))));
    assert!(!result.body.contains("<script"));

    let result = http.request("/api/v1/diagnostics", "").await;
    assert_eq!(result.status, 200);
    assert_eq!(result.get("content-type"), "application/json");
    let result = result.json();
    assert_eq!(result["upstream_status"], "ok");
    assert_eq!(result["telemetry_24h"][1]["anchor_lag"], 4);
    assert_eq!(result["telemetry_7d"][0]["pool_gps"], 105.0);
    assert_eq!(result["block_efforts"][2]["effort_pct"], 215.0);
    assert_eq!(result["missing_payouts_count"], 3);
    assert_eq!(result["shares_24h"]["side_rate_pct"], 5.0);
}

#[tokio::test]
async fn malformed_paths_and_queries_are_rejected_before_the_archive_is_opened() {
    let dir = TestDir::new();
    let db_path = dir.path().join("absent.sqlite");
    let http = Server::start(router(
        db_path.clone(),
        Arc::new(Site::new(snapshot()).unwrap()),
    ))
    .await;
    for path in [
        "/miner/short",
        "/share/%3Cscript%3E",
        "/share/%FF",
        "/block/-1",
        "/api/v1/miner/no",
        "/api/v1/share/00",
        "/api/v1/share/%FF",
        "/api/v1/block/18446744073709551616",
        "/search?q=%3Cscript%3E",
        "/search",
        "/calculator?gps=NaN",
        "/calculator?gps=-17",
        "/calculator?gps=0.00099",
        "/calculator?gps=1000000.01",
    ] {
        let response = http.request(path, "").await;
        assert_eq!(response.status, 400, "{path}");
        assert_eq!(response.get("x-content-type-options"), "nosniff");
        assert!(!response.body.contains("<script"));
        if path.starts_with("/api/v1/") {
            assert_eq!(response.get("content-type"), "application/json");
            assert!(response.json()["error"].is_string());
        }
    }
    let response = http.request("/unknown", "").await;
    assert_eq!(response.status, 404);
    assert!(response.headers.contains_key("content-security-policy"));

    let response = http.request("/api/v1/unknown/route", "").await;
    assert_eq!(response.status, 404);
    assert_eq!(response.get("content-type"), "application/json");
    assert_eq!(response.json(), json!({"error": "Not found"}));

    let response = http
        .request(&format!("/share/{}", fixture::id(42)), "")
        .await;
    assert_eq!(response.status, 503);
    assert!(!db_path.exists());
}

#[test]
fn escaping_preserves_error_text_pool_name_and_attribute_boundaries() {
    let payload = "<svg onload=\"f()\">&'";
    let escaped = "&lt;svg onload=&quot;f()&quot;&gt;&amp;&#39;";
    assert_eq!(html::escape_html(payload), escaped);
    let mut snapshot = snapshot();
    snapshot.window.accounts[0].forfeitures = vec![payload.into(), "old key revoked".into()];
    let site = Site::new(snapshot).unwrap();
    let cached = site.current();
    let home = std::str::from_utf8(&cached.page(Hot::Home).body).unwrap();
    assert!(home
        .contains("<strong>Pool</strong>Alpha &lt;script&gt;alert(&#39;pool&#39;)&lt;/script&gt;"));
    assert!(!home.contains("<script"));
    let miners = std::str::from_utf8(&cached.page(Hot::Miners).body).unwrap();
    assert!(miners.contains(&format!("title=\"{escaped}; old key revoked\"")));
    let error = html::error(&cached.context, 400, payload);
    assert!(error.contains(&format!("<p>{escaped}</p>")));
    assert!(!error.contains("<svg"));
}

fn populate_archive(path: &Path) {
    let mut conn = db::open(path).unwrap();
    let tx = conn.transaction().unwrap();
    let mut winning = fixture::share(0xabc, None, 1_234);
    winning.grin_difficulty = 56_789;
    winning.is_block = true;
    db::insert_share(&tx, &winning).unwrap();
    db::insert_share(&tx, &fixture::share(0xdef, Some(0xabc), 44)).unwrap();
    db::select_main(&tx, None, std::slice::from_ref(&winning.work_id)).unwrap();
    let mut block = fixture::block(0xabc, 11, Some(64.0));
    block.status = db::BlockStatus::Pending;
    db::insert_block(&tx, &block).unwrap();
    let finder_reward = 60_000_000_000;
    db::record_payouts(
        &tx,
        &block.work_id,
        0,
        finder_reward,
        1,
        &[
            db::Payout {
                work_id: block.work_id.clone(),
                row_index: 0,
                account: block.finder_account.clone(),
                payable: finder_reward,
                forfeited: 0,
                verdict_code: 0,
                verdict_reason: "finder reward".into(),
            },
            db::Payout {
                work_id: block.work_id.clone(),
                row_index: 1,
                account: block.finder_account.clone(),
                payable: 0,
                forfeited: 500,
                verdict_code: 5,
                verdict_reason: "invalid range proof".into(),
            },
        ],
    )
    .unwrap();
    tx.commit().unwrap();
}

#[tokio::test]
async fn startup_serves_archived_lists_before_the_first_poll() {
    let dir = TestDir::new();
    let path = dir.path().join("observer.sqlite");
    populate_archive(&path);
    let pool_id = fixture::id(upstream::POOL_ID);
    assert!(db::bind_pool(&db::open(&path).unwrap(), &pool_id).unwrap());
    let conn = db::open(&path).unwrap();
    let site = Site::new(crate::initial_snapshot(&conn).unwrap()).unwrap();
    let http = Server::start(router(path, Arc::new(site))).await;

    let winner = fixture::id(0xabc);
    for (path, kind) in [("/shares", "share"), ("/blocks", "block")] {
        let response = http.request(path, "").await;
        assert_eq!(response.status, 200);
        assert!(response
            .body
            .contains(&format!("href=\"/{kind}/{winner}\"")));
        if path == "/shares" {
            assert!(response.body.contains("<span class=\"stamp\">Side</span>"));
        }
    }
    let shares = http.request("/api/v1/shares", "").await.json();
    assert_eq!(shares["main"][0]["work_id"], winner);
    assert_eq!(shares["side"][0]["work_id"], fixture::id(0xdef));
    let blocks = http.request("/api/v1/blocks", "").await.json();
    assert_eq!(blocks[0]["work_id"], winner);
    assert_eq!(blocks[0]["status"], "pending");
    let pool = http.request("/api/v1/pool", "").await.json();
    assert_eq!(pool["pool_id"], pool_id);
}

#[tokio::test]
async fn detail_routes_normalize_parameters_cache_both_representations_and_invalidate_on_tip_change(
) {
    let dir = TestDir::new();
    let db_path = dir.path().join("observer.sqlite");
    populate_archive(&db_path);
    let site = Arc::new(Site::new(snapshot()).unwrap());
    let http = Server::start(router(db_path.clone(), site.clone())).await;
    let work_id = fixture::id(0xabc);
    let account = fixture::account(0xabc);
    let response = http
        .request(&format!("/share/{}", work_id.to_ascii_uppercase()), "")
        .await;
    assert_eq!(response.status, 200);
    assert!(response.body.contains(&work_id));
    let missing = http
        .request(&format!("/share/{}", fixture::id(42)), "")
        .await;
    assert_eq!(missing.status, 404);
    let response = http
        .request(
            &format!("/api/v1/miner/{}", account.to_ascii_uppercase()),
            "",
        )
        .await;
    assert_eq!(response.json()["active_window"]["shares"], 17);
    assert_eq!(
        response.json()["forfeitures"][0]["verdict_reason"],
        "invalid range proof"
    );
    let response = http.request("/block/00011", "").await;
    assert_eq!(response.status, 200);
    assert!(response.body.contains("Block #11"));
    let conditional = format!("If-None-Match: {}\r\n", response.get("etag"));
    assert_eq!(http.request("/block/11", &conditional).await.status, 304);
    let missing = http.request("/api/v1/block/18446744073709551615", "").await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json(), serde_json::json!({ "error": "Not found" }));

    std::fs::rename(&db_path, dir.path().join("removed.sqlite")).unwrap();
    for path in [
        format!("/api/v1/share/{work_id}"),
        format!("/miner/{account}"),
        "/api/v1/block/11".into(),
    ] {
        assert_eq!(http.request(&path, "").await.status, 200, "{path}");
    }

    let mut peers_changed = snapshot();
    peers_changed.health.pool_peers += 2;
    peers_changed.health.native_peers += 1;
    site.publish(peers_changed).unwrap();
    assert_eq!(
        http.request(&format!("/api/v1/share/{work_id}"), "")
            .await
            .status,
        200
    );

    let mut next = snapshot();
    next.pool.tip_id = Some(fixture::id(2));
    site.publish(next).unwrap();
    assert_eq!(
        http.request(&format!("/api/v1/share/{work_id}"), "")
            .await
            .status,
        503
    );
}

#[tokio::test]
async fn calculator_and_search_serve_estimates_and_canonical_redirects() {
    let dir = TestDir::new();
    let db_path = dir.path().join("observer.sqlite");
    populate_archive(&db_path);
    let http = Server::start(router(db_path, Arc::new(Site::new(snapshot()).unwrap()))).await;
    let initial = http.request("/calculator", "").await;
    assert_eq!(initial.status, 200);
    assert!(!initial.body.contains("<div class=\"stats stats-3\">"));
    let response = http.request("/calculator?gps=10", "").await;
    assert_eq!(response.status, 200);
    assert!(response.body.contains("42.00 s"));
    assert!(response.body.contains("30.00"));
    assert!(response.body.contains("864.00 GRIN"));
    let large = http.request("/calculator?gps=200", "").await;
    assert_eq!(large.status, 200);
    assert!(large.body.contains("2.10 s"));
    assert!(large.body.contains("300.00"));
    assert!(large.body.contains("17,280.00 GRIN"));
    for input in ["0.001", "1000000"] {
        let result = http.request(&format!("/calculator?gps={input}"), "").await;
        assert_eq!(result.status, 200);
    }

    let account = fixture::account(0xabc);
    let winner = fixture::id(0xabc);
    let grin_hash = fixture::block(0xabc, 11, None).grin_hash;
    let share = fixture::id(0xdef);
    for (query, location) in [
        (account.to_ascii_uppercase(), format!("/miner/{account}")),
        (winner.to_ascii_uppercase(), format!("/block/{winner}")),
        (
            grin_hash.to_ascii_uppercase(),
            format!("/block/{grin_hash}"),
        ),
        (share.to_ascii_uppercase(), format!("/share/{share}")),
        ("00011".into(), "/block/11".into()),
    ] {
        let response = http.request(&format!("/search?q={query}"), "").await;
        assert_eq!(response.status, 303);
        assert_eq!(response.get("location"), location);
    }
}

#[tokio::test]
async fn pool_api_updates_the_observer_archive_and_public_http_cache() {
    let dir = TestDir::new();
    let path = dir.path().join("observer.sqlite");
    let conn = db::open(&path).unwrap();
    let site = Arc::new(Site::new(Snapshot::default()).unwrap());
    let http = Server::start(router(path.clone(), site.clone())).await;
    let health = http.request("/api/v1/health", "").await;
    assert_eq!(health.status, 200);
    assert_eq!(health.json()["state"], "starting");

    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    upstream.set(
        "/v1/pool",
        Some("pool-1"),
        upstream::native_pool(Some(4), 11, 111, 110),
    );
    upstream.set_headers(0, 11, |height| fixture::id(100 + height));
    let mut winner = fixture::share(1, None, 10);
    winner.is_block = true;
    winner.fees = None;
    upstream.set_share(&winner, 111);
    upstream.set_share(&fixture::share(2, Some(1), 15), 121);
    upstream.set_share(&fixture::share(3, Some(1), 5), 122);
    let mut tip = fixture::share(4, Some(2), 20);
    tip.uncles.push(fixture::id(3));
    upstream.set_share(&tip, 123);
    let finder = winner.account.clone();
    let miner = fixture::account(0xdef);
    let finder_reward = 59_000_000_000u64;
    let payout_path = format!("/v1/block/{}/payouts", winner.work_id);
    upstream.set(
        &payout_path,
        None,
        json!({
            "work_id": winner.work_id, "fees": 13, "total_reward": 60_000_000_013u64,
            "winners_count": 2, "payouts": [
                {"row_index": 0, "account": finder, "payable": finder_reward, "forfeited": 0,
                 "verdict_code": 0, "verdict_reason": "finder reward"},
                {"row_index": 1, "account": miner, "payable": 1_000_000_013u64, "forfeited": 0,
                 "verdict_code": 0, "verdict_reason": "payable"},
                {"row_index": 2, "account": miner, "payable": 0, "forfeited": 20,
                 "verdict_code": 5, "verdict_reason": "wrong denomination amount"}
            ]
        }),
    );

    let mut index = Indexer::new(conn);
    index.pass(&client, &site).await.unwrap();
    let requests = upstream.take_requests();
    for path in [
        "/v1/health",
        "/v1/pool",
        "/v1/window",
        "/v1/grin/headers?from=0&to=11",
        &payout_path,
    ] {
        assert!(
            requests
                .iter()
                .any(|request| request.path == path && request.status == 200),
            "{requests:?}"
        );
    }
    for id in 1..=4 {
        let path = format!("/v1/share/{}", fixture::id(id));
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.path == path)
                .count(),
            1
        );
    }

    let health = http.request("/api/v1/health", "").await;
    assert_eq!(health.status, 200);
    let health = health.json();
    for (field, value) in upstream::health().as_object().unwrap() {
        assert_eq!(&health[field], value);
    }
    assert_eq!(health["upstream_status"], "ok");
    assert_eq!(health["consecutive_failures"], 0);
    assert!(health["last_poll_at"].as_i64().is_some());
    let pool = http.request("/api/v1/pool", "").await;
    assert_eq!(pool.status, 200);
    let pool_json = pool.json();
    assert_eq!(pool_json["name"], "Pool API test");
    assert_eq!(pool_json["network"], "user-testing");
    assert_eq!(pool_json["pool_id"], fixture::id(upstream::POOL_ID));
    assert_eq!(pool_json["tip_id"], tip.work_id);
    assert_eq!(pool_json["share_height"], 2);
    assert_eq!(pool_json["grin_height"], 11);
    assert_eq!(pool_json["effort"]["current_work"], 40.0);
    assert_eq!(site.current().snapshot.pool.subsidy_grin, 60.0);

    let window = http.request("/api/v1/window", "").await;
    assert_eq!(window.status, 200);
    let window = window.json();
    assert_eq!(window["receipt_limit"], 300);
    assert_eq!(window["accounts"][0]["estimated_grin"], 3.012345678);
    assert!(window["accounts"][0].get("payable").is_none());
    assert!(http
        .request("/miners", "")
        .await
        .body
        .contains("3.012345678"));

    let shares = http.request("/api/v1/shares", "").await.json();
    assert_eq!(shares["main"][0]["uncles"], json!([fixture::id(3)]));
    assert_eq!(shares["side"][0]["work_id"], fixture::id(3));
    let winner_path = format!("/api/v1/block/{}", winner.work_id);
    let block = http.request(&winner_path, "").await;
    assert_eq!(block.status, 200);
    let block = block.json();
    assert_eq!(block["status"], "confirmed");
    assert_eq!(block["confirmations"], 1);
    assert_eq!(block["fees"], 13);
    assert_eq!(block["total_reward"], 60_000_000_013u64);
    assert_eq!(block["winners_count"], 2);
    assert_eq!(block["payouts"][0]["payable"], finder_reward);
    assert_eq!(block["payouts"][2]["forfeited"], 20);
    assert_eq!(
        block["payouts"][2]["verdict_reason"],
        "wrong denomination amount"
    );

    index.pass(&client, &site).await.unwrap();
    let requests = upstream.take_requests();
    assert_eq!(requests.len(), 3, "{requests:?}");
    for (path, tag) in [
        ("/v1/health", "\"health-1\""),
        ("/v1/pool", "\"pool-1\""),
        ("/v1/window", "\"window-1\""),
    ] {
        let request = requests
            .iter()
            .find(|request| request.path == path)
            .unwrap();
        assert_eq!(request.if_none_match.as_deref(), Some(tag));
        assert_eq!(request.status, 304);
    }
    let conditional = format!("If-None-Match: {}\r\n", pool.get("etag"));
    assert_eq!(http.request("/api/v1/pool", &conditional).await.status, 304);

    upstream.set(
        "/v1/pool",
        Some("pool-2"),
        upstream::native_pool(Some(4), 12, 112, 111),
    );
    index.pass(&client, &site).await.unwrap();
    let requests = upstream.take_requests();
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert!(!requests
        .iter()
        .any(|request| request.path.starts_with("/v1/grin/headers")));
    assert_eq!(
        http.request(&winner_path, "").await.json()["confirmations"],
        2
    );

    let mut reorg = upstream::native_pool(Some(4), 12, 212, 211);
    reorg["grin_canonical_head"] = json!(false);
    upstream.set("/v1/pool", Some("pool-3"), reorg);
    index.pass(&client, &site).await.unwrap();
    assert_eq!(upstream.take_requests().len(), 3);
    assert_eq!(
        http.request(&winner_path, "").await.json()["status"],
        "confirmed"
    );

    upstream.set(
        "/v1/pool",
        Some("pool-4"),
        upstream::native_pool(Some(4), 13, 213, 212),
    );
    let headers_path = "/v1/grin/headers?from=0&to=13";
    upstream.set(
        headers_path,
        None,
        json!({"headers": [
            {"height": 12, "hash": fixture::id(212)},
            {"height": 13, "hash": fixture::id(213)}
        ]}),
    );
    assert!(index.pass(&client, &site).await.is_err());
    upstream.take_requests();
    let pool = http.request("/api/v1/pool", "").await.json();
    assert_eq!(pool["grin_hash"], fixture::id(212));

    upstream.set_headers(0, 13, |height| {
        fixture::id(if height < 11 {
            100 + height
        } else {
            200 + height
        })
    });
    index.pass(&client, &site).await.unwrap();
    let requests = upstream.take_requests();
    assert_eq!(requests.len(), 4, "{requests:?}");
    assert!(requests
        .iter()
        .any(|request| request.path == headers_path && request.status == 200));
    let block = http.request(&winner_path, "").await.json();
    assert_eq!(block["status"], "orphaned");
    assert_eq!(block["confirmations"], 0);
    assert_eq!(block["payouts"][2]["forfeited"], 20);

    let archive = db::reader(&path).unwrap();
    let archive_pool: String = archive
        .query_row("SELECT pool_id FROM archive", [], |row| row.get(0))
        .unwrap();
    assert_eq!(archive_pool, fixture::id(upstream::POOL_ID));

    let last_pool = http.request("/api/v1/pool", "").await;
    upstream.stop().await;
    for _ in 0..3 {
        assert!(index.pass(&client, &site).await.is_err());
    }
    let offline_pool = http.request("/api/v1/pool", "").await;
    assert_eq!(offline_pool.status, 200);
    assert_eq!(offline_pool.body, last_pool.body);
    assert_eq!(offline_pool.get("etag"), last_pool.get("etag"));
    let offline_home = http.request("/", "").await;
    let offline_health = http.request("/api/v1/health", "").await;
    assert!(offline_home
        .body
        .contains("Upstream G2Pool API unreachable"));
    assert_eq!(offline_health.json()["upstream_status"], "stale");
    for reply in [offline_home, offline_health] {
        assert!(!reply.body.contains("127.0.0.1"));
        assert!(!reply.body.contains("Connection refused"));
    }
}
