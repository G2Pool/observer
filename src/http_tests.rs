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

fn assert_site_context(body: &str) {
    let header = masthead(body);
    assert!(header.contains("Alpha &lt;script&gt;alert(&#39;pool&#39;)&lt;/script&gt;"));
    assert!(header.contains("Testnet"));
    assert!(header.contains("<strong>Updated</strong>"));
    assert!(!body.contains("<script"));
}

fn masthead(body: &str) -> &str {
    body.split_once("<header class=\"masthead-box\">")
        .unwrap()
        .1
        .split_once("</header>")
        .unwrap()
        .0
}

fn navigation(body: &str) -> &str {
    body.split_once("<nav aria-label=\"Main\">")
        .unwrap()
        .1
        .split_once("</nav>")
        .unwrap()
        .0
}

#[tokio::test]
async fn hot_routes_serve_the_exact_cached_bytes_and_honor_conditional_requests_without_sql() {
    let dir = TestDir::new();
    let db_path = dir.path().join("does-not-exist.sqlite");
    let site = Arc::new(Site::new(snapshot()).unwrap());
    let http = Server::start(router(db_path.clone(), site.clone())).await;
    let snapshot = site.current();
    let overview = std::str::from_utf8(&snapshot.page(Hot::Home).body).unwrap();
    let common_masthead = masthead(overview).replace(" aria-current=\"page\"", "");

    for (path, route, title) in [
        ("/", Hot::Home, Some("G2Pool Observer")),
        ("/shares", Hot::Shares, Some("Shares - G2Pool Observer")),
        ("/blocks", Hot::Blocks, Some("Blocks - G2Pool Observer")),
        ("/miners", Hot::Miners, Some("Miners - G2Pool Observer")),
        (
            "/diagnostics",
            Hot::Diagnostics,
            Some("Diagnostics - G2Pool Observer"),
        ),
        ("/api", Hot::Api, Some("API - G2Pool Observer")),
        ("/api/v1/health", Hot::Health, None),
        ("/api/v1/pool", Hot::Pool, None),
        ("/api/v1/window", Hot::Window, None),
        ("/api/v1/shares", Hot::ApiShares, None),
        ("/api/v1/blocks", Hot::ApiBlocks, None),
        ("/api/v1/diagnostics", Hot::ApiDiagnostics, None),
    ] {
        let expected = snapshot.page(route);
        let response = http.request(path, "").await;
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(response.body.as_bytes(), expected.body.as_ref());
        assert_eq!(response.get("content-type"), expected.content_type);
        assert_eq!(response.get("cache-control"), "public, max-age=10");
        assert_eq!(response.get("x-content-type-options"), "nosniff");
        if let Some(title) = title {
            assert_eq!(
                response.get("content-security-policy"),
                "default-src 'none'; style-src 'unsafe-inline'"
            );
            assert!(response.body.contains("href=\"/calculator\""));
            let nav = navigation(&response.body);
            assert!(nav.contains(&format!("href=\"{path}\" aria-current=\"page\"")));
            assert_site_context(&response.body);
            assert!(!response.body.contains("<script"));
            assert!(response.body.contains(&format!("<title>{title}</title>")));
            assert_eq!(
                masthead(&response.body).replace(" aria-current=\"page\"", ""),
                common_masthead,
                "{path}"
            );
            if path == "/miners" {
                assert!(response.body.contains("1,234.500000000"));
            }
            if path == "/shares" {
                assert!(response.body.contains("Main Shares"));
                assert!(response.body.contains("Side Shares"));
            }
        }
        let etag = response.get("etag");
        let request = format!("If-None-Match: \"previous\", W/{etag}\r\n");
        let cached = http.request(path, &request).await;
        assert_eq!(cached.status, 304, "{path}");
        assert!(cached.body.is_empty());
        assert_eq!(cached.get("etag"), etag);
        assert_eq!(cached.get("cache-control"), "public, max-age=10");
        assert_eq!(cached.get("x-content-type-options"), "nosniff");
        if title.is_some() {
            assert_eq!(
                cached.get("content-security-policy"),
                response.get("content-security-policy")
            );
        }
    }
    assert!(!db_path.exists());
}

#[tokio::test]
async fn sync_notice_tracks_native_sync_and_pool_recovery() {
    let dir = TestDir::new();
    let site = Arc::new(Site::new(snapshot()).unwrap());
    let http = Server::start(router(dir.path().join("absent.sqlite"), site.clone())).await;

    for (native_syncing, pool_recovering, message) in [
        (true, true, Some("Syncing: Headers &lt;37&gt;")),
        (false, true, Some("Recovering pool state")),
        (false, false, None),
    ] {
        let mut next = snapshot();
        next.health.native_syncing = native_syncing;
        next.health.native_sync_status = "Headers <37>".into();
        next.health.pool_recovering = pool_recovering;
        site.publish(next).unwrap();

        let response = http.request("/", "").await;
        assert_eq!(response.status, 200);
        let after_header = response
            .body
            .split_once("</header>")
            .unwrap()
            .1
            .trim_start();
        match message {
            Some(message) => {
                assert!(after_header
                    .starts_with(&format!("<div class=\"notice warn\">{message}</div>")))
            }
            None => assert!(after_header.starts_with("<main>")),
        }
    }
}

#[test]
fn pool_identity_handles_missing_name_and_network() {
    for (name, network, expected_pool, expected_network) in [
        (
            "Alpha",
            "",
            "<strong>Pool</strong>Alpha",
            "<strong>Network</strong>-",
        ),
        (
            "",
            "mainnet",
            "<strong>Pool</strong>-",
            "<strong>Network</strong>Mainnet",
        ),
        (
            "",
            "testnet",
            "<strong>Pool</strong>-",
            "<span class=\"net-nonmain\">Testnet</span>",
        ),
    ] {
        let mut snap = snapshot();
        snap.pool.name = name.into();
        snap.pool.network = network.into();
        snap.health.last_poll_at = None;
        let context = html::Context::new(&snap.pool, &snap.health);
        let body = html::error(&context, 404, "Not found");
        let header = masthead(&body);
        assert!(header.contains(expected_pool));
        assert!(header.contains(expected_network));
        assert!(header.contains("<strong>Updated</strong>-"));
    }
}

#[tokio::test]
async fn stale_notice_reports_the_last_success_or_that_no_poll_succeeded() {
    let dir = TestDir::new();
    let mut stale = snapshot();
    stale.health.upstream_status = "stale".into();
    stale.health.consecutive_failures = 3;
    stale.health.native_syncing = true;
    stale.health.native_sync_status = "Sync status".into();
    stale.diagnostics.update_health(&stale.health);
    let site = Arc::new(Site::new(stale.clone()).unwrap());
    let http = Server::start(router(dir.path().join("absent.sqlite"), site.clone())).await;
    let response = http.request("/", "").await;
    assert_eq!(response.status, 200);
    assert!(response.body.contains("<div class=\"notice danger\">Upstream G2Pool API unreachable (last successful poll: 2023-11-14 22:45:00 UTC). Showing archived data."));
    assert!(!response.body.contains("<div class=\"notice warn\">"));
    assert!(response.body.contains("Recent Shares"));
    let health = http.request("/api/v1/health", "").await.json();
    assert_eq!(health["upstream_status"], "stale");
    assert_eq!(health["last_poll_at"], 1_700_001_900);
    assert_eq!(health["consecutive_failures"], 3);

    stale.health.last_poll_at = None;
    stale.diagnostics.update_health(&stale.health);
    site.publish(stale).unwrap();
    assert!(http
        .request("/", "")
        .await
        .body
        .contains("No successful poll yet."));
}

#[tokio::test]
async fn diagnostics_serves_empty_and_populated_charts_and_json() {
    let dir = TestDir::new();
    let site = Arc::new(Site::new(Snapshot::default()).unwrap());
    let http = Server::start(router(dir.path().join("absent.sqlite"), site.clone())).await;
    let empty = http.request("/diagnostics", "").await;
    assert_eq!(empty.status, 200);
    assert!(empty.body.contains("Not enough samples to plot."));
    assert!(empty.body.contains("Not enough block efforts to plot."));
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
    for content in [
        "Node &amp; Liveness",
        "Current Round Complete",
        "24h Forfeited GRIN",
        "<span class=\"stamp warn\">0 / 8</span>",
        "<title>Pool GPS (24h)</title>",
        "7d min / avg / max: 100.00 / 105.00 / 110.00",
        "<title>Peers &amp; Anchor Lag (24h)</title>",
        "Max anchor lag: 4",
        "<title>Share Difficulty &amp; Uncle Rate (24h)</title>",
        "24h uncle rate avg / max: 3.0% / 4.0%",
        "<title>Block Effort (Last 30 Confirmed)</title>",
        "<title>Expected effort: 100%</title>",
        "<title>Block #13: 215.0%</title>",
    ] {
        assert!(result.body.contains(content), "missing {content}");
    }
    assert!(result
        .body
        .contains(&format!("href=\"/block/{}\"", fixture::id(0xabe))));
    assert!(!result.body.contains("Not enough samples to plot."));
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
    let account = "Invalid account (expected 66 hex chars)";
    let share = "Invalid share ID (expected 64 hex chars)";
    let block = "Invalid block ID (expected 64 hex chars or height)";
    let query = "Invalid query (expected account, hash, or height)";
    let gps = "Invalid GPS (expected 0.001 to 1,000,000)";
    for (path, message) in [
        ("/miner/short", account),
        ("/share/%3Cscript%3E", share),
        ("/share/%FF", share),
        ("/block/-1", block),
        ("/api/v1/miner/no", account),
        ("/api/v1/share/00", share),
        ("/api/v1/share/%FF", share),
        ("/api/v1/block/18446744073709551616", block),
        ("/search?q=%3Cscript%3E", query),
        ("/search", query),
        ("/calculator?gps=NaN", gps),
        ("/calculator?gps=-17", gps),
        ("/calculator?gps=0.00099", gps),
        ("/calculator?gps=1000000.01", gps),
    ] {
        let response = http.request(path, "").await;
        assert_eq!(response.status, 400, "{path}");
        assert_eq!(response.get("x-content-type-options"), "nosniff");
        assert!(!response.body.contains("<script"));
        if path.starts_with("/api/v1/") {
            assert_eq!(response.get("content-type"), "application/json");
            assert_eq!(response.json(), serde_json::json!({ "error": message }));
        } else {
            assert_site_context(&response.body);
            assert!(response.body.contains(&format!(
                "<section class=\"notice danger\"><h1>Error 400</h1><p>{message}</p>"
            )));
        }
    }
    let response = http.request("/start", "").await;
    assert_eq!(response.status, 404);
    assert!(response.headers.contains_key("content-security-policy"));
    assert_site_context(&response.body);
    assert!(response
        .body
        .contains("<section class=\"notice danger\"><h1>Error 404</h1>"));
    assert!(response.body.contains("<p>Not found</p>"));
    assert!(!response.body.contains("href=\"/start\""));

    let response = http.request("/api/v1/unknown/route", "").await;
    assert_eq!(response.status, 404);
    assert_eq!(response.get("content-type"), "application/json");
    assert_eq!(response.json(), json!({"error": "Not found"}));

    let response = http
        .request(&format!("/share/{}", fixture::id(42)), "")
        .await;
    assert_eq!(response.status, 503);
    assert_site_context(&response.body);
    assert!(response
        .body
        .contains("<section class=\"notice danger\"><h1>Error 503</h1>"));
    assert!(!db_path.exists());
}

fn block_history(body: &str) -> &str {
    body.split_once("<span class=\"history\">")
        .unwrap()
        .1
        .split_once("</span>")
        .unwrap()
        .0
}

#[tokio::test]
async fn block_history_is_limited_and_omitted_when_empty() {
    let dir = TestDir::new();
    let mut populated = snapshot();
    populated.blocks = (1..=35)
        .rev()
        .map(|height| fixture::block(height, height, None))
        .collect();
    let site = Arc::new(Site::new(populated).unwrap());
    let http = Server::start(router(dir.path().join("absent.sqlite"), site.clone())).await;

    for (path, limit, last) in [("/", 20, 16), ("/blocks", 30, 6)] {
        let response = http.request(path, "").await;
        assert_eq!(response.status, 200);
        let history = block_history(&response.body);
        assert_eq!(history.matches("<a ").count(), limit);
        assert!(history.contains(&format!("/block/{}\"", fixture::id(last))));
        assert!(!history.contains(&format!("/block/{}\"", fixture::id(last - 1))));
    }

    site.publish(Snapshot::default()).unwrap();
    for path in ["/", "/blocks"] {
        let empty = http.request(path, "").await;
        assert_eq!(empty.status, 200);
        assert!(!empty.body.contains("class=\"history\""));
        assert!(empty.body.contains("<p class=\"empty\">None</p>"));
        if path == "/" {
            assert!(empty
                .body
                .contains("<th scope=\"row\">Block History</th><td>-</td>"));
            assert!(empty
                .body
                .contains("<th scope=\"row\">Effort (10/50/All)</th><td>-</td>"));
        }
    }
    let unavailable = http.request("/miners", "").await;
    assert_eq!(unavailable.status, 200);
    assert!(unavailable
        .body
        .contains("<p class=\"empty\">Unavailable</p>"));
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
    winning.finder_value = 60_000_000_000;
    winning.is_block = true;
    db::insert_share(&tx, &winning).unwrap();
    db::insert_share(&tx, &fixture::share(0xdef, Some(0xabc), 44)).unwrap();
    db::select_main(&tx, None, std::slice::from_ref(&winning.work_id)).unwrap();
    let mut block = fixture::block(0xabc, 11, Some(64.0));
    block.status = db::BlockStatus::Pending;
    db::insert_block(&tx, &block).unwrap();
    db::record_payouts(
        &tx,
        &block.work_id,
        0,
        winning.finder_value,
        1,
        &[
            db::Payout {
                work_id: block.work_id.clone(),
                row_index: 0,
                account: block.finder_account.clone(),
                payable: winning.finder_value,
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
    assert!(response.body.contains("<h2>Share #0</h2>"));
    assert!(response
        .body
        .contains("href=\"/shares\" aria-current=\"page\""));
    assert!(response.body.contains("class=\"kv\""));
    assert!(response.body.contains(">Block</a>"));
    assert!(response.body.contains(&format!("<td>{work_id}</td>")));
    for label in ["Anchor Height", "Anchor Hash", "Finder Reward (GRIN)"] {
        assert!(response
            .body
            .contains(&format!("<th scope=\"row\">{label}</th>")));
    }
    assert!(response
        .body
        .contains("<th scope=\"row\">Share Difficulty</th><td>1,234</td>"));
    assert!(response
        .body
        .contains("<th scope=\"row\">Grin Difficulty</th><td>56,789</td>"));
    let missing = http
        .request(&format!("/share/{}", fixture::id(42)), "")
        .await;
    assert_eq!(missing.status, 404);
    assert_site_context(&missing.body);
    assert!(missing.body.contains("<p>Not found</p>"));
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
    assert!(response.body.contains("<h2>Block #11</h2>"));
    assert!(response
        .body
        .contains("<title>Block #11 - G2Pool Observer</title>"));
    for label in ["Grin Hash", "Total Reward (GRIN)"] {
        assert!(response
            .body
            .contains(&format!("<th scope=\"row\">{label}</th>")));
    }
    assert!(response
        .body
        .contains("href=\"/blocks\" aria-current=\"page\""));
    assert!(response.body.contains("PPLNS Payouts"));
    assert!(response.body.contains("class=\"stamp warn\">Pending"));
    assert!(response.body.contains("class=\"num\">Forfeited (GRIN)"));
    assert!(response.body.contains("class=\"stamp warn\">0.000000500"));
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
    let miner = http.request(&format!("/miner/{account}"), "").await.body;
    assert!(miner.contains("href=\"/miners\" aria-current=\"page\""));
    assert_site_context(&miner);
    assert!(miner.contains(&format!("<pre class=\"key\">{account}</pre>")));
    for detail in [
        "Window Status",
        "1,234.500000000",
        "6.00%",
        "Coupon Forfeitures",
        "invalid owner authorization",
        "Block #11 (pending): invalid range proof",
        "class=\"stamp warn\">Pending",
        "<h2>Recent Shares</h2>",
        "<h2>Historical Payouts</h2>",
        "Time (UTC)",
        "11-15 05:51:20 UTC</time>",
        "11-16 20:01:20 UTC</time>",
    ] {
        assert!(miner.contains(detail), "missing {detail}");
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
    let network_facts = [
        "<th scope=\"row\">Grin Difficulty</th><td>42,000</td>",
        "<th scope=\"row\">Pool Hashrate</th><td>100.00 GPS</td>",
        "<th scope=\"row\">Block Subsidy</th><td>60.00 GRIN</td>",
    ];
    let initial = http.request("/calculator", "").await;
    assert_eq!(initial.status, 200);
    assert!(initial.body.contains("<h2>Current Network</h2>"));
    for fact in network_facts {
        assert!(initial.body.contains(fact));
    }
    assert!(initial
        .body
        .contains("<label for=\"gps\">Hashrate (GPS)</label>"));
    assert!(!initial.body.contains("<div class=\"stats stats-3\">"));
    let response = http.request("/calculator?gps=10", "").await;
    assert_eq!(response.status, 200);
    assert!(response.body.contains("42.00 s"));
    assert!(response.body.contains("30.00"));
    assert!(response.body.contains("864.00 GRIN"));
    assert!(response.body.contains("method=\"get\""));
    assert!(response
        .body
        .contains("href=\"/calculator\" aria-current=\"page\""));
    let (before_results, results) = response
        .body
        .split_once("<div class=\"stats stats-3\">")
        .unwrap();
    for label in ["Share Interval", "Shares / Window", "Daily Reward"] {
        assert!(results.contains(&format!("<span>{label}</span>")));
    }
    let current_network = before_results
        .split_once("<h2>Current Network</h2>")
        .unwrap()
        .1;
    for fact in network_facts {
        assert!(current_network.contains(fact));
    }
    let large = http.request("/calculator?gps=200", "").await;
    assert_eq!(large.status, 200);
    assert!(large.body.contains("2.10 s"));
    assert!(large.body.contains("300.00"));
    assert!(large.body.contains("17,280.00 GRIN"));
    for input in ["0.001", "1000000"] {
        let result = http.request(&format!("/calculator?gps={input}"), "").await;
        assert_eq!(result.status, 200);
        assert!(result.body.contains(&format!("value=\"{input}\"")));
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
    let payout_path = format!("/v1/block/{}/payouts", winner.work_id);
    upstream.set(
        &payout_path,
        None,
        json!({
            "work_id": winner.work_id, "fees": 13, "total_reward": 60_000_000_013u64,
            "winners_count": 2, "payouts": [
                {"row_index": 0, "account": finder, "payable": winner.finder_value, "forfeited": 0,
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
    assert_eq!(block["payouts"][0]["payable"], winner.finder_value);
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
