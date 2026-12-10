use super::*;
use crate::test_support::{self as fixture, pool_api_mock as upstream};
use serde_json::json;
use std::path::Path;

#[tokio::test]
async fn index_switches_branches_using_archived_shares_after_upstream_pruning() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    upstream.set("/v1/pool", Some("pool-1"), upstream::pool(Some(4)));
    let mut uncle = fixture::share(3, Some(1), 5);
    uncle.timestamp -= 10;
    let mut old_tip = fixture::share(4, Some(2), 20);
    old_tip.uncles.push(uncle.work_id.clone());
    let mut root = fixture::share(1, None, 10);
    root.is_block = true;
    let raw = [root, fixture::share(2, Some(1), 15), uncle, old_tip];
    for share in &raw {
        upstream.set_share(share, 300);
    }
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();

    let main = db::recent_shares(&index.archive, true).unwrap();
    assert_eq!(
        main.iter().map(|share| share.height).collect::<Vec<_>>(),
        [2, 1, 0]
    );
    assert_eq!(main[0].segment.work, 40.0);
    assert_eq!(
        db::recent_shares(&index.archive, false).unwrap()[0].work_id,
        fixture::id(3)
    );

    for share in &raw {
        upstream.remove(&format!("/v1/share/{}", share.work_id));
    }
    upstream.take_requests();
    let tip = fixture::share(5, Some(3), 25);
    upstream.set_share(&tip, 301);
    upstream.set("/v1/pool", Some("pool-2"), upstream::pool(Some(5)));
    index.pass(&client, &site).await.unwrap();

    let requests = upstream.take_requests();
    let share_paths: Vec<_> = requests
        .iter()
        .filter(|request| request.path.starts_with("/v1/share/"))
        .map(|request| request.path.as_str())
        .collect();
    assert_eq!(share_paths, [format!("/v1/share/{}", tip.work_id)]);
    let main = db::recent_shares(&index.archive, true).unwrap();
    assert_eq!(
        main.iter().map(|share| &share.work_id).collect::<Vec<_>>(),
        [&fixture::id(5), &fixture::id(3), &fixture::id(1)]
    );
    assert_eq!(main[0].segment.work, 30.0);
    assert!(
        !db::share(&index.archive, &fixture::id(2))
            .unwrap()
            .unwrap()
            .is_main
    );
    assert!(
        !db::share(&index.archive, &fixture::id(4))
            .unwrap()
            .unwrap()
            .is_main
    );

    upstream.set("/v1/pool", Some("pool-3"), upstream::pool(Some(1)));
    index.pass(&client, &site).await.unwrap();
    assert_eq!(db::recent_shares(&index.archive, true).unwrap().len(), 1);
    assert!(!upstream
        .take_requests()
        .iter()
        .any(|request| request.path.starts_with("/v1/share/")));
}

#[tokio::test]
async fn a_pruned_prefix_makes_the_first_round_incomplete_until_a_winner() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    upstream.set("/v1/pool", Some("pool-1"), upstream::pool(Some(3)));
    upstream.set_headers(0, 11, |height| {
        fixture::id(if height == 11 { 300 } else { height })
    });
    let mut first = fixture::share(2, Some(1), 25);
    first.is_block = true;
    upstream.set_share(&first, 300);
    upstream.set_share(&fixture::share(3, Some(2), 50), 301);
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();

    let pruned = format!("/v1/share/{}", fixture::id(1));
    assert!(upstream
        .take_requests()
        .iter()
        .any(|request| request.path == pruned && request.status == 404));
    let main = db::recent_shares(&index.archive, true).unwrap();
    assert_eq!(main[1].height, 0);
    assert!(!main[1].segment.complete);
    assert!(main[0].segment.complete);
    assert_eq!(
        db::recent_blocks(&index.archive).unwrap()[0].effort_pct,
        None
    );
    assert_eq!(
        site.current().snapshot.diagnostics.current_round_complete,
        Some(false)
    );

    upstream.set(
        "/v1/pool",
        Some("verified"),
        upstream::native_pool(Some(3), 11, 300, 10),
    );
    index.pass(&client, &site).await.unwrap();
    assert_eq!(site.current().snapshot.pool.effort.current_pct, Some(50.0));
    assert_eq!(
        site.current().snapshot.diagnostics.current_round_complete,
        Some(true)
    );
}

#[tokio::test]
async fn native_verification_and_reorg_move_round_boundaries() {
    use db::BlockStatus::{Confirmed, Orphaned, Pending};

    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let mut first = fixture::share(1, None, 16);
    let regular = fixture::share(2, Some(1), 32);
    let mut middle = fixture::share(3, Some(2), 16);
    let mut later = fixture::share(4, Some(3), 16);
    let mut last = fixture::share(5, Some(4), 16);
    let tip = fixture::share(6, Some(5), 32);
    let uncle = fixture::share(7, Some(3), 8);
    for (share, height) in [(&mut first, 11), (&mut middle, 12), (&mut last, 13)] {
        share.is_block = true;
        share.anchor_height = height - 1;
    }
    later.uncles.push(uncle.work_id.clone());
    for (mut share, difficulty, hash) in [
        (first, 64, 111),
        (regular, 64, 112),
        (middle, 64, 112),
        (later, 32, 113),
        (last, 64, 113),
        (tip, 128, 114),
        (uncle, 32, 113),
    ] {
        share.grin_difficulty = difficulty;
        upstream.set_share(&share, hash);
    }

    let mut index = Indexer::new(db::open(Path::new(":memory:")).unwrap());
    let site = Site::new(Snapshot::default()).unwrap();
    let block = |index: &Indexer, id| {
        db::block(&index.archive, &db::BlockId::Hash(fixture::id(id)))
            .unwrap()
            .unwrap()
    };
    let current = || {
        let snapshot = site.current();
        let effort = &snapshot.snapshot.pool.effort;
        (effort.current_work, effort.current_pct)
    };

    upstream.set("/v1/pool", Some("unverified"), upstream::pool(Some(6)));
    index.pass(&client, &site).await.unwrap();
    for id in [1, 3, 5] {
        let block = block(&index, id);
        assert_eq!((block.status, block.confirmations), (Pending, 0));
    }
    assert_eq!(current(), (Some(136.0), Some(225.0)));

    upstream.set_headers(0, 11, |height| fixture::id(height + 100));
    upstream.set(
        "/v1/pool",
        Some("head-11"),
        upstream::native_pool(Some(6), 11, 111, 110),
    );
    index.pass(&client, &site).await.unwrap();
    assert_eq!(block(&index, 1).status, Confirmed);
    assert_eq!(block(&index, 3).status, Pending);
    assert_eq!(current(), (Some(120.0), Some(200.0)));

    upstream.set_headers(0, 13, |height| {
        fixture::id(if height == 12 { 212 } else { height + 100 })
    });
    upstream.set(
        "/v1/pool",
        Some("head-13"),
        upstream::native_pool(Some(6), 13, 113, 212),
    );
    index.pass(&client, &site).await.unwrap();
    assert_eq!(block(&index, 3).status, Orphaned);
    let last = block(&index, 5);
    assert_eq!(
        (last.status, last.confirmations, last.effort_pct),
        (Confirmed, 1, Some(175.0))
    );
    assert_eq!(site.current().snapshot.pool.effort.avg_all_pct, Some(100.0));
    assert_eq!(current(), (Some(32.0), Some(25.0)));

    let mut pool = upstream::native_pool(Some(5), 13, 113, 212);
    pool["grin_difficulty"] = json!(null);
    upstream.set("/v1/pool", Some("winner-tip"), pool);
    index.pass(&client, &site).await.unwrap();
    assert_eq!(current(), (Some(0.0), Some(0.0)));

    let mut replacement = fixture::share(8, Some(6), 32);
    replacement.is_block = true;
    replacement.anchor_height = 12;
    replacement.grin_difficulty = 128;
    upstream.set_share(&replacement, 213);
    upstream.set_headers(0, 13, |height| {
        fixture::id(if height == 13 { 213 } else { height + 100 })
    });
    upstream.set(
        "/v1/pool",
        Some("fork-13"),
        upstream::native_pool(Some(8), 13, 213, 112),
    );
    index.pass(&client, &site).await.unwrap();
    let middle = block(&index, 3);
    assert_eq!(
        (middle.status, middle.confirmations, middle.effort_pct),
        (Confirmed, 2, Some(75.0))
    );
    let last = block(&index, 5);
    assert_eq!(
        (last.status, last.confirmations, last.effort_pct),
        (Orphaned, 0, Some(100.0))
    );
    let replacement = block(&index, 8);
    assert_eq!(
        (replacement.status, replacement.effort_pct),
        (Confirmed, Some(150.0))
    );
    assert_eq!(
        site.current().snapshot.pool.effort.avg_all_pct,
        Some(250.0 / 3.0)
    );
}

#[tokio::test]
async fn zero_native_difficulty_hides_effort_and_missing_uncles_hide_work() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let mut uncle = fixture::share(1, None, 20);
    uncle.grin_difficulty = 0;
    let mut tip = fixture::share(2, None, 40);
    tip.uncles.push(uncle.work_id.clone());
    upstream.set_share(&uncle, 300);
    upstream.set_share(&tip, 301);
    upstream.set("/v1/pool", Some("known-uncle"), upstream::pool(Some(2)));
    let mut index = Indexer::new(db::open(Path::new(":memory:")).unwrap());
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();
    assert_eq!(site.current().snapshot.pool.effort.current_work, Some(60.0));
    assert_eq!(site.current().snapshot.pool.effort.current_pct, None);

    tip.work_id = fixture::id(3);
    tip.uncles = vec![fixture::id(99)];
    upstream.set_share(&tip, 302);
    upstream.set("/v1/pool", Some("missing-uncle"), upstream::pool(Some(3)));
    index.pass(&client, &site).await.unwrap();
    assert_eq!(site.current().snapshot.pool.effort.current_work, None);
    assert_eq!(site.current().snapshot.pool.effort.current_pct, None);
}

#[tokio::test]
async fn a_failed_index_transaction_preserves_the_previous_selection() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let old = fixture::share(1, None, 1);
    upstream.set_share(&old, 300);
    upstream.set("/v1/pool", Some("pool-1"), upstream::pool(Some(1)));
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();

    let mut root = fixture::share(2, None, 3);
    root.is_block = true;
    let replacement = fixture::share(3, Some(2), 2);
    upstream.set_share(&root, 301);
    upstream.set_share(&replacement, 302);
    upstream.set("/v1/pool", Some("pool-2"), upstream::pool(Some(3)));
    index
        .archive
        .execute_batch(&format!(
            "CREATE TEMP TRIGGER reject_tip BEFORE INSERT ON shares
         WHEN NEW.work_id = '{}' BEGIN SELECT RAISE(ABORT, 'test insert failure'); END;",
            replacement.work_id
        ))
        .unwrap();

    assert!(index.pass(&client, &site).await.is_err());
    assert!(db::share(&index.archive, &root.work_id).unwrap().is_none());
    assert!(db::recent_blocks(&index.archive).unwrap().is_empty());
    assert_eq!(
        db::recent_shares(&index.archive, true).unwrap()[0].work_id,
        old.work_id
    );
    assert_eq!(
        site.current().snapshot.pool.tip_id.as_deref(),
        Some(old.work_id.as_str())
    );

    index
        .archive
        .execute_batch("DROP TRIGGER reject_tip")
        .unwrap();
    index.pass(&client, &site).await.unwrap();
    assert_eq!(
        db::recent_shares(&index.archive, true).unwrap()[0].work_id,
        replacement.work_id
    );
    assert_eq!(
        db::recent_blocks(&index.archive).unwrap()[0].work_id,
        root.work_id
    );
}

#[tokio::test]
async fn a_missing_pool_tip_selects_root_only_with_a_ready_empty_window() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let tip = fixture::share(1, None, 10);
    upstream.set_share(&tip, 300);
    upstream.set("/v1/pool", Some("pool-1"), upstream::pool(Some(1)));
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();

    upstream.set("/v1/pool", Some("pool-2"), upstream::pool(None));
    for (recovering, available, receipts, remains_main) in [
        (false, true, 4, true), // The window has already recovered.
        (true, true, 0, true),
        (false, false, 0, true),
        (false, true, 0, false),
    ] {
        let mut health = upstream::health();
        health["pool_recovering"] = json!(recovering);
        upstream.set("/v1/health", None, health);
        let mut window = upstream::window();
        window["available"] = json!(available);
        window["receipts"] = json!(receipts);
        upstream.set("/v1/window", None, window);
        index.pass(&client, &site).await.unwrap();
        let archived = db::share(&index.archive, &tip.work_id).unwrap().unwrap();
        assert_eq!(archived.is_main, remains_main);
    }
}

#[tokio::test]
async fn an_archived_parent_cycle_preserves_the_previous_selection() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let mut tip = fixture::share(1, None, 10);
    let side = fixture::share(2, None, 5);
    tip.uncles.push(side.work_id.clone());
    upstream.set_share(&tip, 300);
    upstream.set_share(&side, 300);
    upstream.set("/v1/pool", Some("pool-1"), upstream::pool(Some(1)));
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();
    index
        .archive
        .execute(
            "UPDATE shares SET parent_id = work_id WHERE work_id = ?1",
            [&side.work_id],
        )
        .unwrap();

    upstream.set("/v1/pool", Some("pool-2"), upstream::pool(Some(2)));
    let err = index.pass(&client, &site).await.unwrap_err();
    assert!(err
        .to_string()
        .contains("archived share ancestry contains a cycle"));
    let main = db::recent_shares(&index.archive, true).unwrap();
    assert_eq!(main.len(), 1);
    assert_eq!(main[0].work_id, tip.work_id);
}

#[tokio::test]
async fn unavailable_or_invalid_payouts_remain_eligible_for_retry() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let mut winner = fixture::share(1, None, 10);
    winner.is_block = true;
    upstream.set_share(&winner, 111);
    upstream.set(
        "/v1/pool",
        Some("pool-1"),
        upstream::native_pool(Some(1), 11, 111, 110),
    );
    upstream.set_headers(0, 11, |height| fixture::id(100 + height));
    let payout_path = format!("/v1/block/{}/payouts", winner.work_id);
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();
    assert!(upstream
        .take_requests()
        .iter()
        .any(|request| request.path == payout_path && request.status == 404));

    index.pass(&client, &site).await.unwrap();
    assert!(!upstream
        .take_requests()
        .iter()
        .any(|request| request.path == payout_path));
    assert_eq!(
        db::recent_blocks(&index.archive).unwrap()[0].winners_count,
        None
    );

    let payout = json!({
        "work_id": winner.work_id, "fees": 0, "total_reward": 60_000_000_000u64,
        "winners_count": 2, "payouts": [
            {"row_index": 0, "account": winner.account, "payable": winner.finder_value,
             "forfeited": 0, "verdict_code": 0, "verdict_reason": "finder reward"},
            {"row_index": 1, "account": fixture::account(123), "payable": 1_000_000_000,
             "forfeited": 0, "verdict_code": 0, "verdict_reason": "payable"},
            {"row_index": 2, "account": fixture::account(456), "payable": 0,
             "forfeited": 100, "verdict_code": 5, "verdict_reason": "forfeited"}
        ]
    });
    for (pointer, invalid) in [
        ("/payouts", json!([])),
        ("/payouts/1/row_index", json!(3)),
        ("/payouts/0/account", json!(fixture::account(789))),
        ("/payouts/0/payable", json!(0)),
        ("/payouts/1/forfeited", json!(1)),
        ("/payouts/2/payable", json!(1)),
        ("/payouts/1/payable", json!(0)),
        ("/payouts/1/payable", json!(u64::MAX)),
        ("/winners_count", json!(3)),
    ] {
        let mut malformed = payout.clone();
        *malformed.pointer_mut(pointer).unwrap() = invalid;
        upstream.set(&payout_path, None, malformed);
        assert!(
            !index
                .record_block_payout(&client, &winner.work_id, 60_000_000_000)
                .await
                .unwrap(),
            "accepted malformed {pointer}"
        );
    }
    let detail = db::block_detail(&index.archive, &db::BlockId::Height(11))
        .unwrap()
        .unwrap();
    assert!(detail.payouts.is_empty());
    assert_eq!(detail.block.winners_count, None);

    // Make the deferred block eligible again without delaying the test.
    index
        .archive
        .execute("UPDATE blocks SET payout_checked_at = 1", [])
        .unwrap();
    upstream.take_requests();
    upstream.set(&payout_path, None, payout);
    index.pass(&client, &site).await.unwrap();
    assert!(upstream
        .take_requests()
        .iter()
        .any(|request| request.path == payout_path && request.status == 200));
    assert_eq!(
        db::recent_blocks(&index.archive).unwrap()[0].winners_count,
        Some(2)
    );
}

#[tokio::test]
async fn payout_errors_leave_the_tip_visible_and_other_payouts_progress() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    upstream.set(
        "/v1/pool",
        Some("pool-1"),
        upstream::native_pool(Some(3), 13, 113, 112),
    );
    upstream.set_headers(0, 13, |height| fixture::id(100 + height));
    for id in 1..=3 {
        let mut winner = fixture::share(id, (id > 1).then_some(id - 1), 10);
        winner.is_block = true;
        winner.anchor_height = 9 + id;
        upstream.set_share(&winner, 110 + id);
        let row = json!({"row_index": 0, "account": winner.account, "payable": winner.finder_value,
            "forfeited": 0, "verdict_code": 0, "verdict_reason": "finder reward"});
        let payouts = match id {
            1 => json!([row, {
                "row_index": 1, "account": winner.account, "payable": 1_000_000_000,
                "forfeited": 0, "verdict_code": 0, "verdict_reason": "payable"
            }]),
            2 => json!([row, row]),
            _ => json!(null),
        };
        upstream.set(
            &format!("/v1/block/{}/payouts", winner.work_id),
            None,
            json!({"work_id": winner.work_id, "fees": 0, "total_reward": 60_000_000_000u64,
                "winners_count": 1, "payouts": payouts}),
        );
    }

    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();
    assert_eq!(site.current().snapshot.pool.tip_id, Some(fixture::id(3)));
    for _ in 0..2 {
        index.pass(&client, &site).await.unwrap();
    }
    let current = site.current();
    let blocks: serde_json::Value =
        serde_json::from_slice(&current.page(crate::cache::Hot::ApiBlocks).body).unwrap();
    assert_eq!(blocks[2]["winners_count"], 1);
    let duplicate = db::block_detail(&index.archive, &db::BlockId::Height(12))
        .unwrap()
        .unwrap();
    assert!(duplicate.payouts.is_empty());
    assert_eq!(duplicate.block.winners_count, None);
}

#[tokio::test]
async fn high_native_startup_fetches_the_recent_window_and_only_archived_older_heights() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let height = 100_000;
    let recent_from = height - MATURITY_RECHECK;
    upstream.set(
        "/v1/pool",
        Some("pool-1"),
        upstream::native_pool(None, height, height, height - 1),
    );
    upstream.set_headers(recent_from, height, fixture::id);
    upstream.set_headers(500, 500, fixture::id);
    upstream.set_headers(height, height, fixture::id);

    for with_block in [false, true] {
        let mut conn = db::open(Path::new(":memory:")).unwrap();
        let mut expected = vec![format!("/v1/grin/headers?from={recent_from}&to={height}")];
        if with_block {
            let mut block = fixture::block(1, 500, None);
            block.grin_hash = fixture::id(500);
            block.winners_count = Some(1);
            let tx = conn.transaction().unwrap();
            db::insert_share(&tx, &fixture::share(1, None, 10)).unwrap();
            db::insert_block(&tx, &block).unwrap();
            tx.commit().unwrap();
            expected.push("/v1/grin/headers?from=500&to=500".into());
            expected.push(format!("/v1/grin/headers?from={height}&to={height}"));
        }
        let mut index = Indexer::new(conn);
        let site = Site::new(Snapshot::default()).unwrap();
        index.pass(&client, &site).await.unwrap();
        assert_eq!(header_requests(&upstream), expected);
        assert_eq!(index.canonical.len(), MATURITY_RECHECK as usize + 1);
        assert_eq!(index.canonical.first().unwrap().height, recent_from);
        assert!(header_hash(&index.canonical, 500).is_none());
        let blocks = db::recent_blocks(&index.archive).unwrap();
        if with_block {
            assert_eq!(blocks[0].status, db::BlockStatus::Confirmed);
            assert_eq!(blocks[0].confirmations, height - 500 + 1);
        } else {
            assert!(blocks.is_empty());
        }
    }
}

#[tokio::test]
async fn newly_discovered_older_winners_get_targeted_lookups_on_extension_and_unchanged_head() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let height = 100_000;
    let recent_from = height - MATURITY_RECHECK;
    upstream.set(
        "/v1/pool",
        Some("pool-1"),
        upstream::native_pool(None, height, height, height - 1),
    );
    upstream.set_headers(recent_from, height, fixture::id);
    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();
    upstream.take_requests();

    for (id, parent, block_height) in [(1, None, 500), (2, Some(1), 501), (3, Some(2), 700)] {
        let mut winner = fixture::share(id, parent, 10);
        winner.is_block = true;
        winner.anchor_height = block_height - 1;
        upstream.set_share(&winner, block_height);
    }
    upstream.set_headers(500, 501, fixture::id);
    let height = height + 1;
    upstream.set_headers(height, height, fixture::id);
    upstream.set(
        "/v1/grin/headers?from=700&to=700",
        None,
        json!({"headers": []}),
    );
    upstream.set(
        "/v1/pool",
        Some("pool-2"),
        upstream::native_pool(Some(2), height, height, height - 1),
    );
    index.pass(&client, &site).await.unwrap();
    assert_eq!(
        header_requests(&upstream),
        [
            "/v1/grin/headers?from=500&to=501".into(),
            format!("/v1/grin/headers?from={height}&to={height}"),
        ]
    );

    upstream.set(
        "/v1/pool",
        Some("pool-3"),
        upstream::native_pool(Some(3), height, height, height - 1),
    );
    assert!(index.pass(&client, &site).await.is_err());
    let older_header = "/v1/grin/headers?from=700&to=700";
    assert_eq!(header_requests(&upstream), [older_header]);
    assert_eq!(site.current().snapshot.pool.tip_id, Some(fixture::id(2)));
    assert_eq!(db::recent_blocks(&index.archive).unwrap().len(), 2);

    upstream.set_headers(700, 700, fixture::id);
    index.pass(&client, &site).await.unwrap();
    assert_eq!(header_requests(&upstream), [older_header]);
    assert_eq!(index.canonical.first().unwrap().height, recent_from + 1);
    assert_eq!(index.canonical.len(), MATURITY_RECHECK as usize + 1);
    let blocks = db::recent_blocks(&index.archive).unwrap();
    assert_eq!(blocks.len(), 3);
    for block in blocks {
        assert_eq!(block.status, db::BlockStatus::Confirmed);
        assert_eq!(block.confirmations, height - block.grin_height + 1);
    }
}

fn header_requests(upstream: &upstream::MockPool) -> Vec<String> {
    upstream
        .take_requests()
        .into_iter()
        .filter(|request| request.path.starts_with("/v1/grin/headers"))
        .map(|request| request.path)
        .collect()
}

#[tokio::test]
async fn deep_native_reorg_rechecks_blocks_below_the_maturity_window() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let mut winner = fixture::share(1, None, 10);
    winner.is_block = true;
    upstream.set_share(&winner, 111);
    upstream.set(
        "/v1/pool",
        Some("pool-1"),
        upstream::native_pool(Some(1), 2002, 2102, 2101),
    );
    upstream.set_headers(562, 2002, |height| fixture::id(100 + height));
    upstream.set_headers(11, 11, |height| fixture::id(100 + height));
    upstream.set_headers(2002, 2002, |height| fixture::id(100 + height));

    let conn = db::open(Path::new(":memory:")).unwrap();
    let mut index = Indexer::new(conn);
    let site = Site::new(Snapshot::default()).unwrap();
    index.pass(&client, &site).await.unwrap();
    let expected = [
        "/v1/grin/headers?from=562&to=2002",
        "/v1/grin/headers?from=11&to=11",
        "/v1/grin/headers?from=2002&to=2002",
    ];
    assert_eq!(header_requests(&upstream), expected);
    let block = &db::recent_blocks(&index.archive).unwrap()[0];
    assert_eq!(block.status, db::BlockStatus::Confirmed);
    assert_eq!(block.confirmations, 1992);

    let fork = |height| {
        fixture::id(if height < 11 {
            100 + height
        } else {
            4000 + height
        })
    };
    upstream.set(
        "/v1/pool",
        Some("pool-2"),
        upstream::native_pool(Some(1), 2003, 6003, 6002),
    );
    upstream.set_headers(563, 2003, fork);
    upstream.set_headers(2003, 2003, |height| fixture::id(100 + height));
    let expected = [
        "/v1/grin/headers?from=563&to=2003",
        "/v1/grin/headers?from=11&to=11",
        "/v1/grin/headers?from=2003&to=2003",
    ];

    upstream.set(expected[1], None, json!({"headers": []}));
    let error = index.pass(&client, &site).await.unwrap_err();
    assert!(error.to_string().contains("omitted required Grin headers"));
    assert_eq!(header_requests(&upstream), expected[..2]);

    // The historical range is complete, but the single-height head lookup changed.
    upstream.set_headers(11, 11, fork);
    let error = index.pass(&client, &site).await.unwrap_err();
    assert!(error.to_string().contains("head changed"));
    assert_eq!(header_requests(&upstream), expected);
    let archive = db::archive_metadata(&index.archive).unwrap();
    assert_eq!(archive.native_head_height, Some(2002));
    assert_eq!(archive.native_head_hash, Some(fixture::id(2102)));
    let block = &db::recent_blocks(&index.archive).unwrap()[0];
    assert_eq!(
        (block.status, block.confirmations),
        (db::BlockStatus::Confirmed, 1992)
    );

    upstream.set_headers(2003, 2003, fork);
    index.pass(&client, &site).await.unwrap();
    assert_eq!(header_requests(&upstream), expected);
    let archive = db::archive_metadata(&index.archive).unwrap();
    assert_eq!(archive.native_head_height, Some(2003));
    assert_eq!(archive.native_head_hash, Some(fixture::id(6003)));
    let block = &db::recent_blocks(&index.archive).unwrap()[0];
    assert_eq!(block.status, db::BlockStatus::Orphaned);
    assert_eq!(block.confirmations, 0);
}

#[tokio::test]
async fn background_indexer_rejects_an_archive_bound_to_another_pool() {
    let upstream = upstream::MockPool::start().await;
    let dir = fixture::TestDir::new();
    let path = dir.path().join("observer.sqlite");
    let conn = db::open(&path).unwrap();
    let old_pool = fixture::id(upstream::POOL_ID + 1);
    assert!(db::bind_pool(&conn, &old_pool).unwrap());
    upstream.set("/v1/pool", Some("pool-1"), upstream::pool(Some(1)));
    upstream.set_share(&fixture::share(1, None, 10), 300);

    let site = Arc::new(Site::new(Snapshot::default()).unwrap());
    let (_signal, shutdown) = tokio::sync::watch::channel(false);
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        run(upstream.client(), conn, site.clone(), shutdown),
    )
    .await
    .expect("mismatched pools should end the background indexer");
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("archive belongs to a different pool"));
    let conn = db::reader(&path).unwrap();
    let bound_pool: String = conn
        .query_row("SELECT pool_id FROM archive", [], |row| row.get(0))
        .unwrap();
    assert_eq!(bound_pool, old_pool);
    assert!(db::recent_shares(&conn, true).unwrap().is_empty());
    assert!(site.current().snapshot.pool.pool_id.is_none());
    assert!(!upstream
        .take_requests()
        .iter()
        .any(|request| request.path.starts_with("/v1/share/")));
}

#[tokio::test]
async fn offline_startup_seeds_existing_archive_and_recovers_after_failed_polls() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let dir = fixture::TestDir::new();
    let path = dir.path().join("observer.sqlite");
    let mut winner = fixture::share(1, None, 25);
    winner.is_block = true;
    winner.timestamp = chrono::Utc::now().timestamp() - 60;
    let mut tip = fixture::share(2, Some(1), 30);
    tip.timestamp = winner.timestamp + 10;
    tip.anchor_height = 11;
    let mut side = fixture::share(3, Some(1), 10);
    side.timestamp = winner.timestamp + 5;
    tip.uncles.push(side.work_id.clone());
    for share in [&winner, &tip, &side] {
        upstream.set_share(share, 111);
    }
    upstream.set(
        "/v1/pool",
        Some("head-12"),
        upstream::native_pool(Some(2), 12, 112, 111),
    );
    upstream.set_headers(0, 12, |height| fixture::id(height + 100));

    let mut online = Indexer::new(db::open(&path).unwrap());
    let site = Site::new(Snapshot::default()).unwrap();
    online.pass(&client, &site).await.unwrap();
    let persisted_poll = site.current().snapshot.health.last_poll_at;
    assert!(persisted_poll.is_some());
    drop(online);

    let conn = db::open(&path).unwrap();
    let offline = crate::initial_snapshot(&conn).unwrap();
    assert_eq!(offline.health.upstream_status, "starting");
    assert_eq!(offline.health.last_poll_at, persisted_poll);
    assert!(!offline.health.native_syncing && !offline.health.pool_recovering);
    assert_eq!(
        offline.pool.pool_id.as_deref(),
        Some(fixture::id(upstream::POOL_ID).as_str())
    );
    assert_eq!(offline.pool.name, "Pool API test");
    assert_eq!(offline.pool.network, "user-testing");
    assert_eq!(offline.pool.tip_id, Some(tip.work_id.clone()));
    assert_eq!(offline.pool.tip_timestamp, Some(tip.timestamp));
    assert_eq!(offline.pool.tip_anchor_height, Some(11));
    assert_eq!(offline.pool.grin_hash, Some(fixture::id(112)));
    assert_eq!(offline.pool.grin_height, Some(12));
    assert_eq!(offline.pool.anchor_lag, Some(1));
    assert_eq!(offline.pool.effort.current_pct, Some(40.0));
    assert_eq!(offline.shares.main.len(), 2);
    assert_eq!(offline.shares.side[0].work_id, side.work_id);
    assert_eq!(offline.blocks[0].confirmations, 2);
    assert_eq!(offline.diagnostics.shares_1h.main, 2);
    assert_eq!(offline.diagnostics.shares_24h.side, 1);
    assert_eq!(offline.diagnostics.blocks_all.confirmed, 1);
    assert_eq!(offline.diagnostics.current_round_complete, Some(true));
    assert_eq!(offline.diagnostics.telemetry_24h[0].pool_gps, Some(20.0));
    assert_eq!(offline.diagnostics.telemetry_7d.len(), 1);

    let site = Site::new(offline).unwrap();
    let mut index = Indexer::new(conn);
    upstream.remove("/v1/pool");
    for expected in ["starting", "starting", "stale"] {
        assert!(index.pass(&client, &site).await.is_err());
        assert_eq!(site.current().snapshot.health.upstream_status, expected);
    }
    let rendered = site.current();
    let home = &rendered.page(crate::cache::Hot::Home).body;
    assert!(std::str::from_utf8(home)
        .unwrap()
        .contains("Showing archived data."));
    assert_eq!(rendered.snapshot.health.consecutive_failures, 3);
    assert_eq!(rendered.snapshot.health.last_poll_at, persisted_poll);
    assert_eq!(rendered.snapshot.pool.tip_id, Some(tip.work_id));

    upstream.set(
        "/v1/pool",
        Some("head-12"),
        upstream::native_pool(Some(2), 12, 112, 111),
    );
    index.pass(&client, &site).await.unwrap();
    let restored = site.current();
    assert_eq!(restored.snapshot.health.upstream_status, "ok");
    assert_eq!(restored.snapshot.health.consecutive_failures, 0);
    assert_ne!(
        restored.page(crate::cache::Hot::Home).etag,
        rendered.page(crate::cache::Hot::Home).etag
    );
}

#[tokio::test]
async fn healthy_304s_keep_the_cache_and_archive_stable_but_refresh_the_stale_notice() {
    let upstream = upstream::MockPool::start().await;
    let client = upstream.client();
    let conn = db::open(Path::new(":memory:")).unwrap();
    let site = Site::new(Snapshot::default()).unwrap();
    let mut index = Indexer::new(conn);
    index.pass(&client, &site).await.unwrap();
    let mut rendered = site.current();
    upstream.take_requests();
    tokio::time::sleep(Duration::from_secs(1)).await;
    index.pass(&client, &site).await.unwrap();
    if !Arc::ptr_eq(&rendered, &site.current()) {
        // A 304 at the turn of a bucket still adds a real telemetry sample.
        rendered = site.current();
        tokio::time::sleep(Duration::from_secs(1)).await;
        index.pass(&client, &site).await.unwrap();
    }
    assert!(upstream
        .take_requests()
        .iter()
        .all(|request| request.status == 304));
    assert!(Arc::ptr_eq(&rendered, &site.current()));
    let last_published = rendered.snapshot.health.last_poll_at;
    assert_eq!(
        db::archive_metadata(&index.archive).unwrap().last_poll_at,
        last_published
    );

    upstream.remove("/v1/health");
    for _ in 0..3 {
        assert!(index.pass(&client, &site).await.is_err());
    }
    let stale = site.current();
    assert_eq!(stale.snapshot.health.upstream_status, "stale");
    assert!(stale.snapshot.health.last_poll_at > last_published);
    assert_eq!(
        stale.snapshot.diagnostics.last_poll_at,
        stale.snapshot.health.last_poll_at
    );

    upstream.set("/v1/health", Some("health-1"), upstream::health());
    upstream.take_requests();
    index.pass(&client, &site).await.unwrap();
    assert_eq!(site.current().snapshot.health.upstream_status, "ok");
    assert!(upstream
        .take_requests()
        .iter()
        .all(|request| request.status == 304));
}

#[tokio::test]
async fn indexer_shutdown_checkpoints_the_archive_with_an_open_reader() {
    let upstream = upstream::MockPool::start().await;
    let dir = fixture::TestDir::new();
    let path = dir.path().join("observer.sqlite");
    let wal = dir.path().join("observer.sqlite-wal");
    let conn = db::open(&path).unwrap();
    let reader = db::reader(&path).unwrap();
    assert!(db::bind_pool(&conn, &fixture::id(upstream::POOL_ID)).unwrap());
    assert!(wal.metadata().unwrap().len() > 0);
    let site = Arc::new(Site::new(crate::initial_snapshot(&conn).unwrap()).unwrap());
    let (_signal, shutdown) = watch::channel(true);
    run(upstream.client(), conn, site, shutdown).await.unwrap();
    assert_eq!(
        wal.metadata().map(|metadata| metadata.len()).unwrap_or(0),
        0
    );
    assert_eq!(
        db::archive_metadata(&reader).unwrap().pool_id,
        Some(fixture::id(upstream::POOL_ID))
    );
}
