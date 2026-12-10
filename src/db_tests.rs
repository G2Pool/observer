use super::*;
use crate::test_support::{self as fixture, TestDir};

#[test]
fn archive_is_persistent_and_serves_share_block_and_miner_history() {
    let dir = TestDir::new();
    let path = dir.path().join("observer.sqlite");
    let mut conn = open(&path).unwrap();
    assert!(bind_pool(&conn, &fixture::id(123)).unwrap());
    assert!(!bind_pool(&conn, &fixture::id(124)).unwrap());

    let tx = conn.transaction().unwrap();
    let mut share_row = fixture::share(3, Some(2), u64::MAX);
    share_row.is_block = true;
    share_row.fees = None;
    share_row.grin_difficulty = u64::MAX - 1;
    insert_share(&tx, &share_row).unwrap();
    select_main(&tx, None, std::slice::from_ref(&share_row.work_id)).unwrap();
    let mut block_row = fixture::block(3, 11, Some(114.0));
    block_row.fees = None;
    block_row.total_reward = None;
    insert_block(&tx, &block_row).unwrap();
    assert!(tx.query_row(
        "SELECT s.fees IS NULL AND b.fees IS NULL AND b.total_reward IS NULL AND b.winners_count IS NULL
         FROM shares s JOIN blocks b USING (work_id)",
        [], |row| row.get::<_, bool>(0),
    ).unwrap());
    assert_eq!(
        pending_payout(&tx, 0, 0).unwrap(),
        Some(block_row.work_id.clone())
    );
    let payable = Payout {
        work_id: block_row.work_id.clone(),
        row_index: 0,
        account: share_row.account.clone(),
        payable: 59_000_000_000,
        forfeited: 0,
        verdict_code: 0,
        verdict_reason: "payable".into(),
    };
    let forfeited = Payout {
        row_index: 1,
        payable: 0,
        forfeited: 500_000,
        verdict_code: 5,
        verdict_reason: "invalid range proof".into(),
        ..payable.clone()
    };
    record_payouts(
        &tx,
        &block_row.work_id,
        13,
        60_000_000_013,
        1,
        &[payable, forfeited],
    )
    .unwrap();
    assert_eq!(pending_payout(&tx, 0, 0).unwrap(), None);
    assert!(share(&reader(&path).unwrap(), &share_row.work_id)
        .unwrap()
        .is_none());
    tx.commit().unwrap();
    drop(conn);

    let conn = reader(&path).unwrap();
    let stored = share(&conn, &share_row.work_id).unwrap().unwrap();
    assert!(stored.is_main);
    assert_eq!(stored.fees, Some(13));
    assert_eq!(stored.share_difficulty, u64::MAX);
    assert_eq!(stored.grin_difficulty, u64::MAX - 1);
    for lookup in [
        BlockId::Hash(block_row.work_id.clone()),
        BlockId::Hash(block_row.grin_hash),
        BlockId::Height(11),
    ] {
        let detail = block_detail(&conn, &lookup).unwrap().unwrap();
        assert_eq!(detail.block.work_id, block_row.work_id);
        assert_eq!(detail.block.winners_count, Some(1));
        assert_eq!(detail.payouts[1].forfeited, 500_000);
    }
    assert!(block(&conn, &BlockId::Height(u64::MAX)).unwrap().is_none());
    let history = miner(&conn, &share_row.account).unwrap();
    assert_eq!(history.shares[0].work_id, share_row.work_id);
    assert_eq!(history.payouts.len(), 2);
    assert_eq!(
        history.forfeitures[0].payout.verdict_reason,
        "invalid range proof"
    );
}

#[test]
fn native_reorg_updates_status_confirmations_height_lookup_and_effort() {
    let mut conn = open(Path::new(":memory:")).unwrap();
    assert!(bind_pool(&conn, &fixture::id(123)).unwrap());
    let tx = conn.transaction().unwrap();
    let old = fixture::block(1, 90, Some(120.0));
    let replacement = fixture::block(2, 90, Some(40.0));
    let next = fixture::block(3, 91, Some(80.0));
    for (id, block) in [&old, &replacement, &next].into_iter().enumerate() {
        let mut share = fixture::share(id as u64 + 1, None, 30);
        share.is_block = true;
        insert_share(&tx, &share).unwrap();
        insert_block(&tx, block).unwrap();
    }
    let head_hash = fixture::id(600);
    reconcile_blocks(&tx, 92, &head_hash, 90, |height| match height {
        90 => Some(old.grin_hash.clone()),
        91 => Some(next.grin_hash.clone()),
        _ => None,
    })
    .unwrap();
    let by_height = block(&tx, &BlockId::Height(90)).unwrap().unwrap();
    assert_eq!(
        (by_height.work_id, by_height.status, by_height.confirmations),
        (old.work_id.clone(), BlockStatus::Confirmed, 3)
    );
    assert_eq!(effort(&tx, None).unwrap().avg_all_pct, Some(100.0));
    let metadata = archive_metadata(&tx).unwrap();
    assert_eq!(metadata.native_head_height, Some(92));
    assert_eq!(
        metadata.native_head_hash.as_deref(),
        Some(head_hash.as_str())
    );

    reconcile_blocks(&tx, 90, &replacement.grin_hash, 90, |height| {
        (height == 90).then(|| replacement.grin_hash.clone())
    })
    .unwrap();
    let by_height = block(&tx, &BlockId::Height(90)).unwrap().unwrap();
    assert_eq!(
        (by_height.work_id, by_height.status, by_height.confirmations),
        (replacement.work_id, BlockStatus::Confirmed, 1)
    );
    for (candidate, status) in [(old, BlockStatus::Orphaned), (next, BlockStatus::Pending)] {
        let row = block(&tx, &BlockId::Hash(candidate.work_id))
            .unwrap()
            .unwrap();
        assert_eq!((row.status, row.confirmations), (status, 0));
    }
    assert_eq!(effort(&tx, None).unwrap().avg_10_pct, Some(40.0));
    tx.commit().unwrap();
    conn.execute("UPDATE archive SET native_head_height = 95", [])
        .unwrap();
    assert_eq!(
        block(&conn, &BlockId::Height(90))
            .unwrap()
            .unwrap()
            .confirmations,
        6
    );
    conn.execute("UPDATE archive SET native_head_height = 89", [])
        .unwrap();
    assert_eq!(
        block(&conn, &BlockId::Height(90))
            .unwrap()
            .unwrap()
            .confirmations,
        0
    );
}

#[test]
fn block_lookup_prefers_confirmed_then_pending_when_headers_are_missing() {
    let mut conn = open(Path::new(":memory:")).unwrap();
    assert!(bind_pool(&conn, &fixture::id(123)).unwrap());
    let tx = conn.transaction().unwrap();
    let mut prefix = fixture::block(1, 90, None);
    prefix.status = BlockStatus::Confirmed;
    let mut candidate = fixture::block(3, 91, None);
    candidate.status = BlockStatus::Confirmed;
    let orphan = fixture::block(2, 91, None);
    candidate.grin_hash.clone_from(&orphan.grin_hash);
    for (id, row) in [(1, &prefix), (3, &candidate), (2, &orphan)] {
        let mut share = fixture::share(id, None, 30);
        share.is_block = true;
        insert_share(&tx, &share).unwrap();
        insert_block(&tx, row).unwrap();
    }
    let lookups = [
        BlockId::Height(91),
        BlockId::Hash(candidate.grin_hash.clone()),
    ];
    // A missing in-range header leaves even a previously confirmed block pending.
    reconcile_blocks(&tx, 92, &fixture::id(601), 91, |_| None).unwrap();
    let prefix = block(&tx, &BlockId::Height(90)).unwrap().unwrap();
    assert_eq!(
        (prefix.status, prefix.confirmations),
        (BlockStatus::Confirmed, 3)
    );
    let pending = block(&tx, &BlockId::Hash(candidate.work_id.clone()))
        .unwrap()
        .unwrap();
    assert_eq!(
        (pending.status, pending.confirmations),
        (BlockStatus::Pending, 0)
    );
    tx.execute(
        "UPDATE blocks SET status = 'orphaned' WHERE work_id = ?1",
        [&orphan.work_id],
    )
    .unwrap();
    for lookup in &lookups {
        assert_eq!(
            block(&tx, lookup).unwrap().unwrap().work_id,
            candidate.work_id
        );
    }
    tx.execute(
        "UPDATE blocks SET status = 'confirmed' WHERE work_id = ?1",
        [&orphan.work_id],
    )
    .unwrap();
    for lookup in &lookups {
        assert_eq!(block(&tx, lookup).unwrap().unwrap().work_id, orphan.work_id);
    }
}

#[test]
fn effort_averages_use_confirmed_blocks_in_height_order_and_ignore_missing_rounds() {
    let mut conn = open(Path::new(":memory:")).unwrap();
    let tx = conn.transaction().unwrap();
    for height in 1..=62 {
        let mut share = fixture::share(height, None, 30);
        share.is_block = true;
        insert_share(&tx, &share).unwrap();
        let effort = match height {
            61 => None,
            62 => Some(300.0),
            _ => Some(height as f64),
        };
        let mut row = fixture::block(height, height, effort);
        if height < 62 {
            row.status = BlockStatus::Confirmed;
        }
        insert_block(&tx, &row).unwrap();
    }
    tx.commit().unwrap();

    let mut tip = fixture::share(200, None, 2);
    tip.segment.work = 75.0;
    tip.segment.ratio = Some(1.5);
    let result = effort(&conn, Some(&tip)).unwrap();
    assert_eq!(result.avg_10_pct, Some(56.0));
    assert_eq!(result.avg_50_pct, Some(36.0));
    assert_eq!(result.avg_all_pct, Some(30.5));
    assert_eq!(result.current_work, Some(75.0));
    assert_eq!(result.current_pct, Some(150.0));

    let mut diagnostics = Diagnostics::default();
    populate_diagnostics(&conn, &mut diagnostics).unwrap();
    assert_eq!(diagnostics.block_efforts.len(), 30);
    assert_eq!(diagnostics.block_efforts[0].grin_height, 32);
    assert_eq!(diagnostics.block_efforts[29].grin_height, 61);
    assert_eq!(diagnostics.block_efforts[29].effort_pct, None);
}

#[test]
fn sqlite_enforces_archive_schema_and_relations() {
    use rusqlite::ffi::{
        SQLITE_CONSTRAINT_CHECK, SQLITE_CONSTRAINT_DATATYPE, SQLITE_CONSTRAINT_FOREIGNKEY,
    };

    let mut conn = open(Path::new(":memory:")).unwrap();
    bind_pool(&conn, "pool").unwrap();
    let tx = conn.transaction().unwrap();
    let mut share = fixture::share(1, Some(100), 42);
    share.is_block = true;
    insert_share(&tx, &share).unwrap();
    let candidate = fixture::block(1, 11, None);
    insert_block(&tx, &candidate).unwrap();
    tx.commit().unwrap();

    for (sql, expected) in [
        ("UPDATE shares SET height = 'height'", SQLITE_CONSTRAINT_DATATYPE),
        ("UPDATE shares SET anchor_height = -1", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE shares SET is_main = 2", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE shares SET is_block = 2", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE shares SET round_complete = 2", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE shares SET finder_value = -1", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE blocks SET status = 'final'", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE blocks SET total_reward = -1", SQLITE_CONSTRAINT_CHECK),
        ("DELETE FROM shares", SQLITE_CONSTRAINT_FOREIGNKEY),
        ("INSERT INTO payouts VALUES ('missing', 0, '', 0, 0, 0, '')", SQLITE_CONSTRAINT_FOREIGNKEY),
        ("INSERT INTO payouts SELECT work_id, 0, '', 0, 0, 256, '' FROM blocks", SQLITE_CONSTRAINT_CHECK),
        ("UPDATE archive SET native_head_height = -1", SQLITE_CONSTRAINT_CHECK),
        ("INSERT INTO telemetry (bucket, timestamp, pool_peers, native_peers) VALUES (1, 1, 0, 0)", SQLITE_CONSTRAINT_CHECK),
        ("INSERT INTO telemetry (bucket, timestamp, pool_peers, native_peers) VALUES (0, 1, -1, 0)", SQLITE_CONSTRAINT_CHECK),
    ] {
        let error = conn.execute(sql, []).unwrap_err();
        let rusqlite::Error::SqliteFailure(error, _) = error else {
            panic!("unexpected error for {sql}: {error}");
        };
        assert_eq!(error.extended_code, expected, "{sql}");
    }

    let stored = self::share(&conn, &share.work_id).unwrap().unwrap();
    assert_eq!(stored.parent_id, share.parent_id);
    assert_eq!(stored.share_difficulty, 42);
}

#[test]
fn checkpoint_leaves_a_copyable_sqlite_archive() {
    let dir = TestDir::new();
    let path = dir.path().join("observer.sqlite");
    let wal = dir.path().join("observer.sqlite-wal");
    let conn = open(&path).unwrap();
    for (name, expected) in [("user_version", 1), ("synchronous", 2), ("foreign_keys", 1)] {
        let actual: i64 = conn
            .pragma_query_value(None, name, |row| row.get(0))
            .unwrap();
        assert_eq!(actual, expected, "{name}");
    }
    assert!(bind_pool(&conn, "test-pool").unwrap());
    assert!(wal.metadata().unwrap().len() > 0);
    checkpoint(&conn).unwrap();
    assert_eq!(wal.metadata().unwrap().len(), 0);
    let copy = dir.path().join("copy.sqlite");
    std::fs::copy(path, &copy).unwrap();
    let copied = reader(&copy).unwrap();
    assert_eq!(
        archive_metadata(&copied).unwrap().pool_id.as_deref(),
        Some("test-pool")
    );
}

#[test]
fn telemetry_keeps_first_bucket_sample_and_prunes_older_than_thirty_days() {
    let mut conn = open(Path::new(":memory:")).unwrap();
    bind_pool(&conn, "pool").unwrap();
    let current = 31 * DAY;
    let boundary = current - 30 * DAY;
    for timestamp in [boundary - 1, boundary, current + 9] {
        let sample = TelemetrySample {
            timestamp,
            pool_gps: Some(10.0),
            share_difficulty: Some(u64::MAX),
            ..TelemetrySample::default()
        };
        assert!(record_poll(&mut conn, "Pool", "Testnet", &sample, false).unwrap());
    }
    let sample = TelemetrySample {
        timestamp: current + 22,
        pool_gps: Some(20.0),
        ..TelemetrySample::default()
    };
    assert!(!record_poll(&mut conn, "Pool", "Testnet", &sample, false).unwrap());
    assert_eq!(
        archive_metadata(&conn).unwrap().last_poll_at,
        Some(current + 9)
    );
    assert!(!record_poll(&mut conn, "Renamed", "Testnet", &sample, false).unwrap());
    let metadata = archive_metadata(&conn).unwrap();
    assert_eq!(metadata.pool_name, "Renamed");
    assert_eq!(metadata.network, "Testnet");
    assert_eq!(metadata.last_poll_at, Some(current + 22));

    let buckets: Vec<i64> = collect(
        &conn,
        "SELECT bucket FROM telemetry ORDER BY bucket",
        [],
        |row| row.get(0),
    )
    .unwrap();
    assert_eq!(buckets, [boundary, current]);
    let mut diagnostics = Diagnostics {
        last_poll_at: Some(current + 22),
        ..Diagnostics::default()
    };
    populate_diagnostics(&conn, &mut diagnostics).unwrap();
    let [sample] = diagnostics.telemetry_24h.as_slice() else {
        panic!("expected the current sample")
    };
    assert_eq!(sample.timestamp, current + 9);
    assert_eq!(sample.pool_gps, Some(10.0));
    assert_eq!(sample.share_difficulty, Some(u64::MAX));
    assert_eq!(
        diagnostics.telemetry_7d[0].share_difficulty,
        Some(u64::MAX as f64)
    );
}

#[test]
fn diagnostics_rollups_use_poll_clock_and_bound_telemetry_series() {
    let mut conn = open(Path::new(":memory:")).unwrap();
    let tx = conn.transaction().unwrap();
    let now = 8 * DAY + HOUR;
    for (id, timestamp, status) in [
        (1, now - DAY - 1, BlockStatus::Confirmed),
        (2, now - HOUR - 1, BlockStatus::Confirmed),
        (3, now - HOUR, BlockStatus::Orphaned),
        (4, now, BlockStatus::Pending),
    ] {
        let mut share = fixture::share(id, None, 50);
        share.timestamp = timestamp;
        share.is_block = true;
        insert_share(&tx, &share).unwrap();
        let mut candidate = fixture::block(id, 11 + id, Some(id as f64));
        candidate.timestamp = timestamp;
        candidate.status = status;
        candidate.total_reward = Some(60_000_000_000);
        insert_block(&tx, &candidate).unwrap();
    }
    select_main(&tx, None, &[fixture::id(1), fixture::id(2)]).unwrap();
    tx.execute(
        "INSERT INTO payouts VALUES (?1, 0, 'account', 0, 1500000000, 1, 'forfeited')",
        [fixture::id(3)],
    )
    .unwrap();
    tx.execute(
        "UPDATE blocks SET winners_count = 0 WHERE work_id = ?1",
        [fixture::id(3)],
    )
    .unwrap();
    tx.execute(
        "WITH RECURSIVE series(bucket) AS (VALUES (0) UNION ALL SELECT bucket + 300 FROM series WHERE bucket < ?1)
         INSERT INTO telemetry (bucket, timestamp, pool_gps, pool_peers, native_peers)
         SELECT bucket, bucket, 10 + (bucket / 300) % 12, 2, 3 FROM series",
        [now],
    ).unwrap();
    tx.commit().unwrap();

    let mut diagnostics = Diagnostics::default();
    populate_diagnostics(&conn, &mut diagnostics).unwrap();
    assert_eq!(
        (diagnostics.shares_1h.main, diagnostics.shares_1h.side),
        (0, 2)
    );
    assert_eq!(
        (diagnostics.shares_24h.main, diagnostics.shares_24h.side),
        (1, 2)
    );
    assert_eq!(diagnostics.shares_all.side_rate_pct, 50.0);
    assert_eq!(diagnostics.blocks_24h.confirmed, 1);
    assert_eq!(diagnostics.blocks_24h.orphan_rate_pct, 50.0);
    assert!((diagnostics.blocks_all.orphan_rate_pct - 100.0 / 3.0).abs() < 1e-12);
    assert_eq!(diagnostics.blocks_all.pending, 1);
    assert_eq!(diagnostics.total_confirmed_reward_grin, 120.0);
    assert_eq!(diagnostics.missing_payouts_count, 3);
    assert_eq!(diagnostics.forfeitures_24h.rows, 1);
    assert_eq!(diagnostics.forfeitures_24h.total_forfeited_grin, 1.5);
    assert_eq!(diagnostics.telemetry_24h.len(), 288);
    assert_eq!(diagnostics.telemetry_24h[0].bucket, now - DAY + BUCKET);
    assert_eq!(diagnostics.telemetry_24h[287].bucket, now);
    assert_eq!(diagnostics.telemetry_7d.len(), 168);
    assert_eq!(diagnostics.telemetry_7d[0].hour, now - 7 * DAY + HOUR);
    assert_eq!(diagnostics.telemetry_7d[0].pool_gps, Some(15.5));
    assert_eq!(diagnostics.telemetry_7d[0].pool_gps_min, Some(10.0));
    assert_eq!(diagnostics.telemetry_7d[0].pool_gps_max, Some(21.0));
    assert_eq!(diagnostics.telemetry_7d[0].pool_gps_samples, 12);
    assert_eq!(diagnostics.telemetry_7d[167].hour, now);

    diagnostics.last_poll_at = Some(now + 2 * HOUR);
    populate_diagnostics(&conn, &mut diagnostics).unwrap();
    assert_eq!(diagnostics.shares_1h.side, 0);
}
