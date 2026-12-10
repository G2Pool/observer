use crate::{
    api::{self, Snapshot, WindowAccount},
    cache::Site,
    client::{self, Header, PoolClient},
    db::{self, Block, Payout, RoundSegment, Share, MATURITY_RECHECK},
    Result,
};
use rusqlite::{Connection, Transaction};
use std::{collections::HashSet, fmt, io, sync::Arc, time::Duration};
use tokio::sync::watch;

const POLL: Duration = Duration::from_secs(2);
const STALE_AFTER: u32 = 3;

pub async fn run(
    client: PoolClient,
    archive: Connection,
    site: Arc<Site>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut indexer = Indexer::new(archive);
    let mut interval = tokio::time::interval(POLL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let result = loop {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => break Ok(()),
            _ = interval.tick() => {}
        }
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => break Ok(()),
            result = indexer.pass(&client, &site) => {
                if let Err(error) = result {
                    if error.is::<PoolMismatch>() {
                        break Err(error);
                    }
                }
            }
        }
    };
    if let Err(error) = db::checkpoint(&indexer.archive) {
        log::warn!("archive WAL checkpoint failed: {error:#?}");
    }
    result
}

#[derive(Debug)]
struct PoolMismatch;

impl fmt::Display for PoolMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("observer archive belongs to a different pool")
    }
}

impl std::error::Error for PoolMismatch {}

struct Cached<T> {
    etag: Option<String>,
    value: Option<T>,
}

impl<T> Default for Cached<T> {
    fn default() -> Self {
        Self {
            etag: None,
            value: None,
        }
    }
}

impl<T: PartialEq> Cached<T> {
    fn update(&mut self, response: Option<(T, Option<String>)>, dirty: &mut bool) {
        if let Some((value, etag)) = response {
            *dirty |= self.value.as_ref() != Some(&value);
            self.value = Some(value);
            self.etag = etag;
        }
    }
}

pub struct Indexer {
    archive: Connection,
    health: Cached<client::Health>,
    pool: Cached<client::Pool>,
    window: Cached<client::Window>,
    indexed_tip: Option<Option<String>>,
    native_head: Option<(u64, String)>,
    canonical: Vec<Header>,
    dirty: bool,
    archive_dirty: bool,
    archive_revision: u64,
    last_poll_at: Option<i64>,
    consecutive_failures: u32,
}

impl Indexer {
    pub fn new(archive: Connection) -> Self {
        Self {
            archive,
            health: Cached::default(),
            pool: Cached::default(),
            window: Cached::default(),
            indexed_tip: None,
            native_head: None,
            canonical: Vec::new(),
            dirty: false,
            archive_dirty: false,
            archive_revision: 0,
            last_poll_at: None,
            consecutive_failures: 0,
        }
    }

    pub async fn pass(&mut self, client: &PoolClient, site: &Site) -> Result<()> {
        let result = self.poll(client, site).await;
        if let Err(error) = &result {
            if !error.is::<PoolMismatch>() {
                self.poll_failed(site, error.as_ref());
            }
        }
        result
    }

    fn poll_failed(&mut self, site: &Site, error: &dyn std::error::Error) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        log::warn!(
            "Pool API poll failed ({} consecutive): {error:#?}",
            self.consecutive_failures
        );
        let current = site.current();
        if self.consecutive_failures >= STALE_AFTER
            && current.snapshot.health.upstream_status != "stale"
        {
            let mut snapshot = current.snapshot.clone();
            snapshot.health.upstream_status = "stale".into();
            snapshot.health.last_poll_at = self.last_poll_at.or(snapshot.health.last_poll_at);
            snapshot.health.consecutive_failures = self.consecutive_failures;
            snapshot.diagnostics.update_health(&snapshot.health);
            if snapshot.archive_revision == self.archive_revision
                && snapshot.health.last_poll_at != current.snapshot.health.last_poll_at
            {
                if let Err(error) =
                    db::populate_diagnostics(&self.archive, &mut snapshot.diagnostics)
                {
                    log::warn!("could not refresh archive diagnostics: {error:#?}");
                }
            }
            if let Err(error) = site.publish(snapshot) {
                log::warn!("could not publish upstream status: {error:#?}");
            }
        }
    }

    async fn poll(&mut self, client: &PoolClient, site: &Site) -> Result<()> {
        let pool = client.pool(self.pool.etag.as_deref()).await?;
        if let Some((pool, _)) = &pool {
            if self.pool.value.as_ref().map(|old| &old.pool_id) != Some(&pool.pool_id) {
                if pool.pool_id.is_empty() {
                    return Err(io::Error::other("Pool API returned an empty pool ID").into());
                }
                if !db::bind_pool(&self.archive, &pool.pool_id)? {
                    return Err(PoolMismatch.into());
                }
            }
        }
        self.pool.update(pool, &mut self.dirty);
        let (health, window) = tokio::try_join!(
            client.health(self.health.etag.as_deref()),
            client.window(self.window.etag.as_deref()),
        )?;
        self.health.update(health, &mut self.dirty);
        self.window.update(window, &mut self.dirty);
        let (Some(pool), Some(window), Some(health)) =
            (&self.pool.value, &self.window.value, &self.health.value)
        else {
            return Err(io::Error::other("Pool API returned 304 without a cached response").into());
        };
        let (grin_height, subsidy) = (pool.grin_height, pool.subsidy);

        // Pool and window may straddle the end of recovery.
        let root_selected = !health.pool_recovering && window.available && window.receipts == 0;
        let new_selection = (pool.tip_id.is_some() || root_selected)
            && self.indexed_tip.as_ref() != Some(&pool.tip_id);
        let staged = if new_selection {
            stage_shares(&mut self.archive, client, pool.tip_id.as_deref()).await?
        } else {
            Vec::new()
        };
        let native =
            native_update(client, pool, self.native_head.as_ref(), &self.canonical).await?;
        if new_selection || native.is_some() {
            let head_height = native
                .as_ref()
                .map(|update| update.head.0)
                .or_else(|| self.native_head.as_ref().map(|head| head.0));
            let recent_hash = |height| recent_header_hash(&self.canonical, native.as_ref(), height);
            let mut heights = match &native {
                Some(update) => db::block_heights_below(
                    &self.archive,
                    update.head.0.saturating_sub(MATURITY_RECHECK),
                    !update.check_older,
                )?,
                None => Vec::new(),
            };
            if let Some(head_height) = head_height {
                heights.extend(
                    staged
                        .iter()
                        .filter(|row| row.share.is_block)
                        .filter_map(|row| row.share.anchor_height.checked_add(1))
                        .filter(|&height| height <= head_height && recent_hash(height).is_none()),
                );
            }
            let oldest_checked = heights.iter().copied().min();
            let extra_headers = fetch_extra_headers(client, heights).await?;
            if let Some(update) = native.as_ref().filter(|_| !extra_headers.is_empty()) {
                let (height, hash) = &update.head;
                let head = client.headers(*height, *height).await?;
                if header_hash(&head, *height) != Some(hash) {
                    return Err(io::Error::other(
                        "Pool API Grin head changed while fetching historical headers",
                    )
                    .into());
                }
            }
            let canonical_hash =
                |height| recent_hash(height).or_else(|| header_hash(&extra_headers, height));

            let tx = self.archive.transaction()?;
            if new_selection {
                archive_branch(
                    &tx,
                    pool.tip_id.as_deref(),
                    staged,
                    subsidy,
                    head_height,
                    canonical_hash,
                )?;
            }
            if let Some(update) = &native {
                let reorg_from = oldest_checked
                    .filter(|_| update.check_older)
                    .map_or(update.from, |height| height.min(update.from));
                db::reconcile_blocks(&tx, update.head.0, &update.head.1, reorg_from, |height| {
                    canonical_hash(height).map(str::to_owned)
                })?;
            }
            tx.commit()?;
            if new_selection {
                self.indexed_tip = Some(pool.tip_id.clone());
            }
            if let Some(mut update) = native {
                let recent_from = update.head.0.saturating_sub(MATURITY_RECHECK);
                self.canonical
                    .retain(|row| row.height >= recent_from && row.height < update.from);
                self.canonical.append(&mut update.headers);
                self.native_head = Some(update.head);
            }
            self.archive_changed();
        }

        let now = chrono::Utc::now().timestamp();
        self.publish_poll(site, now)?;
        self.last_poll_at = Some(now);
        self.consecutive_failures = 0;

        if let Some(height) = grin_height {
            if self.archive_payout(client, height, subsidy).await? {
                self.archive_changed();
                self.publish_poll(site, now)?;
            }
        }
        Ok(())
    }

    fn archive_changed(&mut self) {
        self.archive_revision += 1;
        self.archive_dirty = true;
        self.dirty = true;
    }

    async fn archive_payout(
        &mut self,
        client: &PoolClient,
        height: u64,
        subsidy: u64,
    ) -> Result<bool> {
        let now = chrono::Utc::now().timestamp();
        let low = height.saturating_sub(MATURITY_RECHECK);
        let Some(id) = db::pending_payout(&self.archive, low, now)? else {
            return Ok(false);
        };
        match self.record_block_payout(client, &id, subsidy).await {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            Err(error) => log::warn!("payout archival failed for {id}: {error}"),
        }
        db::defer_payouts(&self.archive, &id, chrono::Utc::now().timestamp())?;
        Ok(false)
    }

    async fn record_block_payout(
        &mut self,
        client: &PoolClient,
        id: &str,
        subsidy: u64,
    ) -> Result<bool> {
        let share = db::share(&self.archive, id)?
            .ok_or_else(|| io::Error::other("archived block is missing its share"))?;
        let Some(payout) = client.payouts(id).await? else {
            return Ok(false);
        };
        if share.fees.is_some_and(|known| known != payout.fees)
            || subsidy.checked_add(payout.fees) != Some(payout.total_reward)
        {
            log::warn!("payout plan does not match the archived reward for {id}");
            return Ok(false);
        }

        let finder_matches = payout.payouts.first().is_some_and(|row| {
            row.account == share.account
                && row.payable == share.finder_value
                && row.verdict_code == 0
        });
        let mut winners = HashSet::new();
        let total = payout
            .payouts
            .iter()
            .enumerate()
            .try_fold(0u64, |total, (index, row)| {
                let payable = row.verdict_code == 0;
                if row.row_index as usize != index
                    || (payable && row.forfeited != 0)
                    || (!payable && row.payable != 0)
                {
                    return None;
                }
                if payable {
                    winners.insert(row.account.as_str());
                }
                total.checked_add(row.payable)
            });
        if !finder_matches
            || total != Some(payout.total_reward)
            || winners.len() != payout.winners_count as usize
        {
            log::warn!("invalid payout rows for {id}");
            return Ok(false);
        }

        let rows = payout
            .payouts
            .into_iter()
            .map(|row| Payout {
                work_id: payout.work_id.clone(),
                row_index: row.row_index,
                account: row.account,
                payable: row.payable,
                forfeited: row.forfeited,
                verdict_code: row.verdict_code,
                verdict_reason: row.verdict_reason,
            })
            .collect::<Vec<_>>();
        let tx = self.archive.transaction()?;
        db::record_payouts(
            &tx,
            id,
            payout.fees,
            payout.total_reward,
            payout.winners_count,
            &rows,
        )?;
        tx.commit()?;
        Ok(true)
    }

    fn publish_poll(&mut self, site: &Site, now: i64) -> Result<()> {
        let current = site.current();
        let status_changed = current.snapshot.health.upstream_status != "ok";
        let bucket = db::telemetry_bucket(now);
        // Keep the live poll clock separate from the rendered snapshot and its ETags.
        if !self.dirty
            && !status_changed
            && self
                .last_poll_at
                .is_some_and(|previous| db::telemetry_bucket(previous) == bucket)
        {
            return Ok(());
        }
        let pool = self.pool.value.as_ref().expect("pool was polled");
        let window = self.window.value.as_ref().expect("window was polled");
        let health = self.health.value.as_ref().expect("health was polled");
        let (grin_height, grin_hash) = if pool.grin_height.is_none() && pool.grin_hash.is_none() {
            let archive = db::archive_metadata(&self.archive)?;
            (archive.native_head_height, archive.native_head_hash)
        } else {
            (pool.grin_height, pool.grin_hash.clone())
        };
        let mut snapshot = Snapshot::read(
            &self.archive,
            self.archive_revision,
            api::Health {
                state: health.state.clone(),
                upstream_status: "ok".into(),
                last_poll_at: Some(now),
                consecutive_failures: 0,
                native_syncing: health.native_syncing,
                native_sync_status: health.native_sync_status.clone(),
                pool_recovering: health.pool_recovering,
                native_peers: health.native_peers,
                pool_peers: health.pool_peers,
            },
            api::Pool {
                name: pool.name.clone(),
                pool_id: Some(pool.pool_id.clone()),
                network: pool.network.clone(),
                subsidy_grin: pool.subsidy as f64 / api::NANOGRIN,
                share_difficulty: pool.share_difficulty,
                share_graphs: pool.share_graphs,
                grin_height,
                grin_hash,
                grin_difficulty: pool.grin_difficulty,
                pool_gps: pool.pool_gps,
                grin_gps: pool.grin_gps,
                network_pct: pool.network_pct,
                uncle_rate_pct: pool.uncle_rate_pct,
                avg_share_interval_secs: pool.avg_share_interval_secs,
                ..api::Pool::default()
            },
            api::Window {
                available: window.available,
                receipts: window.receipts,
                receipt_limit: window.receipt_limit,
                total_units: window.total_units,
                next_finder_units: window.next_finder_units,
                accounts: window
                    .accounts
                    .iter()
                    .map(|row| WindowAccount {
                        account: row.account.clone(),
                        shares: row.shares,
                        units: row.units,
                        window_pct: row.window_pct,
                        payable_pct: row.payable_pct,
                        estimated_grin: row.payable as f64 / api::NANOGRIN,
                        estimated_gps: row.estimated_gps,
                        forfeitures: row.forfeitures.clone(),
                    })
                    .collect(),
            },
        )?;
        let sample = api::TelemetrySample {
            bucket,
            timestamp: now,
            pool_gps: snapshot.pool.pool_gps,
            grin_gps: snapshot.pool.grin_gps,
            share_difficulty: snapshot.pool.share_difficulty,
            uncle_rate_pct: snapshot.pool.uncle_rate_pct,
            avg_share_interval_secs: snapshot.pool.avg_share_interval_secs,
            active_miners: window.available.then_some(window.accounts.len() as u64),
            pool_peers: health.pool_peers as u64,
            native_peers: health.native_peers as u64,
            anchor_lag: snapshot.pool.anchor_lag,
            window_forfeitures: window
                .available
                .then_some(snapshot.diagnostics.active_window_forfeitures.count),
        };
        let sampled = db::record_poll(
            &mut self.archive,
            &pool.name,
            &pool.network,
            &sample,
            self.archive_dirty,
        )?;
        self.archive_dirty = false;
        if self.dirty || status_changed || sampled {
            db::populate_diagnostics(&self.archive, &mut snapshot.diagnostics)?;
            site.publish(snapshot)?;
        }
        self.dirty = false;
        Ok(())
    }
}

struct NativeUpdate {
    from: u64,
    head: (u64, String),
    headers: Vec<Header>,
    check_older: bool,
}

fn header_hash(headers: &[Header], height: u64) -> Option<&str> {
    headers
        .binary_search_by_key(&height, |row| row.height)
        .ok()
        .map(|index| headers[index].hash.as_str())
}

fn recent_header_hash<'a>(
    canonical: &'a [Header],
    update: Option<&'a NativeUpdate>,
    height: u64,
) -> Option<&'a str> {
    match update {
        Some(update) if height >= update.from => header_hash(&update.headers, height),
        Some(update) if update.check_older => None,
        _ => header_hash(canonical, height),
    }
}

async fn native_update(
    client: &PoolClient,
    pool: &client::Pool,
    previous: Option<&(u64, String)>,
    canonical: &[Header],
) -> Result<Option<NativeUpdate>> {
    let (Some(height), Some(hash)) = (pool.grin_height, pool.grin_hash.as_ref()) else {
        return Ok(None);
    };
    if !pool.grin_canonical_head || previous.is_some_and(|(h, id)| *h == height && id == hash) {
        return Ok(None);
    }
    let head = (height, hash.clone());
    if previous.is_some_and(|(h, id)| {
        h.checked_add(1) == Some(height) && pool.grin_prev_hash.as_ref() == Some(id)
    }) {
        return Ok(Some(NativeUpdate {
            from: height,
            head,
            headers: vec![Header {
                height,
                hash: hash.clone(),
            }],
            check_older: false,
        }));
    }

    let from = height.saturating_sub(MATURITY_RECHECK);
    let headers = client.headers(from, height).await?;
    // The client rejects duplicate heights and heights outside the requested range.
    if headers.len() as u64 != height - from + 1 {
        return Err(io::Error::other(format!(
            "Pool API omitted required Grin headers in {from}..={height}"
        ))
        .into());
    }
    let parent_matches = height
        .checked_sub(1)
        .zip(pool.grin_prev_hash.as_deref())
        .is_none_or(|(parent_height, expected)| {
            header_hash(&headers, parent_height) == Some(expected)
        });
    if header_hash(&headers, height) != Some(hash) || !parent_matches {
        return Err(
            io::Error::other("Pool API headers no longer match the reported Grin head").into(),
        );
    }
    let check_older = previous.is_none()
        || (from > 0
            && !header_hash(canonical, from)
                .zip(header_hash(&headers, from))
                .is_some_and(|(old, new)| old == new));
    Ok(Some(NativeUpdate {
        from,
        head,
        headers,
        check_older,
    }))
}

async fn fetch_extra_headers(client: &PoolClient, mut heights: Vec<u64>) -> Result<Vec<Header>> {
    heights.sort_unstable();
    heights.dedup();
    let mut headers = Vec::new();
    for range in heights.chunk_by(|height, next| height.checked_add(1) == Some(*next)) {
        let from = range[0];
        let to = range[range.len() - 1];
        // The client rejects duplicates and heights outside the requested range.
        let batch = client.headers(from, to).await?;
        if batch.len() != range.len() {
            return Err(io::Error::other(format!(
                "Pool API omitted required Grin headers in {from}..={to}"
            ))
            .into());
        }
        headers.extend(batch);
    }
    Ok(headers)
}

struct StagedShare {
    share: Share,
    grin_hash: String,
}

impl From<client::Share> for StagedShare {
    fn from(row: client::Share) -> Self {
        Self {
            grin_hash: row.grin_hash,
            share: Share {
                work_id: row.work_id,
                height: 0,
                parent_id: row.parent_id,
                uncles: row.uncles,
                anchor_height: row.anchor_height,
                anchor_hash: row.anchor_hash,
                timestamp: row.timestamp,
                share_difficulty: row.share_difficulty,
                grin_difficulty: row.grin_difficulty,
                account: row.account,
                is_block: row.is_block,
                is_main: false,
                fees: row.fees,
                finder_value: row.finder_value,
                segment: RoundSegment::default(),
            },
        }
    }
}

enum Visit {
    Read(String),
    Stage(Box<StagedShare>),
}

async fn stage_shares(
    archive: &mut Connection,
    client: &PoolClient,
    tip: Option<&str>,
) -> Result<Vec<StagedShare>> {
    let mut stack: Vec<_> = tip.into_iter().map(|id| Visit::Read(id.into())).collect();
    let mut seen = HashSet::new();
    let mut visiting = HashSet::new();
    let mut staged = Vec::new();
    while let Some(visit) = stack.pop() {
        match visit {
            Visit::Read(id) => {
                if visiting.contains(&id) {
                    return Err(io::Error::other("Pool API share ancestry contains a cycle").into());
                }
                if !seen.insert(id.clone()) || db::share(archive, &id)?.is_some() {
                    continue;
                }
                if let Some(row) = client.share(&id).await? {
                    visiting.insert(id);
                    let core = StagedShare::from(row);
                    let dependencies: Vec<_> = core
                        .share
                        .uncles
                        .iter()
                        .chain(&core.share.parent_id)
                        .cloned()
                        .map(Visit::Read)
                        .collect();
                    stack.push(Visit::Stage(Box::new(core)));
                    stack.extend(dependencies);
                }
            }
            Visit::Stage(core) => {
                visiting.remove(&core.share.work_id);
                staged.push(*core);
            }
        }
    }
    Ok(staged)
}

fn archive_branch<'a>(
    tx: &Transaction<'_>,
    tip: Option<&str>,
    staged: Vec<StagedShare>,
    subsidy: u64,
    head_height: Option<u64>,
    canonical_hash: impl Fn(u64) -> Option<&'a str>,
) -> Result<()> {
    for StagedShare {
        mut share,
        grin_hash,
    } in staged
    {
        measure_round(tx, &mut share)?;
        db::insert_share(tx, &share)?;
        if share.is_block {
            let height = share
                .anchor_height
                .checked_add(1)
                .ok_or_else(|| io::Error::other("invalid share anchor height"))?;
            let status =
                db::canonical_status(head_height, height, &grin_hash, canonical_hash(height));
            let effort_pct = db::block_effort(tx, &share.segment)?;
            db::insert_block(
                tx,
                &Block {
                    work_id: share.work_id,
                    grin_height: height,
                    grin_hash,
                    finder_account: share.account,
                    effort_pct,
                    total_reward: share.fees.and_then(|fees| subsidy.checked_add(fees)),
                    fees: share.fees,
                    winners_count: None,
                    timestamp: share.timestamp,
                    status,
                    confirmations: 0,
                },
            )?;
        }
    }

    let mut branch = Vec::new();
    let mut visited = HashSet::new();
    let mut cursor = tip.map(str::to_owned);
    let mut common_height = None;
    while let Some(id) = cursor {
        if !visited.insert(id.clone()) {
            return Err(io::Error::other("archived share ancestry contains a cycle").into());
        }
        let Some(share) = db::share(tx, &id)? else {
            if branch.is_empty() {
                return Err(io::Error::other(format!("Pool API share {id} is unavailable")).into());
            }
            break;
        };
        if share.is_main {
            common_height = Some(share.height);
            break;
        }
        branch.push(id);
        cursor = share.parent_id;
    }
    db::select_main(tx, common_height, &branch)?;
    Ok(())
}

fn measure_round(tx: &Transaction<'_>, share: &mut Share) -> rusqlite::Result<()> {
    let parent = share
        .parent_id
        .as_deref()
        .map(|id| db::share(tx, id))
        .transpose()?
        .flatten();
    share.height = parent.as_ref().map_or(0, |parent| parent.height + 1);
    share.segment = match parent {
        Some(parent) if !parent.is_block => parent.segment,
        parent => RoundSegment {
            complete: parent.is_some() || share.parent_id.is_none(),
            prev_block_id: parent.map(|parent| parent.work_id),
            work: 0.0,
            ratio: Some(0.0),
        },
    };
    share
        .segment
        .add_share(share.share_difficulty, share.grin_difficulty);
    for id in &share.uncles {
        match db::share(tx, id)? {
            Some(uncle) => share
                .segment
                .add_share(uncle.share_difficulty, uncle.grin_difficulty),
            None => share.segment.complete = false,
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "indexer_tests.rs"]
mod tests;
