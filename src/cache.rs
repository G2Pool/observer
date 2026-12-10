use crate::{api::Snapshot, db::BlockId, html};
use axum::{body::Bytes, http::HeaderValue};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, RwLock},
};

const DETAIL_CAP: usize = 1_024;

fn etag_hash(body: &[u8]) -> u128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    body.iter().fold(OFFSET, |hash, &byte| {
        (hash ^ u128::from(byte)).wrapping_mul(PRIME)
    })
}

#[derive(Clone)]
pub struct Page {
    pub body: Bytes,
    pub content_type: &'static str,
    pub etag: HeaderValue,
}

impl Page {
    fn new(body: Bytes, content_type: &'static str) -> Self {
        let hash = etag_hash(&body);
        let etag = HeaderValue::from_str(&format!("\"{hash:032x}\"")).expect("hexadecimal ETag");
        Self {
            body,
            content_type,
            etag,
        }
    }

    pub fn html(body: String) -> Self {
        Self::new(body.into(), "text/html; charset=utf-8")
    }

    pub fn json(value: &impl serde::Serialize) -> serde_json::Result<Self> {
        Ok(Self::new(
            serde_json::to_vec(value)?.into(),
            "application/json",
        ))
    }
}

pub struct CachedSite {
    pub revision: u64,
    pub snapshot: Snapshot,
    pub context: html::Context,
    html: [Page; 6],
    json: [Page; 6],
}

#[derive(Clone, Copy)]
pub enum Hot {
    Home,
    Shares,
    Blocks,
    Miners,
    Diagnostics,
    Api,
    Health,
    Pool,
    Window,
    ApiShares,
    ApiBlocks,
    ApiDiagnostics,
}

impl CachedSite {
    fn render(
        snapshot: Snapshot,
        context: html::Context,
        revision: u64,
    ) -> serde_json::Result<Self> {
        Ok(Self {
            revision,
            html: [
                Page::html(html::home(&context, &snapshot)),
                Page::html(html::shares(
                    &context,
                    &snapshot.shares,
                    &snapshot.diagnostics,
                )),
                Page::html(html::blocks(
                    &context,
                    &snapshot.blocks,
                    &snapshot.diagnostics,
                )),
                Page::html(html::miners(&context, &snapshot.window)),
                Page::html(html::api(&context)),
                Page::html(html::diagnostics(&context, &snapshot.diagnostics)),
            ],
            json: [
                Page::json(&snapshot.health)?,
                Page::json(&snapshot.pool)?,
                Page::json(&snapshot.window)?,
                Page::json(&snapshot.shares)?,
                Page::json(&snapshot.blocks)?,
                Page::json(&snapshot.diagnostics)?,
            ],
            snapshot,
            context,
        })
    }

    pub fn page(&self, route: Hot) -> &Page {
        match route {
            Hot::Home => &self.html[0],
            Hot::Shares => &self.html[1],
            Hot::Blocks => &self.html[2],
            Hot::Miners => &self.html[3],
            Hot::Api => &self.html[4],
            Hot::Diagnostics => &self.html[5],
            Hot::Health => &self.json[0],
            Hot::Pool => &self.json[1],
            Hot::Window => &self.json[2],
            Hot::ApiShares => &self.json[3],
            Hot::ApiBlocks => &self.json[4],
            Hot::ApiDiagnostics => &self.json[5],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DetailKey {
    Miner(String),
    Share(String),
    Block(BlockId),
}

pub struct DetailPages {
    pub html: Page,
    pub json: Page,
}

#[derive(Default)]
struct DetailCache {
    revision: u64,
    order: VecDeque<DetailKey>,
    entries: HashMap<DetailKey, Arc<DetailPages>>,
}

impl DetailCache {
    fn insert(&mut self, key: DetailKey, pages: Arc<DetailPages>) {
        if self.entries.contains_key(&key) {
            return;
        }
        if self.entries.len() == DETAIL_CAP {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, pages);
    }
}

pub struct Site {
    current: RwLock<Arc<CachedSite>>,
    details: Mutex<DetailCache>,
}

impl Site {
    pub fn new(snapshot: Snapshot) -> serde_json::Result<Self> {
        let context = html::Context::new(&snapshot.pool, &snapshot.health);
        Ok(Self {
            current: RwLock::new(Arc::new(CachedSite::render(snapshot, context, 0)?)),
            details: Mutex::new(DetailCache::default()),
        })
    }

    pub fn current(&self) -> Arc<CachedSite> {
        self.current.read().expect("site cache").clone()
    }

    // The indexer is the sole publisher. Rendering happens outside the locks.
    pub fn publish(&self, snapshot: Snapshot) -> serde_json::Result<()> {
        let current = self.current();
        let context = html::Context::new(&snapshot.pool, &snapshot.health);
        let detail_changed = current.snapshot.pool.tip_id != snapshot.pool.tip_id
            || current.snapshot.archive_revision != snapshot.archive_revision
            || current.snapshot.window != snapshot.window
            || !current.context.same_chrome(&context);
        let next = Arc::new(CachedSite::render(
            snapshot,
            context,
            current.revision + u64::from(detail_changed),
        )?);
        let mut details = self.details.lock().expect("detail cache");
        if detail_changed {
            *details = DetailCache {
                revision: next.revision,
                ..DetailCache::default()
            };
        }
        *self.current.write().expect("site cache") = next;
        Ok(())
    }

    pub fn detail(&self, revision: u64, key: &DetailKey) -> Option<Arc<DetailPages>> {
        let cache = self.details.lock().expect("detail cache");
        (cache.revision == revision)
            .then(|| cache.entries.get(key).cloned())
            .flatten()
    }

    pub fn save_detail(&self, revision: u64, key: DetailKey, pages: Arc<DetailPages>) {
        let mut cache = self.details.lock().expect("detail cache");
        if cache.revision == revision {
            cache.insert(key, pages);
        }
    }
}
