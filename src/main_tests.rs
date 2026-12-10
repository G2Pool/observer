use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

#[path = "pool_api_mock.rs"]
pub mod pool_api_mock;

pub struct TestDir(PathBuf);

impl TestDir {
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/observer-tests");
        fs::create_dir_all(&base).unwrap();
        loop {
            let index = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = base.join(format!("{}-{index}", std::process::id()));
            match fs::create_dir(&dir) {
                Ok(()) => return Self(dir),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("creating test directory: {error}"),
            }
        }
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("removing test directory {}: {error}", self.0.display());
        }
    }
}

pub fn id(num: u64) -> String {
    format!("{num:064x}")
}

pub fn account(num: u64) -> String {
    format!("02{num:064x}")
}

pub fn share(num: u64, parent: Option<u64>, difficulty: u64) -> crate::db::Share {
    crate::db::Share {
        work_id: id(num),
        height: 0,
        parent_id: parent.map(id),
        uncles: Vec::new(),
        anchor_height: 10,
        anchor_hash: id(102),
        timestamp: 1_700_000_000 + num as i64 * 10,
        share_difficulty: difficulty,
        grin_difficulty: 100,
        account: account(0xabc),
        is_block: false,
        is_main: false,
        fees: Some(0),
        finder_value: 59_000_000_000,
        segment: crate::db::RoundSegment {
            complete: true,
            ratio: Some(0.0),
            ..Default::default()
        },
    }
}

pub fn block(num: u64, height: u64, effort_pct: Option<f64>) -> crate::db::Block {
    crate::db::Block {
        work_id: id(num),
        grin_height: height,
        grin_hash: id(num + 500),
        finder_account: account(0xabc),
        effort_pct,
        total_reward: Some(60_000_000_013),
        fees: Some(13),
        winners_count: None,
        timestamp: 1_700_000_000 + num as i64 * 60,
        status: crate::db::BlockStatus::Orphaned,
        confirmations: 0,
    }
}
