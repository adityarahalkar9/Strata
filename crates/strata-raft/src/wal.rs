//! Durable on-disk Raft log and vote storage implementing `OpenRaft` `0.10.1` `RaftLogStorage`.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{self, File};
use std::future::{Future, ready};
use std::io::{self, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use openraft::OptionalSend;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{EntryOf, LogIdOf, VoteOf};
use serde::{Deserialize, Serialize};

use crate::types::StrataTypeConfig;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedWalState {
    vote: Option<VoteOf<StrataTypeConfig>>,
    last_purged_log_id: Option<LogIdOf<StrataTypeConfig>>,
    committed: Option<LogIdOf<StrataTypeConfig>>,
    entries: BTreeMap<u64, EntryOf<StrataTypeConfig>>,
}

/// Durable file-backed Raft journal store separating consensus state from `.seg` event logs.
///
/// Persists votes and log entries atomically with CRC32C verification via temp-file + `sync_all`
/// + close + rename for Windows 11 and Linux crash safety.
#[derive(Clone)]
pub struct RaftWalStore {
    dir: PathBuf,
    state: Arc<Mutex<PersistedWalState>>,
}

impl RaftWalStore {
    /// Opens or initializes a durable Raft WAL store inside `dir`.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let state_path = dir.join("raft_wal.bin");
        let state = if state_path.exists() {
            read_verified_state(&state_path)?
        } else {
            PersistedWalState::default()
        };
        Ok(Self {
            dir,
            state: Arc::new(Mutex::new(state)),
        })
    }

    fn persist(&self, state: &PersistedWalState) -> io::Result<()> {
        let body = serde_json::to_vec(state).map_err(io::Error::other)?;
        let crc = crc32c::crc32c(&body);
        let tmp_path = self.dir.join("raft_wal.bin.tmp");
        let final_path = self.dir.join("raft_wal.bin");

        {
            let mut file = File::create(&tmp_path)?;
            file.write_all(&crc.to_le_bytes())?;
            file.write_all(&body)?;
            file.sync_all()?;
        }

        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    }
}

fn read_verified_state(path: &Path) -> io::Result<PersistedWalState> {
    let raw = fs::read(path)?;
    if raw.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft_wal.bin truncated before CRC32C header",
        ));
    }
    let stored_crc = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let body = &raw[4..];
    let computed_crc = crc32c::crc32c(body);
    if stored_crc != computed_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "raft_wal.bin CRC32C mismatch: expected 0x{stored_crc:08x}, got 0x{computed_crc:08x}"
            ),
        ));
    }
    serde_json::from_slice(body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

impl RaftLogReader<StrataTypeConfig> for RaftWalStore {
    fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl Future<Output = Result<Vec<EntryOf<StrataTypeConfig>>, io::Error>> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ready(Ok(guard
            .entries
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect()))
    }

    fn read_vote(
        &mut self,
    ) -> impl Future<Output = Result<Option<VoteOf<StrataTypeConfig>>, io::Error>> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ready(Ok(guard.vote))
    }
}

impl RaftLogStorage<StrataTypeConfig> for RaftWalStore {
    type LogReader = Self;

    fn get_log_state(
        &mut self,
    ) -> impl Future<Output = Result<LogState<StrataTypeConfig>, io::Error>> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let last_log_id = guard
            .entries
            .values()
            .next_back()
            .map(|entry| entry.log_id)
            .or(guard.last_purged_log_id);
        ready(Ok(LogState {
            last_purged_log_id: guard.last_purged_log_id,
            last_log_id,
        }))
    }

    fn get_log_reader(&mut self) -> impl Future<Output = Self::LogReader> {
        ready(self.clone())
    }

    fn save_vote(
        &mut self,
        vote: &VoteOf<StrataTypeConfig>,
    ) -> impl Future<Output = Result<(), io::Error>> {
        let snapshot = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.vote = Some(*vote);
            guard.clone()
        };
        ready(self.persist(&snapshot))
    }

    fn save_committed(
        &mut self,
        committed: Option<LogIdOf<StrataTypeConfig>>,
    ) -> impl Future<Output = Result<(), io::Error>> {
        let snapshot = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.committed = committed;
            guard.clone()
        };
        ready(self.persist(&snapshot))
    }

    fn read_committed(
        &mut self,
    ) -> impl Future<Output = Result<Option<LogIdOf<StrataTypeConfig>>, io::Error>> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ready(Ok(guard.committed))
    }

    fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<StrataTypeConfig>,
    ) -> impl Future<Output = Result<(), io::Error>>
    where
        I: IntoIterator<Item = EntryOf<StrataTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let snapshot = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for entry in entries {
                guard.entries.insert(entry.log_id.index(), entry);
            }
            guard.clone()
        };
        let res = match self.persist(&snapshot) {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(err) => {
                let io_err = io::Error::new(err.kind(), err.to_string());
                callback.io_completed(Err(io_err));
                Err(err)
            }
        };
        ready(res)
    }

    fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<StrataTypeConfig>>,
    ) -> impl Future<Output = Result<(), io::Error>> {
        let snapshot = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(id) = last_log_id {
                let start = id.index().saturating_add(1);
                guard.entries.split_off(&start);
            } else {
                guard.entries.clear();
            }
            guard.clone()
        };
        ready(self.persist(&snapshot))
    }

    fn purge(
        &mut self,
        log_id: LogIdOf<StrataTypeConfig>,
    ) -> impl Future<Output = Result<(), io::Error>> {
        let snapshot = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.last_purged_log_id = Some(log_id);
            let keep_from = log_id.index().saturating_add(1);
            let kept = guard.entries.split_off(&keep_from);
            guard.entries = kept;
            guard.clone()
        };
        ready(self.persist(&snapshot))
    }
}
