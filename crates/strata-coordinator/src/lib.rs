//! Consumer group coordination, partition rebalancing, and generation-fenced offset commits.
//!
//! Committed offsets always represent the **next offset to consume**.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use strata_core::{EventOffset, ExplanationReason, OperationalExplanation, PartitionId};
use thiserror::Error;

/// Convenience result alias for consumer group coordinator operations.
pub type CoordinatorResult<T> = std::result::Result<T, CoordinatorError>;

/// Errors returned by consumer group coordination and offset commit operations.
#[derive(Debug, Error)]
pub enum CoordinatorError {
    /// Member supplied a stale group generation (fenced after a rebalance).
    #[error("stale consumer generation {provided} (current: {current})")]
    StaleGeneration {
        /// Generation sent by the consumer.
        provided: u32,
        /// Authoritative group generation.
        current: u32,
        /// Structured causal explanation.
        explanation: Box<OperationalExplanation>,
    },

    /// Consumer is not a registered member of the group.
    #[error("unknown member '{member_id}' in group '{group_id}'")]
    UnknownMember {
        /// Consumer group identifier.
        group_id: String,
        /// Unrecognized member identifier.
        member_id: String,
    },

    /// Consumer attempted to commit an offset for a partition it does not currently own.
    #[error("member '{member_id}' is not assigned partition {topic}[{partition}]")]
    UnauthorizedPartition {
        /// Consumer member identifier.
        member_id: String,
        /// Topic name.
        topic: String,
        /// Partition index.
        partition: u32,
    },

    /// Attempted an administrative offset reset while active consumers are still connected.
    #[error("cannot reset offsets for active group '{group_id}' without force override")]
    ActiveGroupResetBlocked {
        /// Consumer group identifier.
        group_id: String,
        /// Structured causal explanation.
        explanation: Box<OperationalExplanation>,
    },

    /// Persistence I/O failure.
    #[error("coordinator persistence error: {0}")]
    Persistence(String),
}

/// Strategy for distributing topic partitions across active consumer group members.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssignmentStrategy {
    /// Assigns contiguous ranges of partitions per topic to each member.
    #[default]
    Range,
    /// Interleaves `(topic, partition)` pairs round-robin across sorted member IDs.
    RoundRobin,
}

/// Active member record inside a consumer group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMember {
    /// Unique consumer member identity.
    pub member_id: String,
    /// Subscribed topic names.
    pub subscriptions: BTreeSet<String>,
    /// Last heartbeat timestamp in UTC epoch milliseconds.
    pub last_heartbeat_ms: i64,
    /// Assigned `(topic, partition)` pairs for the current generation.
    pub assignments: Vec<(String, PartitionId)>,
}

/// Replicated/persisted state of a single consumer group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroup {
    /// Consumer group identifier.
    pub group_id: String,
    /// Monotonically increasing generation counter incremented on every rebalance.
    pub generation_id: u32,
    /// Partition assignment strategy.
    pub strategy: AssignmentStrategy,
    /// Active members indexed by `member_id`.
    pub members: BTreeMap<String, GroupMember>,
    /// Committed offsets keyed by `topic -> partition -> EventOffset` = **next offset to consume**.
    pub committed_offsets: BTreeMap<String, BTreeMap<u32, EventOffset>>,
}

/// Durable coordinator managing multiple consumer groups and atomic offset checkpoints.
pub struct GroupCoordinator {
    data_dir: PathBuf,
    groups: BTreeMap<String, ConsumerGroup>,
}

impl GroupCoordinator {
    /// Opens or initializes `groups.json` inside `data_dir`.
    pub fn open(data_dir: impl AsRef<Path>) -> CoordinatorResult<Self> {
        let dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        let path = dir.join("groups.json");
        let groups = if path.exists() {
            let raw = fs::read_to_string(&path)
                .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
            serde_json::from_str(&raw).map_err(|e| CoordinatorError::Persistence(e.to_string()))?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            data_dir: dir,
            groups,
        })
    }

    /// Registers or updates a member in `group_id`, triggers a rebalance, and returns `(generation, assignments)`.
    pub fn join_group(
        &mut self,
        group_id: &str,
        member_id: &str,
        subscriptions: BTreeSet<String>,
        strategy: AssignmentStrategy,
        topic_partitions: &BTreeMap<String, u32>,
        now_ms: i64,
    ) -> CoordinatorResult<(u32, Vec<(String, PartitionId)>)> {
        let group = self
            .groups
            .entry(group_id.to_owned())
            .or_insert_with(|| ConsumerGroup {
                group_id: group_id.to_owned(),
                generation_id: 0,
                strategy,
                members: BTreeMap::new(),
                committed_offsets: BTreeMap::new(),
            });

        group.members.insert(
            member_id.to_owned(),
            GroupMember {
                member_id: member_id.to_owned(),
                subscriptions,
                last_heartbeat_ms: now_ms,
                assignments: Vec::new(),
            },
        );
        rebalance_group(group, topic_partitions);
        let generation = group.generation_id;
        let assigned = group
            .members
            .get(member_id)
            .map_or_else(Vec::new, |m| m.assignments.clone());
        self.save_atomic()?;
        Ok((generation, assigned))
    }

    /// Records a consumer heartbeat, rejecting stale generations.
    pub fn heartbeat(
        &mut self,
        group_id: &str,
        member_id: &str,
        generation_id: u32,
        now_ms: i64,
    ) -> CoordinatorResult<()> {
        let group = self.get_group_mut(group_id, member_id)?;
        check_generation(group, generation_id)?;
        let member =
            group
                .members
                .get_mut(member_id)
                .ok_or_else(|| CoordinatorError::UnknownMember {
                    group_id: group_id.to_owned(),
                    member_id: member_id.to_owned(),
                })?;
        member.last_heartbeat_ms = now_ms;
        Ok(())
    }

    /// Evicts members whose heartbeat exceeded `session_timeout_ms` and rebalances if needed.
    ///
    /// Returns the list of evicted `member_id`s.
    pub fn expire_stale_members(
        &mut self,
        group_id: &str,
        topic_partitions: &BTreeMap<String, u32>,
        now_ms: i64,
        session_timeout_ms: i64,
    ) -> CoordinatorResult<Vec<String>> {
        let Some(group) = self.groups.get_mut(group_id) else {
            return Ok(Vec::new());
        };
        let expired: Vec<String> = group
            .members
            .iter()
            .filter(|(_, m)| now_ms.saturating_sub(m.last_heartbeat_ms) > session_timeout_ms)
            .map(|(id, _)| id.clone())
            .collect();
        if expired.is_empty() {
            return Ok(Vec::new());
        }
        for id in &expired {
            group.members.remove(id);
        }
        rebalance_group(group, topic_partitions);
        self.save_atomic()?;
        Ok(expired)
    }

    /// Commits `next_offset` for `(topic, partition)` after enforcing generation and ownership fencing.
    pub fn commit_offset(
        &mut self,
        group_id: &str,
        member_id: &str,
        generation_id: u32,
        topic: &str,
        partition: PartitionId,
        next_offset: EventOffset,
    ) -> CoordinatorResult<()> {
        let group = self.get_group_mut(group_id, member_id)?;
        check_generation(group, generation_id)?;
        let member =
            group
                .members
                .get(member_id)
                .ok_or_else(|| CoordinatorError::UnknownMember {
                    group_id: group_id.to_owned(),
                    member_id: member_id.to_owned(),
                })?;
        let owns_partition = member
            .assignments
            .iter()
            .any(|(t, p)| t == topic && *p == partition);
        if !owns_partition {
            return Err(CoordinatorError::UnauthorizedPartition {
                member_id: member_id.to_owned(),
                topic: topic.to_owned(),
                partition: partition.as_u32(),
            });
        }
        group
            .committed_offsets
            .entry(topic.to_owned())
            .or_default()
            .insert(partition.as_u32(), next_offset);
        self.save_atomic()?;
        Ok(())
    }

    /// Returns the committed next offset to consume for `(group_id, topic, partition)`.
    #[must_use]
    pub fn committed_offset(
        &self,
        group_id: &str,
        topic: &str,
        partition: PartitionId,
    ) -> Option<EventOffset> {
        self.groups
            .get(group_id)?
            .committed_offsets
            .get(topic)?
            .get(&partition.as_u32())
            .copied()
    }

    /// Administrative offset reset; blocked if active members exist unless `force` is `true`.
    pub fn reset_offset(
        &mut self,
        group_id: &str,
        topic: &str,
        partition: PartitionId,
        target_offset: EventOffset,
        force: bool,
    ) -> CoordinatorResult<()> {
        let Some(group) = self.groups.get_mut(group_id) else {
            return Ok(());
        };
        if !group.members.is_empty() && !force {
            let exp = OperationalExplanation::new(
                ExplanationReason::WriteRejected,
                format!(
                    "Refused to reset offsets for active consumer group '{group_id}' ({} members)",
                    group.members.len()
                ),
            )
            .with_action("Stop consumers first, use dedicated replay, or pass --force");
            return Err(CoordinatorError::ActiveGroupResetBlocked {
                group_id: group_id.to_owned(),
                explanation: Box::new(exp),
            });
        }
        group
            .committed_offsets
            .entry(topic.to_owned())
            .or_default()
            .insert(partition.as_u32(), target_offset);
        self.save_atomic()?;
        Ok(())
    }

    /// Returns a read-only snapshot of a consumer group.
    #[must_use]
    pub fn get_group(&self, group_id: &str) -> Option<&ConsumerGroup> {
        self.groups.get(group_id)
    }

    fn get_group_mut(
        &mut self,
        group_id: &str,
        member_id: &str,
    ) -> CoordinatorResult<&mut ConsumerGroup> {
        self.groups
            .get_mut(group_id)
            .ok_or_else(|| CoordinatorError::UnknownMember {
                group_id: group_id.to_owned(),
                member_id: member_id.to_owned(),
            })
    }

    fn save_atomic(&self) -> CoordinatorResult<()> {
        let encoded = serde_json::to_vec_pretty(&self.groups)
            .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        let tmp_path = self.data_dir.join("groups.json.tmp");
        let final_path = self.data_dir.join("groups.json");
        {
            let mut file = File::create(&tmp_path)
                .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
            file.write_all(&encoded)
                .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
            file.sync_all()
                .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        }
        fs::rename(&tmp_path, &final_path)
            .map_err(|e| CoordinatorError::Persistence(e.to_string()))?;
        Ok(())
    }
}

fn check_generation(group: &ConsumerGroup, provided: u32) -> CoordinatorResult<()> {
    if provided != group.generation_id {
        let exp = OperationalExplanation::new(
            ExplanationReason::ConsumerRebalanced,
            format!(
                "Consumer generation {provided} is stale; group '{}' is at generation {}",
                group.group_id, group.generation_id
            ),
        )
        .with_action("Rejoin the consumer group to receive updated partition assignments");
        return Err(CoordinatorError::StaleGeneration {
            provided,
            current: group.generation_id,
            explanation: Box::new(exp),
        });
    }
    Ok(())
}

fn rebalance_group(group: &mut ConsumerGroup, topic_partitions: &BTreeMap<String, u32>) {
    group.generation_id = group.generation_id.saturating_add(1);
    for member in group.members.values_mut() {
        member.assignments.clear();
    }
    if group.members.is_empty() {
        return;
    }

    match group.strategy {
        AssignmentStrategy::Range => {
            for (topic, &pcount) in topic_partitions {
                let subscribers: Vec<String> = group
                    .members
                    .iter()
                    .filter(|(_, m)| m.subscriptions.contains(topic))
                    .map(|(id, _)| id.clone())
                    .collect();
                if subscribers.is_empty() {
                    continue;
                }
                let n = subscribers.len();
                let total = pcount as usize;
                let base = total / n;
                let rem = total % n;
                let mut cursor = 0usize;
                for (i, mid) in subscribers.iter().enumerate() {
                    let take = base + usize::from(i < rem);
                    if let Some(member) = group.members.get_mut(mid) {
                        for pid in cursor..(cursor + take) {
                            if let Ok(p) = u32::try_from(pid) {
                                member
                                    .assignments
                                    .push((topic.clone(), PartitionId::new(p)));
                            }
                        }
                    }
                    cursor += take;
                }
            }
        }
        AssignmentStrategy::RoundRobin => {
            let member_ids: Vec<String> = group.members.keys().cloned().collect();
            let mut rr = 0usize;
            for (topic, &pcount) in topic_partitions {
                for pid in 0..pcount {
                    for _ in 0..member_ids.len() {
                        let mid = &member_ids[rr % member_ids.len()];
                        rr = rr.wrapping_add(1);
                        if let Some(member) = group.members.get_mut(mid)
                            && member.subscriptions.contains(topic)
                        {
                            member
                                .assignments
                                .push((topic.clone(), PartitionId::new(pid)));
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use strata_testkit::TestWorkspace;

    use super::*;

    #[test]
    fn rebalances_fences_stale_generations_and_persists_committed_offsets() {
        let ws = TestWorkspace::new("coordinator").unwrap();
        let topics = BTreeMap::from([("events".to_owned(), 4u32)]);
        let subs = BTreeSet::from(["events".to_owned()]);

        let mut coord = GroupCoordinator::open(ws.path()).unwrap();
        let (gen1, a1) = coord
            .join_group(
                "g1",
                "c1",
                subs.clone(),
                AssignmentStrategy::Range,
                &topics,
                1000,
            )
            .unwrap();
        assert_eq!(gen1, 1);
        assert_eq!(a1.len(), 4);

        let (gen2, a2) = coord
            .join_group("g1", "c2", subs, AssignmentStrategy::Range, &topics, 1000)
            .unwrap();
        assert_eq!(gen2, 2);
        assert_eq!(a2.len(), 2);

        let stale = coord.commit_offset(
            "g1",
            "c1",
            1,
            "events",
            PartitionId::new(0),
            EventOffset::new(5),
        );
        assert!(matches!(
            stale,
            Err(CoordinatorError::StaleGeneration {
                provided: 1,
                current: 2,
                ..
            })
        ));

        coord
            .commit_offset(
                "g1",
                "c1",
                2,
                "events",
                PartitionId::new(0),
                EventOffset::new(10),
            )
            .unwrap();

        assert!(matches!(
            coord.reset_offset(
                "g1",
                "events",
                PartitionId::new(0),
                EventOffset::ZERO,
                false
            ),
            Err(CoordinatorError::ActiveGroupResetBlocked { .. })
        ));

        let expired = coord
            .expire_stale_members("g1", &topics, 10_000, 5_000)
            .unwrap();
        assert_eq!(expired, vec!["c1".to_owned(), "c2".to_owned()]);

        let reopened = GroupCoordinator::open(ws.path()).unwrap();
        assert_eq!(
            reopened.committed_offset("g1", "events", PartitionId::new(0)),
            Some(EventOffset::new(10))
        );
    }
}
