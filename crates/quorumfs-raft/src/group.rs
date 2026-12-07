use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::{ClientWriteError, Fatal, RaftError};
use openraft::vote::RaftLeaderId;
use openraft::{
    BasicNode, ChangeMembers, Config, RaftMetrics, ReadPolicy, ServerState, SnapshotPolicy,
};
use quorumfs_transport::{MAX_MESSAGE_BYTES, Transport};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::network::{GroupRouter, RaftNetwork};
use crate::state_machine::GroupStore;
use crate::{
    Command, GroupConfig, GroupId, LogId, MemLogStore, RaftNodeId, Snapshot, SnapshotMeta,
    StateMachine, StoredMembership, Vote,
};

type Raft<S> = openraft::Raft<GroupConfig, GroupStore<S>>;

/// Timing and size limits of one group.
#[derive(Clone, Debug)]
pub struct GroupSettings {
    /// How often the leader heartbeats.
    pub heartbeat: Duration,
    /// Followers start an election after a random wait in this range without a heartbeat.
    pub election_timeout: (Duration, Duration),
    /// Snapshot (and purge the log) once unpurged entries hold half this many bytes.
    pub log_cap_bytes: usize,
    /// Also snapshot after this many entries, if set.
    pub snapshot_every: Option<u64>,
    /// The largest command the group takes, in bytes. The leader sends fewer entries per
    /// message the larger this is, so a message stays under the transport's limit.
    pub max_entry_bytes: u64,
    /// Name in openraft's logs and errors.
    pub name: String,
    /// The `group` label on this group's metrics, such as `control` or `namespace`.
    pub metrics_label: &'static str,
}

impl Default for GroupSettings {
    fn default() -> Self {
        Self {
            heartbeat: Duration::from_millis(100),
            election_timeout: (Duration::from_millis(500), Duration::from_millis(1000)),
            log_cap_bytes: 16 << 20,
            snapshot_every: None,
            max_entry_bytes: 16 << 10,
            name: "quorumfs".into(),
            metrics_label: "group",
        }
    }
}

/// Why a group call failed.
#[derive(Debug, thiserror::Error)]
pub enum GroupError {
    /// This node isn't the leader. The write wasn't appended: it is safe to send it to
    /// `leader`, if one is known.
    #[error("not the leader (leader: {leader:?})")]
    NotLeader {
        /// The leader's Raft node id, if known.
        leader: Option<RaftNodeId>,
        /// The leader's data address, if known.
        addr: Option<SocketAddr>,
    },
    /// Leadership changed after the write was appended. It may or may not commit.
    #[error("leadership changed; the write may or may not commit")]
    Indeterminate,
    /// The group refused a membership change.
    #[error("membership change refused: {0}")]
    Membership(String),
    /// The group stopped, after shutdown or a fatal error.
    #[error("group stopped: {0}")]
    Stopped(String),
    /// The settings are invalid.
    #[error("invalid group settings: {0}")]
    Config(String),
}

impl From<Fatal<GroupConfig>> for GroupError {
    fn from(fatal: Fatal<GroupConfig>) -> Self {
        GroupError::Stopped(fatal.to_string())
    }
}

fn forward(leader: Option<RaftNodeId>, node: Option<&BasicNode>) -> GroupError {
    GroupError::NotLeader {
        leader,
        addr: node.and_then(|n| n.addr.parse().ok()),
    }
}

impl From<RaftError<GroupConfig, ClientWriteError<GroupConfig>>> for GroupError {
    fn from(error: RaftError<GroupConfig, ClientWriteError<GroupConfig>>) -> Self {
        match error {
            RaftError::Fatal(fatal) => fatal.into(),
            RaftError::APIError(ClientWriteError::ForwardToLeader(f)) => {
                forward(f.leader_id, f.leader_node.as_ref())
            }
            RaftError::APIError(ClientWriteError::LogEntryDiscarded(_)) => {
                GroupError::Indeterminate
            }
            RaftError::APIError(e) => GroupError::Membership(e.to_string()),
        }
    }
}

/// A group's membership and leadership, as this node last saw them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupStatus {
    /// This node's id in the group.
    pub id: RaftNodeId,
    /// Whether this node leads the group.
    pub is_leader: bool,
    /// The current leader, if known.
    pub leader: Option<RaftNodeId>,
    /// The current term.
    pub term: u64,
    /// Voting members.
    pub voters: BTreeSet<RaftNodeId>,
    /// Non-voting members.
    pub learners: BTreeSet<RaftNodeId>,
    /// Every member's address.
    pub addrs: BTreeMap<RaftNodeId, SocketAddr>,
    /// The index of the last applied entry.
    pub applied: Option<u64>,
    /// The index of the last entry in this node's log, committed or not.
    pub last_log: Option<u64>,
    /// Whether the membership is settled: one voter set, not a joint one, and committed.
    /// A membership change is in progress otherwise.
    pub settled: bool,
    /// Set once the group has stopped, with the reason.
    pub stopped: Option<String>,
}

impl GroupStatus {
    fn from_metrics(m: &RaftMetrics<GroupConfig>) -> Self {
        let membership = m.membership_config.membership();
        Self {
            id: m.id,
            is_leader: m.state == ServerState::Leader,
            leader: m.current_leader,
            term: m.current_term,
            voters: membership.voter_ids().collect(),
            learners: membership.non_write_voter_ids().collect(),
            addrs: membership
                .nodes()
                .filter_map(|(id, node)| Some((*id, node.addr.parse().ok()?)))
                .collect(),
            applied: m.last_applied.map(|id| id.index),
            last_log: m.last_log_index,
            settled: membership.get_joint_config().len() <= 1
                && m.membership_config.log_id().map(|id| id.index)
                    <= m.last_applied.map(|id| id.index),
            stopped: m.running_state.as_ref().err().map(|e| e.to_string()),
        }
    }
}

/// One running Raft group on this node.
pub struct Group<S: StateMachine> {
    group: GroupId,
    id: RaftNodeId,
    raft: Raft<S>,
    store: GroupStore<S>,
    log: MemLogStore,
    router: GroupRouter,
    status: watch::Receiver<GroupStatus>,
    watcher: JoinHandle<()>,
}

impl<S: StateMachine> Group<S> {
    /// Start this node's replica of `group` as `id`, empty, and register it with `router`.
    /// It does nothing until [`initialize`](Self::initialize) here or a leader adds it.
    pub async fn start<T: Transport>(
        group: GroupId,
        id: RaftNodeId,
        state: S,
        transport: T,
        router: &GroupRouter,
        settings: GroupSettings,
    ) -> Result<Self, GroupError> {
        let config = Config {
            cluster_name: settings.name.clone(),
            heartbeat_interval: settings.heartbeat.as_millis() as u64,
            election_timeout_min: settings.election_timeout.0.as_millis() as u64,
            election_timeout_max: settings.election_timeout.1.as_millis() as u64,
            enable_pre_vote: Some(true),
            snapshot_policy: match settings.snapshot_every {
                Some(n) => SnapshotPolicy::LogsSinceLast(n),
                None => SnapshotPolicy::Never,
            },
            // Followers that lag past a snapshot get the snapshot: the log stays small.
            max_in_snapshot_log_to_keep: 0,
            // Half the transport's limit, in entries as large as the group takes.
            max_payload_entries: (MAX_MESSAGE_BYTES as u64 / 2 / settings.max_entry_bytes.max(1))
                .clamp(1, 300),
            install_snapshot_timeout: 10_000,
            ..Default::default()
        };
        let config = Arc::new(
            config
                .validate()
                .map_err(|e| GroupError::Config(e.to_string()))?,
        );
        let store = GroupStore::new(state);
        let log = MemLogStore::new();
        let network = RaftNetwork::<T, S>::new(transport, group);
        let raft = Raft::new(id, config, network, log.clone(), store.clone())
            .await
            .map_err(|e| GroupError::Config(e.to_string()))?;
        // Read before anything can start an election (`initialize`, or a leader reaching
        // this replica through the router): the watcher may first run after one, and
        // counts only the terms past this.
        let initial = GroupStatus::from_metrics(&raft.metrics().borrow_watched());
        let term = raft.metrics().borrow_watched().current_term;
        router.register(group, id, raft.clone());

        let (tx, status) = watch::channel(initial);
        let watcher = tokio::spawn(watch_group(
            raft.clone(),
            log.clone(),
            settings.log_cap_bytes,
            settings.metrics_label,
            term,
            tx,
        ));

        Ok(Self {
            group,
            id,
            raft,
            store,
            log,
            router: router.clone(),
            status,
            watcher,
        })
    }

    /// This node's id in the group.
    pub fn id(&self) -> RaftNodeId {
        self.id
    }

    /// Which group this is.
    pub fn group_id(&self) -> GroupId {
        self.group
    }

    /// Make a new group whose voters are `members`. Call it on one node only, once.
    pub async fn initialize(
        &self,
        members: BTreeMap<RaftNodeId, SocketAddr>,
    ) -> Result<(), GroupError> {
        let nodes: BTreeMap<RaftNodeId, BasicNode> = members
            .into_iter()
            .map(|(id, addr)| (id, BasicNode::new(addr.to_string())))
            .collect();
        self.raft.initialize(nodes).await.map_err(|e| match e {
            RaftError::Fatal(fatal) => fatal.into(),
            RaftError::APIError(e) => GroupError::Membership(e.to_string()),
        })
    }

    /// Replicate `command` and return its log index and the state machine's reply, once
    /// applied here.
    pub async fn write(&self, command: Vec<u8>) -> Result<(u64, Vec<u8>), GroupError> {
        let response = self.raft.client_write(Command(command)).await?;
        Ok((response.log_id.index, response.data.0))
    }

    /// Add `id` at `addr` as a learner, and wait until it has caught up.
    pub async fn add_learner(&self, id: RaftNodeId, addr: SocketAddr) -> Result<(), GroupError> {
        self.raft
            .add_learner(id, BasicNode::new(addr.to_string()), true)
            .await?;
        Ok(())
    }

    /// Make `voters` the voting members. Voters must be members already (learners), and
    /// removed voters stop being members.
    pub async fn change_voters(&self, voters: BTreeSet<RaftNodeId>) -> Result<(), GroupError> {
        self.raft
            .change_membership(ChangeMembers::ReplaceAllVoters(voters), false)
            .await?;
        Ok(())
    }

    /// Make this replica, of a group no node has initialized, the group's only voter,
    /// holding `snapshot` as the state at log index `index`. For starting a group again
    /// from a survivor's state: its next entries follow on from `index`.
    pub async fn seed(
        &self,
        addr: SocketAddr,
        index: u64,
        snapshot: S::Snapshot,
    ) -> Result<(), GroupError> {
        // As `initialize` does: this node's vote committed for leader (term 0, itself), and
        // the state as if that leader had written it. Then an election, at term 1, makes it
        // the leader for real: openraft takes the committed vote for leadership without one.
        let leader = openraft::vote::leader_id_adv::LeaderId {
            term: 0,
            node_id: self.id,
        };
        let log_id = LogId::new(leader, index);
        let membership = openraft::Membership::new(
            vec![BTreeSet::from([self.id])],
            BTreeMap::from([(self.id, BasicNode::new(addr.to_string()))]),
        )
        .map_err(|e| GroupError::Membership(e.to_string()))?;
        let meta = SnapshotMeta {
            last_log_id: Some(log_id),
            last_membership: StoredMembership::new(Some(log_id), membership),
        };
        let vote = Vote::new_committed(0, self.id);
        let response = self
            .raft
            .install_full_snapshot(vote, Snapshot { meta, snapshot })
            .await?;
        if response.vote != vote {
            return Err(GroupError::Membership(format!(
                "seeding refused: this replica has voted {}",
                response.vote
            )));
        }
        self.raft.trigger().elect(false).await?;
        Ok(())
    }

    /// The commands in this node's log after the last applied entry, with their indexes:
    /// appended, but not known to be committed.
    pub fn unapplied(&self) -> Vec<(u64, Vec<u8>)> {
        let applied = self.store.applied_index();
        self.log.normal_after(applied)
    }

    /// Remove non-voting members.
    pub async fn remove_learners(&self, learners: BTreeSet<RaftNodeId>) -> Result<(), GroupError> {
        self.raft
            .change_membership(ChangeMembers::RemoveNodes(learners), false)
            .await?;
        Ok(())
    }

    /// Confirm with a quorum that this node still leads, and wait until everything committed
    /// before the call has been applied here. A read of the state after this is linearizable.
    pub async fn ensure_leader(&self) -> Result<(), GroupError> {
        self.ensure_read(ReadPolicy::ReadIndex).await
    }

    /// As [`ensure_leader`](Self::ensure_leader), but under the leader lease when it is
    /// still valid: no round trip to a quorum. Safe only while clock drift and pauses stay
    /// within the election timeout. Falls back to a quorum round trip once the lease lapses.
    pub async fn ensure_leader_lease(&self) -> Result<(), GroupError> {
        match self.ensure_read(ReadPolicy::LeaseRead).await {
            Err(GroupError::NotLeader {
                leader: None,
                addr: None,
            }) => self.ensure_leader().await,
            other => other,
        }
    }

    async fn ensure_read(&self, policy: ReadPolicy) -> Result<(), GroupError> {
        self.raft
            .ensure_linearizable(policy)
            .await
            .map(|_| ())
            .map_err(|e| {
                if let Some(f) = e.forward_to_leader() {
                    return forward(f.leader_id, f.leader_node.as_ref());
                }
                match e {
                    RaftError::Fatal(fatal) => fatal.into(),
                    // The leader lost touch with a quorum: as good as not leading.
                    RaftError::APIError(_) => GroupError::NotLeader {
                        leader: None,
                        addr: None,
                    },
                }
            })
    }

    /// The term this node leads in, or `None` if it doesn't lead. Read from the Raft core's
    /// own metrics, so it is never behind [`status`](Self::status).
    pub fn leader_term(&self) -> Option<u64> {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        (m.state == ServerState::Leader).then_some(m.current_term)
    }

    /// The membership and leadership as this node last saw them.
    pub fn status(&self) -> GroupStatus {
        self.status.borrow().clone()
    }

    /// Watch the status change.
    pub fn watch(&self) -> watch::Receiver<GroupStatus> {
        self.status.clone()
    }

    /// Read the state this node has applied. Not linearizable on its own: call
    /// [`ensure_leader`](Self::ensure_leader) first for that.
    pub fn read<R>(&self, f: impl FnOnce(&S) -> R) -> R {
        self.store.read(f)
    }

    /// The index of the last entry applied here.
    pub fn applied_index(&self) -> Option<u64> {
        self.store.applied_index()
    }

    /// Bytes held by this node's unpurged log entries.
    pub fn log_bytes(&self) -> usize {
        self.log.bytes()
    }

    /// Ask this node, if it leads, to hand leadership to `to`.
    pub async fn transfer_leader(&self, to: RaftNodeId) -> Result<(), GroupError> {
        Ok(self.raft.trigger().transfer_leader(to).await?)
    }

    /// Snapshot now (and purge the log behind it).
    pub async fn snapshot(&self) -> Result<(), GroupError> {
        Ok(self.raft.trigger().snapshot().await?)
    }

    /// Stop this replica and stop answering its RPCs.
    pub async fn shutdown(&self) {
        self.router.unregister(self.group, self.id);
        self.watcher.abort();
        if let Err(e) = self.raft.shutdown().await {
            tracing::warn!(group = ?self.group, error = %e, "raft shutdown");
        }
    }
}

/// Publish status changes, count elections, and snapshot once the log holds half its cap.
async fn watch_group<S: StateMachine>(
    raft: Raft<S>,
    log: MemLogStore,
    log_cap_bytes: usize,
    metrics_label: &'static str,
    mut term: u64,
    tx: watch::Sender<GroupStatus>,
) {
    let elections = metrics::counter!("quorumfs_raft_elections_total", "group" => metrics_label);
    let mut metrics = raft.metrics();
    // The snapshot index when we last asked for a snapshot: don't ask again until it moves.
    let mut asked_at: Option<Option<u64>> = None;
    loop {
        let (status, snapshot) = {
            let m = metrics.borrow_and_update();
            // A newer term this node voted for itself in: it stood for election. Each
            // election is counted once, by its candidate, so sums across nodes add up.
            if m.current_term > term {
                term = m.current_term;
                if *m.vote.leader_id().node_id() == m.id {
                    elections.increment(1);
                }
            }
            (GroupStatus::from_metrics(&m), m.snapshot.map(|id| id.index))
        };
        let stopped = status.stopped.is_some();
        tx.send_if_modified(|current| {
            let changed = *current != status;
            *current = status;
            changed
        });
        if stopped {
            return;
        }
        if log.bytes() > log_cap_bytes / 2 && asked_at != Some(snapshot) {
            asked_at = Some(snapshot);
            if raft.trigger().snapshot().await.is_err() {
                return;
            }
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}
