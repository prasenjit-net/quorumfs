use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, OptionalSend};
use quorumfs_transport::{IncomingStream, STREAM_WINDOW, ServiceId, Transport};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::state_machine::{GroupStore, SnapshotBuilder, SnapshotData};
use crate::{GroupConfig, GroupId, LogId, RaftNodeId, Snapshot, SnapshotMeta, StateMachine, Vote};

/// The transport service that carries Raft RPCs for every group: requests, and streams
/// for snapshots.
pub const RAFT_SERVICE: ServiceId = ServiceId(1);

/// Slack added to openraft's soft deadline, so a reply that is just in time still arrives.
const DEADLINE_SLACK: Duration = Duration::from_millis(50);

#[derive(Serialize, Deserialize)]
struct Envelope {
    group: GroupId,
    target: RaftNodeId,
    call: Call,
}

#[derive(Serialize, Deserialize)]
enum Call {
    Append(AppendEntriesRequest<GroupConfig>),
    Vote(VoteRequest<GroupConfig>),
    PreVote(VoteRequest<GroupConfig>),
    TransferLeader(TransferLeaderRequest<GroupConfig>),
}

/// The first frame of a snapshot stream; the snapshot's records follow, one per frame.
#[derive(Serialize, Deserialize)]
struct SnapshotHeader {
    group: GroupId,
    target: RaftNodeId,
    vote: Vote,
    meta: SnapshotMeta,
}

/// `AppendResult` has no serde; this is its wire form.
#[derive(Serialize, Deserialize)]
enum AppendReply {
    Accepted(Option<LogId>),
    Conflict {
        log_id: LogId,
        hint: Option<Vec<LogId>>,
    },
    HigherVote(Vote),
}

impl From<AppendResult<GroupConfig>> for AppendReply {
    fn from(result: AppendResult<GroupConfig>) -> Self {
        match result {
            Ok(log_id) => AppendReply::Accepted(log_id),
            Err(AppendError::Conflict { log_id, hint }) => AppendReply::Conflict {
                log_id,
                hint: hint.map(|h| h.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => AppendReply::HigherVote(vote),
        }
    }
}

impl From<AppendReply> for AppendResult<GroupConfig> {
    fn from(reply: AppendReply) -> Self {
        match reply {
            AppendReply::Accepted(log_id) => Ok(log_id),
            AppendReply::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendReply::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}

#[derive(Serialize, Deserialize)]
enum Answer {
    Append(AppendReply),
    Vote(VoteResponse<GroupConfig>),
    Snapshot(SnapshotResponse<GroupConfig>),
    TransferLeader(TransferLeaderResponse<GroupConfig>),
    /// The receiver doesn't host this group under this node id, or its Raft failed.
    Refused(String),
}

/// A reason as an error, for openraft's error constructors.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Reason(String);

fn unreachable(reason: impl ToString) -> RPCError<GroupConfig> {
    RPCError::Unreachable(Unreachable::new(&Reason(reason.to_string())))
}

/// Creates clients that send one group's Raft RPCs over the node's transport.
pub struct RaftNetwork<T, S> {
    transport: T,
    group: GroupId,
    state: PhantomData<fn() -> S>,
}

impl<T: Transport, S: StateMachine> RaftNetwork<T, S> {
    /// RPCs for `group`, sent over `transport`.
    pub fn new(transport: T, group: GroupId) -> Self {
        Self {
            transport,
            group,
            state: PhantomData,
        }
    }
}

impl<T: Transport, S: StateMachine> RaftNetworkFactory<GroupConfig> for RaftNetwork<T, S> {
    type Network = RaftClient<T, S>;

    async fn new_client(&mut self, target: RaftNodeId, node: &BasicNode) -> RaftClient<T, S> {
        RaftClient {
            transport: self.transport.clone(),
            group: self.group,
            target,
            addr: node.addr.parse().ok(),
            state: PhantomData,
        }
    }
}

/// Sends Raft RPCs to one peer of one group.
pub struct RaftClient<T, S> {
    transport: T,
    group: GroupId,
    target: RaftNodeId,
    addr: Option<SocketAddr>,
    state: PhantomData<fn() -> S>,
}

/// Aborts a task when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T: Transport, S: StateMachine> RaftClient<T, S> {
    async fn call(&self, call: Call, timeout: Duration) -> Result<Answer, RPCError<GroupConfig>> {
        let addr = self
            .addr
            .ok_or_else(|| unreachable("the peer's address doesn't parse"))?;
        let envelope = Envelope {
            group: self.group,
            target: self.target,
            call,
        };
        let body = postcard::to_stdvec(&envelope).map_err(unreachable)?;
        let reply = self
            .transport
            .request(
                addr,
                RAFT_SERVICE,
                Bytes::from(body),
                timeout + DEADLINE_SLACK,
            )
            .await
            .map_err(unreachable)?;
        match postcard::from_bytes(&reply).map_err(unreachable)? {
            Answer::Refused(reason) => Err(unreachable(reason)),
            answer => Ok(answer),
        }
    }

    /// Stream a snapshot: its header, then its records, each encoded only as it is sent.
    async fn send_snapshot(
        &self,
        vote: Vote,
        snapshot: Snapshot<S::Snapshot>,
        timeout: Duration,
    ) -> Result<Answer, RPCError<GroupConfig>> {
        let addr = self
            .addr
            .ok_or_else(|| unreachable("the peer's address doesn't parse"))?;
        let header = SnapshotHeader {
            group: self.group,
            target: self.target,
            vote,
            meta: snapshot.meta,
        };
        let header = postcard::to_stdvec(&header).map_err(unreachable)?;
        let data = snapshot.snapshot;
        let (tx, frames) = tokio::sync::mpsc::channel(STREAM_WINDOW);
        let _producer = AbortOnDrop(tokio::spawn(async move {
            if tx.send(Bytes::from(header)).await.is_err() {
                return;
            }
            for record in data.records() {
                if tx.send(record).await.is_err() {
                    return;
                }
            }
        }));
        let reply = self
            .transport
            .stream(addr, RAFT_SERVICE, frames, timeout + DEADLINE_SLACK)
            .await
            .map_err(unreachable)?;
        match postcard::from_bytes(&reply).map_err(unreachable)? {
            Answer::Refused(reason) => Err(unreachable(reason)),
            answer => Ok(answer),
        }
    }
}

fn unexpected() -> RPCError<GroupConfig> {
    unreachable("unexpected answer kind")
}

impl<T: Transport, S: StateMachine> RaftNetworkV2<GroupConfig> for RaftClient<T, S> {
    type SnapshotData = S::Snapshot;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<GroupConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<GroupConfig>, RPCError<GroupConfig>> {
        match self.call(Call::Append(rpc), option.soft_ttl()).await? {
            Answer::Append(reply) => Ok(reply.into()),
            _ => Err(unexpected()),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<GroupConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<GroupConfig>, RPCError<GroupConfig>> {
        match self.call(Call::Vote(rpc), option.soft_ttl()).await? {
            Answer::Vote(reply) => Ok(reply),
            _ => Err(unexpected()),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<GroupConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<GroupConfig>, RPCError<GroupConfig>> {
        match self.call(Call::PreVote(rpc), option.soft_ttl()).await? {
            Answer::Vote(reply) => Ok(reply),
            _ => Err(unexpected()),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot<S::Snapshot>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<GroupConfig>, StreamingError<GroupConfig>> {
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            answer = self.send_snapshot(vote, snapshot, option.soft_ttl()) => match answer? {
                Answer::Snapshot(reply) => Ok(reply),
                _ => Err(unexpected().into()),
            },
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<GroupConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<GroupConfig>, RPCError<GroupConfig>> {
        match self
            .call(Call::TransferLeader(req), option.soft_ttl())
            .await?
        {
            Answer::TransferLeader(reply) => Ok(reply),
            _ => Err(unexpected()),
        }
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A group's Raft as the router sees it.
trait Endpoint: Send + Sync {
    fn handle(&self, call: Call) -> BoxFuture<'_, Answer>;

    /// Rebuild a snapshot from the rest of `stream`'s frames, and install it.
    fn install<'a>(
        &'a self,
        vote: Vote,
        meta: SnapshotMeta,
        stream: &'a mut IncomingStream,
    ) -> BoxFuture<'a, Answer>;
}

impl<S: StateMachine> Endpoint for openraft::Raft<GroupConfig, GroupStore<S>> {
    fn handle(&self, call: Call) -> BoxFuture<'_, Answer> {
        Box::pin(async move {
            let refused = |e: &dyn std::fmt::Display| Answer::Refused(e.to_string());
            match call {
                Call::Append(rpc) => match self.append_entries(rpc).await {
                    Ok(result) => Answer::Append(result.into()),
                    Err(e) => refused(&e),
                },
                Call::Vote(rpc) => match self.vote(rpc).await {
                    Ok(reply) => Answer::Vote(reply),
                    Err(e) => refused(&e),
                },
                Call::PreVote(rpc) => match self.pre_vote(rpc).await {
                    Ok(reply) => Answer::Vote(reply),
                    Err(e) => refused(&e),
                },
                Call::TransferLeader(req) => match self.handle_transfer_leader(req).await {
                    Ok(reply) => Answer::TransferLeader(reply),
                    Err(e) => refused(&e),
                },
            }
        })
    }

    fn install<'a>(
        &'a self,
        vote: Vote,
        meta: SnapshotMeta,
        stream: &'a mut IncomingStream,
    ) -> BoxFuture<'a, Answer> {
        Box::pin(async move {
            let mut builder = <<S::Snapshot as SnapshotData>::Builder>::default();
            loop {
                match stream.next().await {
                    Ok(Some(record)) => {
                        if let Err(e) = builder.push(&record) {
                            return Answer::Refused(format!("bad snapshot record: {e}"));
                        }
                    }
                    Ok(None) => break,
                    Err(e) => return Answer::Refused(e.to_string()),
                }
            }
            let snapshot = match builder.finish() {
                Ok(data) => Snapshot {
                    meta,
                    snapshot: data,
                },
                Err(e) => return Answer::Refused(format!("bad snapshot: {e}")),
            };
            match self.install_full_snapshot(vote, snapshot).await {
                Ok(reply) => Answer::Snapshot(reply),
                Err(e) => Answer::Refused(e.to_string()),
            }
        })
    }
}

type Hosted = HashMap<GroupId, (RaftNodeId, Arc<dyn Endpoint>)>;

/// Dispatches incoming Raft RPCs to the groups this node hosts.
///
/// It refuses messages for a group this node doesn't host, or addressed to another node id
/// than the one this node runs in that group: a restarted peer's old id, say.
#[derive(Clone, Default)]
pub struct GroupRouter {
    hosted: Arc<Mutex<Hosted>>,
}

impl std::fmt::Debug for GroupRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let hosted: Vec<_> = self
            .hosted
            .lock()
            .expect("router lock")
            .iter()
            .map(|(g, (id, _))| (*g, *id))
            .collect();
        f.debug_struct("GroupRouter")
            .field("hosted", &hosted)
            .finish()
    }
}

impl GroupRouter {
    /// A router hosting nothing yet.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn register<S: StateMachine>(
        &self,
        group: GroupId,
        id: RaftNodeId,
        raft: openraft::Raft<GroupConfig, GroupStore<S>>,
    ) {
        self.hosted
            .lock()
            .expect("router lock")
            .insert(group, (id, Arc::new(raft)));
    }

    pub(crate) fn unregister(&self, group: GroupId, id: RaftNodeId) {
        let mut hosted = self.hosted.lock().expect("router lock");
        if hosted
            .get(&group)
            .is_some_and(|(hosted_id, _)| *hosted_id == id)
        {
            hosted.remove(&group);
        }
    }

    /// Answer Raft RPCs and snapshot streams arriving on `transport`'s [`RAFT_SERVICE`]
    /// until the transport stops delivering them.
    pub fn serve<T: Transport>(
        &self,
        transport: &T,
    ) -> Result<JoinHandle<()>, quorumfs_transport::TransportError> {
        let mut incoming = transport.serve(RAFT_SERVICE)?;
        let mut streams = transport.serve_streams(RAFT_SERVICE)?;
        let router = self.clone();
        Ok(tokio::spawn(async move {
            let requests = {
                let router = router.clone();
                async move {
                    while let Some(request) = incoming.recv().await {
                        let router = router.clone();
                        tokio::spawn(async move {
                            let answer = router.dispatch(&request.body).await;
                            let body = postcard::to_stdvec(&answer).expect("answer encodes");
                            request.respond(Bytes::from(body));
                        });
                    }
                }
            };
            let snapshots = async move {
                while let Some(mut stream) = streams.recv().await {
                    let router = router.clone();
                    tokio::spawn(async move {
                        let answer = router.install(&mut stream).await;
                        let body = postcard::to_stdvec(&answer).expect("answer encodes");
                        stream.respond(Bytes::from(body));
                    });
                }
            };
            tokio::join!(requests, snapshots);
        }))
    }

    /// The endpoint of `group`, if this node hosts it as `target`.
    fn endpoint(&self, group: GroupId, target: RaftNodeId) -> Result<Arc<dyn Endpoint>, Answer> {
        let hosted = self.hosted.lock().expect("router lock");
        match hosted.get(&group) {
            Some((id, endpoint)) if *id == target => Ok(endpoint.clone()),
            Some((id, _)) => Err(Answer::Refused(format!(
                "{group:?}: this node is {id}, not {target}"
            ))),
            None => Err(Answer::Refused(format!("{group:?} is not hosted here"))),
        }
    }

    async fn dispatch(&self, body: &[u8]) -> Answer {
        let Ok(envelope) = postcard::from_bytes::<Envelope>(body) else {
            return Answer::Refused("undecodable Raft message".into());
        };
        match self.endpoint(envelope.group, envelope.target) {
            Ok(endpoint) => endpoint.handle(envelope.call).await,
            Err(refused) => refused,
        }
    }

    async fn install(&self, stream: &mut IncomingStream) -> Answer {
        let header = match stream.next().await {
            Ok(Some(frame)) => frame,
            Ok(None) => return Answer::Refused("empty snapshot stream".into()),
            Err(e) => return Answer::Refused(e.to_string()),
        };
        let Ok(header) = postcard::from_bytes::<SnapshotHeader>(&header) else {
            return Answer::Refused("undecodable snapshot header".into());
        };
        match self.endpoint(header.group, header.target) {
            Ok(endpoint) => endpoint.install(header.vote, header.meta, stream).await,
            Err(refused) => refused,
        }
    }
}
