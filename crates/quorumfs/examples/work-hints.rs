//! Jobs and cache warm-up hints, sent as notifications.
//!
//! Four nodes in one process, on localhost. Nodes a and b are workers: each subscribes to
//! one-to-one `jobs`, so every job goes to exactly one of them. Node c publishes the jobs,
//! then a one-to-many warm-up hint that every node listening on `hints` gets, including a
//! subscription made after it was published. Node d runs without notifications, in the
//! same cluster: notifications are per node, not part of the profile.
//!
//! ```text
//! cargo run -p quorumfs --example work-hints --features notifications,certs
//! ```
//!
//! Notifications are best-effort: a job is lost if its publisher stops before delivering
//! it, or if a worker stops with it in its buffer. Work that must not be lost belongs in a
//! KV namespace, with a watch.

use std::collections::BTreeMap;
use std::time::Duration;

use quorumfs::{
    Cluster, ClusterBuilder, ClusterCa, Discovery, Error, Filter, LeaveOptions, Notification,
};
use tokio::sync::mpsc;

const JOBS: usize = 20;

fn builder(ca: &ClusterCa) -> Result<ClusterBuilder, Error> {
    Ok(Cluster::builder()
        .cluster_id("work-hints-example")
        .gossip_key(b"example-gossip-key-32-bytes-long".to_vec())
        .tls(ca.node_tls()?)
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A CA for this run only. A real cluster makes its CA once and keeps it: see the
    // gen-certs example.
    let ca = ClusterCa::new()?;
    let a = builder(&ca)?
        .notification_memory(16 << 20)
        .bootstrap()
        .await?;
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let joining = || builder(&ca).map(|b| b.discovery(seeds.clone()));
    let b = joining()?.notification_memory(16 << 20).join().await?;
    let c = joining()?.notification_memory(16 << 20).join().await?;
    let d = joining()?.join().await?;
    println!("4 nodes ready; d runs without notifications");
    assert!(matches!(d.notifications(), Err(Error::NotEnabled)));

    // Workers a and b take resize jobs, one at a time each, and report what they did.
    let (done_tx, mut done) = mpsc::unbounded_channel();
    for (name, node) in [("a", &a), ("b", &b)] {
        let mut jobs = node
            .notifications()?
            .subscribe("jobs", Filter::all().eq("queue", "resize"))
            .await?;
        let done_tx = done_tx.clone();
        tokio::spawn(async move {
            while let Ok(job) = jobs.recv().await {
                let file = String::from_utf8_lossy(&job.payload).into_owned();
                if done_tx.send((name, file)).is_err() {
                    break;
                }
            }
        });
    }

    // Node c publishes the jobs, and offers them to the workers in turn. Subscriptions
    // reach the other nodes within moments; a job published before any has reached c
    // waits for one, up to the job's TTL.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let publisher = c.notifications()?;
    for n in 0..JOBS {
        let job = Notification::one_to_one(format!("photo-{n:02}.png"))
            .attr("queue", "resize")
            .ttl(Duration::from_secs(30));
        publisher.publish("jobs", job).await?;
    }
    let mut by_worker: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for _ in 0..JOBS {
        let (worker, file) = tokio::time::timeout(Duration::from_secs(30), done.recv())
            .await?
            .ok_or("the workers stopped")?;
        by_worker.entry(worker).or_default().push(file);
    }
    for (worker, files) in &by_worker {
        println!("worker {worker} resized {} photos", files.len());
    }
    let total: usize = by_worker.values().map(Vec::len).sum();
    assert_eq!(total, JOBS, "each job went to exactly one worker");

    // A warm-up hint for every node listening, kept for 10 s.
    let mut hints_a = a
        .notifications()?
        .subscribe("hints", Filter::all().exists("cache"))
        .await?;
    let hint = Notification::one_to_many("load /catalog")
        .attr("cache", "catalog")
        .ttl(Duration::from_secs(10));
    let id = publisher.publish("hints", hint).await?;
    // Node b subscribes only now, and still gets it: its TTL hasn't ended.
    let mut hints_b = b
        .notifications()?
        .subscribe("hints", Filter::all().exists("cache"))
        .await?;
    for (name, hints) in [("a", &mut hints_a), ("b", &mut hints_b)] {
        let got = tokio::time::timeout(Duration::from_secs(10), hints.recv()).await??;
        assert_eq!(got.id, id);
        println!(
            "node {name} got hint `{}` for cache {}",
            String::from_utf8_lossy(&got.payload),
            got.attrs["cache"]
        );
    }

    // Leaving ends this node's subscriptions and drops what it still holds.
    for node in [d, c, b, a] {
        node.leave_with(LeaveOptions { shrink: true }).await?;
    }
    println!("all nodes left");
    Ok(())
}
