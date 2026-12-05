//! Leader election with fencing tokens.
//!
//! Three nodes in one process, on localhost, take turns running a job. Whoever holds the
//! `leader-job` lease writes to a stand-in for an external store, passing its fencing
//! token; the store refuses tokens lower than the highest it has seen, so a former leader
//! can never overwrite a newer one's work. Each leader hands off after a few writes, and the
//! run ends once every node has led.
//!
//! ```text
//! cargo run -p quorumfs --example leader-job --features certs
//! ```
//!
//! A real deployment runs one node per process and finds its peers through DNS discovery
//! (a Kubernetes headless service, say). Its certificate comes from the deployment's own
//! CA through `TlsConfig::from_pem`, or from a `ClusterCa` kept in a secret store: see the
//! `gen-certs` example.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use quorumfs::{Cluster, ClusterBuilder, ClusterCa, Discovery, FencingToken, LeaveOptions};

const LEASE: &str = "leader-job";
const NODES: [&str; 3] = ["a", "b", "c"];

/// The external system the job writes to. It remembers the highest fencing token it has
/// seen and refuses lower ones.
#[derive(Default)]
struct Store {
    highest: Option<FencingToken>,
    writes: usize,
}

impl Store {
    fn write(&mut self, token: FencingToken, entry: &str) -> Result<(), String> {
        if let Some(highest) = self.highest
            && token < highest
        {
            return Err(format!("refused {entry:?}: token {token} < {highest}"));
        }
        self.highest = Some(token);
        self.writes += 1;
        Ok(())
    }
}

/// Lead, write a few times while the lease is held, hand off, and step back for a while
/// so another node gets a turn.
async fn job(
    name: &'static str,
    cluster: Cluster,
    store: Arc<Mutex<Store>>,
    led: Arc<Mutex<BTreeSet<&'static str>>>,
) -> Result<(), quorumfs::Error> {
    loop {
        let lease = cluster.lead(LEASE).await?;
        let token = lease.fencing_token();
        println!("node {name}: leading with fencing token {token}");
        for step in 0..3 {
            // Check before every unit of work: a lost lease is never held again.
            if !lease.is_held() {
                println!("node {name}: lost the lease");
                break;
            }
            let entry = format!("{name} step {step}");
            match store.lock().expect("store lock").write(token, &entry) {
                Ok(()) => println!("node {name}: wrote {entry:?}"),
                Err(refused) => println!("node {name}: {refused}"),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        led.lock().expect("led lock").insert(name);
        lease.release().await?;
        println!("node {name}: handed off");
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
}

fn builder(ca: &ClusterCa, zone: &str) -> Result<ClusterBuilder, quorumfs::Error> {
    Ok(Cluster::builder()
        .cluster_id("leader-job-example")
        .gossip_key(b"example-gossip-key-32-bytes-long".to_vec())
        .tls(ca.node_tls()?)
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A CA for this run only. A real cluster makes its CA once and keeps it: see the
    // gen-certs example.
    let ca = ClusterCa::new()?;
    let first = builder(&ca, NODES[0])?.bootstrap().await?;
    let seeds = Discovery::Static(vec![first.local_node().addr]);
    let mut nodes = vec![first];
    for zone in &NODES[1..] {
        nodes.push(builder(&ca, zone)?.discovery(seeds.clone()).join().await?);
    }
    for node in &nodes {
        while !node.health().await.is_ready() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    println!("3 nodes ready");

    let store = Arc::new(Mutex::new(Store::default()));
    let led = Arc::new(Mutex::new(BTreeSet::new()));
    let jobs: Vec<_> = NODES
        .iter()
        .zip(&nodes)
        .map(|(name, node)| tokio::spawn(job(name, node.clone(), store.clone(), led.clone())))
        .collect();

    let all_led = async {
        while led.lock().expect("led lock").len() < NODES.len() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(120), all_led)
        .await
        .map_err(|_| "not every node got to lead within 2 minutes")?;
    for job in &jobs {
        job.abort();
    }
    for job in jobs {
        if let Ok(Err(e)) = job.await {
            return Err(e.into());
        }
    }
    {
        let store = store.lock().expect("store lock");
        let last = store.highest.map_or("none".into(), |t| t.to_string());
        println!(
            "every node led; the store took {} writes, the last under token {last}",
            store.writes
        );
    }

    // Leave one by one; the last nodes let the control group shrink.
    for node in nodes {
        node.leave_with(LeaveOptions { shrink: true }).await?;
    }
    println!("all nodes left");
    Ok(())
}
