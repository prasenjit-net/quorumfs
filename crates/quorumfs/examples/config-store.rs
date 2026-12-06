//! A replicated config store.
//!
//! Four nodes in one process, on localhost, share app config in a quorumfs KV namespace
//! with three replicas. Every node watches `config/` and keeps a local copy of the
//! settings up to date. One node at a time publishes: it holds the `config-publisher`
//! lease and writes with its fencing token, so a publisher that lost the lease can't
//! overwrite a newer one. Operators change single settings with compare-and-set, and
//! release several at once in a transaction. Halfway through, one node leaves the
//! cluster: its replica moves to another node first, and nothing is lost.
//!
//! ```text
//! cargo run -p quorumfs --example config-store --features kv,certs
//! ```
//!
//! A real deployment runs one node per process and finds its peers through DNS discovery
//! (a Kubernetes headless service, say). Its certificate comes from the deployment's own
//! CA through `TlsConfig::from_pem`, or from a `ClusterCa` kept in a secret store: see the
//! `gen-certs` example.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use quorumfs::{
    Cluster, ClusterBuilder, ClusterCa, Compare, Discovery, Error, Extension, Kv, KvConfig,
    KvEvent, LeaveOptions, Op,
};

const NODES: [&str; 4] = ["a", "b", "c", "d"];

fn builder(ca: &ClusterCa, zone: &str) -> Result<ClusterBuilder, quorumfs::Error> {
    Ok(Cluster::builder()
        .cluster_id("config-store-example")
        .gossip_key(b"example-gossip-key-32-bytes-long".to_vec())
        .tls(ca.node_tls()?)
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone)
        .with(Extension::Kv)
        .store_memory(64 << 20))
}

/// A node's local copy of the settings, kept fresh by a watch.
type Settings = Arc<Mutex<BTreeMap<String, String>>>;

/// Load `config/`, then apply every change after the revision it was read at. If the
/// watch reports missed changes, load it again.
async fn follow(config: Kv, settings: Settings) -> Result<(), Error> {
    loop {
        let page = config.scan("config/", None, 1000).await?;
        {
            let mut s = settings.lock().expect("settings lock");
            s.clear();
            for (key, entry) in page.entries {
                s.insert(text(&key), text(&entry.value));
            }
        }
        let mut watch = config.watch_from("config/", page.revision);
        while let Some(event) = watch.next().await {
            let mut s = settings.lock().expect("settings lock");
            match event? {
                KvEvent::Put { key, value, .. } => {
                    s.insert(text(&key), text(&value));
                }
                KvEvent::Delete { key, .. } => {
                    s.remove(&text(&key));
                }
                KvEvent::Append { key, data, .. } => {
                    s.entry(text(&key)).or_default().push_str(&text(&data));
                }
                // Changes were missed (or are of a kind this version doesn't know): load
                // the settings again.
                _ => break,
            }
        }
    }
}

fn text(bytes: &Bytes) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Bump a numeric setting with compare-and-set, retrying if someone else changed it.
async fn bump(config: &Kv, key: &str) -> Result<u64, Error> {
    loop {
        let current = config.get(key).await?;
        let (next, expected) = match &current {
            Some(e) => (
                text(&e.value).parse::<u64>().unwrap_or(0) + 1,
                Some(e.version),
            ),
            None => (1, None),
        };
        match config.put_if(key, expected, next.to_string()).await {
            Ok(_) => return Ok(next),
            Err(Error::NamespaceVersionMismatch { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Wait until every node's local copy matches `want`.
async fn converge(copies: &[Settings], want: &BTreeMap<String, String>) {
    for _ in 0..200 {
        if copies
            .iter()
            .all(|c| &*c.lock().expect("settings lock") == want)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the nodes' settings never converged");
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
    println!("{} nodes ready", nodes.len());

    // Every node opens the namespace with the same settings; the first call creates it.
    let settings = KvConfig::new(4 << 20).replicas(3);
    let mut stores = Vec::new();
    for node in &nodes {
        stores.push(node.kv("app-config", settings.clone()).await?);
    }

    // Every node follows the config.
    let mut copies = Vec::new();
    let mut followers = Vec::new();
    for store in &stores {
        let copy = Settings::default();
        followers.push(tokio::spawn(follow(store.clone(), copy.clone())));
        copies.push(copy);
    }

    // Node a publishes the defaults as the lease holder.
    let publisher = nodes[0].lead("config-publisher").await?;
    let defaults = [
        ("config/log-level", "info"),
        ("config/max-connections", "100"),
        ("config/feature/dark-mode", "off"),
    ];
    for (key, value) in defaults {
        stores[0].put_fenced(&publisher, key, value).await?;
    }
    let mut want: BTreeMap<String, String> = defaults
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    converge(&copies, &want).await;
    println!("defaults published by node a, seen by every node");

    // Node a hands publishing to node b. a's token is now stale: if a woke up from a
    // long pause and published, the namespace would refuse it.
    publisher.release().await?;
    let publisher = nodes[1].lead("config-publisher").await?;
    stores[1]
        .put_fenced(&publisher, "config/log-level", "debug")
        .await?;
    want.insert("config/log-level".into(), "debug".into());
    println!("node b publishes now");

    // Operators on every node bump a counter at once; compare-and-set counts each bump.
    let mut bumps = Vec::new();
    for store in &stores {
        for _ in 0..5 {
            let store = store.clone();
            bumps.push(tokio::spawn(async move {
                bump(&store, "config/generation").await
            }));
        }
    }
    for b in bumps {
        b.await??;
    }
    want.insert("config/generation".into(), (stores.len() * 5).to_string());
    println!("{} concurrent bumps, none lost", stores.len() * 5);

    // A release: two settings flip together, only if nobody changed the first meanwhile.
    let current = stores[2]
        .get("config/feature/dark-mode")
        .await?
        .ok_or("dark-mode is set")?;
    let release = stores[2]
        .txn()
        .when(Compare::version(
            "config/feature/dark-mode",
            current.version,
        ))
        .then(Op::put("config/feature/dark-mode", "on"))
        .then(Op::put("config/max-connections", "250"))
        .fenced(&publisher)
        .commit()
        .await?;
    assert!(release.succeeded);
    want.insert("config/feature/dark-mode".into(), "on".into());
    want.insert("config/max-connections".into(), "250".into());
    converge(&copies, &want).await;
    println!(
        "release applied atomically at revision {}",
        release.revision
    );

    // Node d leaves: its replica, if it holds one, moves to another node first.
    let leaving = nodes.pop().expect("four nodes");
    stores.pop();
    copies.pop();
    followers.pop().expect("four followers").abort();
    leaving.leave().await?;
    println!("node d left");

    // Settings stay readable and writable everywhere.
    stores[0].delete("config/log-level").await?;
    want.remove("config/log-level");
    converge(&copies, &want).await;
    for store in &stores {
        let page = store.scan("config/", None, 100).await?;
        assert_eq!(page.entries.len(), want.len());
    }
    println!("all {} settings intact on every node:", want.len());
    for (key, value) in &want {
        println!("  {key} = {value}");
    }

    for f in followers {
        f.abort();
    }
    for node in nodes {
        node.leave_with(LeaveOptions { shrink: true }).await?;
    }
    println!("all nodes left");
    Ok(())
}
