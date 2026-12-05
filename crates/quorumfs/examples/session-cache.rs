//! A replicated session cache.
//!
//! Four nodes in one process, on localhost, serve a stand-in web app whose sessions live in
//! a quorumfs cache: two copies of every partition, a near cache on each node for repeat
//! reads, and a TTL so idle sessions expire. Logins, page views and logouts arrive at
//! random nodes; page views update a session with `put_if`, so concurrent updates never
//! overwrite each other. Halfway through, one node leaves the cluster: its partition copies
//! move to the other nodes first, and every session survives.
//!
//! ```text
//! cargo run -p quorumfs --example session-cache --features cache,certs
//! ```
//!
//! A real deployment runs one node per process and finds its peers through DNS discovery
//! (a Kubernetes headless service, say). Its certificate comes from the deployment's own
//! CA through `TlsConfig::from_pem`, or from a `ClusterCa` kept in a secret store: see the
//! `gen-certs` example.

use std::collections::BTreeMap;
use std::time::Duration;

use quorumfs::{
    Cache, CacheConfig, Cluster, ClusterBuilder, ClusterCa, Discovery, Error, Extension,
    LeaveOptions, NearCache,
};

const NODES: [&str; 4] = ["a", "b", "c", "d"];
const USERS: u32 = 40;

fn builder(ca: &ClusterCa, zone: &str) -> Result<ClusterBuilder, quorumfs::Error> {
    Ok(Cluster::builder()
        .cluster_id("session-cache-example")
        .gossip_key(b"example-gossip-key-32-bytes-long".to_vec())
        .tls(ca.node_tls()?)
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone)
        .with(Extension::Cache)
        .cache_memory(64 << 20)
        .cache_partitions(64))
}

/// A session: who is logged in, and how many pages they have seen.
fn encode(user: u32, views: u32) -> String {
    format!("{user}:{views}")
}

fn views_of(value: &[u8]) -> u32 {
    let text = std::str::from_utf8(value).expect("sessions are text");
    text.split(':')
        .nth(1)
        .and_then(|v| v.parse().ok())
        .expect("a session")
}

/// A page view: read the session, then count the view with a compare-and-set, retrying if
/// another request updated it meanwhile.
async fn view_page(sessions: &Cache, token: &str, user: u32) -> Result<bool, Error> {
    loop {
        let Some(entry) = sessions.get(token).await? else {
            return Ok(false);
        };
        let next = encode(user, views_of(&entry.value) + 1);
        match sessions.put_if(token, Some(entry.version), next).await {
            Ok(_) => return Ok(true),
            Err(Error::VersionMismatch { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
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

    // Every node opens the cache with the same settings; the first call creates it.
    let config = CacheConfig::new(8 << 20)
        .replicas(2)
        .default_ttl(Duration::from_secs(600))
        .near_cache(NearCache::new(1 << 20).max_staleness(Duration::from_millis(500)));
    let mut caches = Vec::new();
    for node in &nodes {
        caches.push(node.cache("sessions", config.clone()).await?);
    }

    // Logins, each at some node.
    let mut expected: BTreeMap<String, u32> = BTreeMap::new();
    for user in 0..USERS {
        let token = format!("session/{user:04}");
        let node = &caches[user as usize % caches.len()];
        node.put_if(&token, None, encode(user, 0)).await?;
        expected.insert(token, 0);
    }
    println!("{USERS} users logged in");

    // Page views at random nodes, in parallel.
    let mut views = Vec::new();
    for round in 0..3u32 {
        for user in 0..USERS {
            let cache = caches[((user + round) as usize * 7) % caches.len()].clone();
            let token = format!("session/{user:04}");
            *expected.get_mut(&token).expect("logged in") += 1;
            views.push(tokio::spawn(async move {
                view_page(&cache, &token, user).await
            }));
        }
    }
    for view in views {
        assert!(view.await??, "a session went missing");
    }
    println!("{} page views counted", USERS * 3);

    // Node d leaves: its copies move to a, b and c before it goes.
    let leaving = nodes.pop().expect("four nodes");
    caches.pop();
    leaving.leave().await?;
    println!("node d left; its partitions moved to the others");

    // Every session survived, with every view counted, read through each remaining node.
    for cache in &caches {
        for (token, views) in &expected {
            let entry = cache.get(token).await?.ok_or("a session was lost")?;
            assert_eq!(views_of(&entry.value), *views, "{token}");
        }
    }
    println!("all {USERS} sessions intact on every node");

    // Logouts.
    for (user, token) in expected.keys().enumerate() {
        assert!(caches[user % caches.len()].delete(token).await?);
    }
    assert_eq!(caches[0].get("session/0000").await?, None);
    println!("{USERS} users logged out");

    for node in nodes {
        node.leave_with(LeaveOptions { shrink: true }).await?;
    }
    println!("all nodes left");
    Ok(())
}
