//! Every extension at once: a small photo service on three nodes.
//!
//! Three nodes in one process, on localhost, run the same app. User records live in a KV
//! namespace and change with compare-and-set. Uploads go to a volume, and every node
//! watches it. Thumbnails go to a cache with a near cache, so repeated reads stay local.
//! One node at a time holds the `janitor` lease and archives old uploads with fenced
//! writes. At the end each node reports its health, and one leaves the cluster.
//!
//! ```text
//! cargo run -p quorumfs --example three-nodes --all-features
//! ```
//!
//! A real deployment runs one node per process and finds its peers through DNS discovery
//! (a Kubernetes headless service, say). Its certificate comes from the deployment's own
//! CA through `TlsConfig::from_pem`, or from a `ClusterCa` kept in a secret store: see the
//! `gen-certs` example.

use std::time::Duration;

use quorumfs::{
    CacheConfig, Cluster, ClusterBuilder, ClusterCa, Compare, Discovery, Error, Extension, FsEvent,
    KvConfig, LeaveOptions, NearCache, Op, VolumeConfig,
};

fn builder(ca: &ClusterCa, zone: &str) -> Result<ClusterBuilder, quorumfs::Error> {
    Ok(Cluster::builder()
        .cluster_id("three-nodes-example")
        .gossip_key(b"example-gossip-key-32-bytes-long".to_vec())
        .tls(ca.node_tls()?)
        .gossip_bind("127.0.0.1:0")
        .data_bind("127.0.0.1:0")
        .tag("zone", zone)
        .with(Extension::Kv)
        .with(Extension::Volumes)
        .with(Extension::Cache)
        // KV namespaces and volumes share the store budget; the cache has its own. Each
        // replica reserves its data and its log (at least 16 MiB), plus room to receive one
        // snapshot.
        .store_memory(128 << 20)
        .cache_memory(32 << 20)
        .cache_partitions(32))
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    // A CA for this run only. A real cluster makes its CA once and keeps it: see the
    // gen-certs example.
    let ca = ClusterCa::new()?;
    let a = builder(&ca, "a")?.bootstrap().await?;
    let seeds = Discovery::Static(vec![a.local_node().addr]);
    let b = builder(&ca, "b")?.discovery(seeds.clone()).join().await?;
    let c = builder(&ca, "c")?.discovery(seeds).join().await?;
    println!("3 nodes up; control leader: {}", leader(&[&a, &b, &c]));

    // Each store is created once, by any node, and used from every node.
    let users = a.kv("users", KvConfig::new(4 << 20)).await?;
    let uploads = a.volume("uploads", VolumeConfig::new(16 << 20)).await?;
    let thumbs = a
        .cache(
            "thumbnails",
            CacheConfig::new(4 << 20)
                .replicas(2)
                .default_ttl(Duration::from_secs(300))
                .near_cache(NearCache::new(1 << 20)),
        )
        .await?;

    // Node c watches uploads from the start.
    let mut watch = c.open_volume("uploads").await?.watch("photos/").await?;
    let watcher = tokio::spawn(async move {
        while let Some(Ok(event)) = watch.next().await {
            match event {
                FsEvent::Written { path, .. } => println!("  [c] saw {path} written"),
                FsEvent::Deleted { path, .. } => println!("  [c] saw {path} removed"),
                _ => println!("  [c] missed changes: re-read photos/"),
            }
        }
    });

    // KV: create a user only if absent, then update it with compare-and-set.
    let users_on_b = b.open_kv("users").await?;
    let created = users_on_b
        .txn()
        .when(Compare::missing("user/ada"))
        .then(Op::put("user/ada", "plan=free"))
        .commit()
        .await?;
    println!("user/ada created: {}", created.succeeded);
    let ada = users.get("user/ada").await?.expect("just created");
    users
        .put_if("user/ada", Some(ada.version), "plan=pro")
        .await?;
    println!(
        "user/ada upgraded at {:?}",
        users.get("user/ada").await?.map(|e| e.version)
    );

    // Volume: upload from b, append from a, list from c.
    let uploads_on_b = b.open_volume("uploads").await?;
    uploads_on_b.write("photos/1.jpg", vec![0xff; 2048]).await?;
    uploads_on_b.write("photos/2.jpg", vec![0xee; 4096]).await?;
    uploads.append("logs/uploads.txt", "1.jpg 2.jpg\n").await?;
    let listed = c.open_volume("uploads").await?.list("photos/").await?;
    println!("photos/: {listed:?}");

    // Cache: a thumbnail put on a, read twice on c. The first read fills c's near cache
    // from the primary; the second is served from it, without a network call.
    thumbs.put("thumb/1", "tiny-jpeg-bytes").await?;
    let thumbs_on_c = c.open_cache("thumbnails").await?;
    for _ in 0..2 {
        let hit = thumbs_on_c.get("thumb/1").await?.is_some();
        println!("thumb/1 on c: {}", if hit { "hit" } else { "miss" });
    }

    // The janitor archives photo 1. Its writes carry its fencing token: if it lost the
    // lease and someone else took over, they'd be refused.
    let janitor = b.lead("janitor").await?;
    let photo = uploads_on_b.read("photos/1.jpg").await?.expect("uploaded");
    uploads_on_b
        .write_fenced(&janitor, "archive/1.jpg", photo.to_bytes())
        .await?;
    uploads_on_b.delete("photos/1.jpg").await?;
    janitor.release().await?;
    println!("archive/: {:?}", uploads.list("archive/").await?);

    tokio::time::sleep(Duration::from_millis(500)).await;
    for (name, node) in [("a", &a), ("b", &b), ("c", &c)] {
        let h = node.health().await;
        println!(
            "health {name}: ready={} voter={} under-replicated namespaces={:?} partitions={}",
            h.is_ready(),
            h.control_voter,
            h.under_replicated_namespaces,
            h.under_replicated_partitions.len(),
        );
    }

    // With three nodes and three replicas, a node that leaves has nowhere to hand its
    // replicas: shrink lets it go anyway, and the namespaces run one replica short.
    c.leave_with(LeaveOptions { shrink: true }).await?;
    watcher.abort();
    let h = a.health().await;
    println!(
        "c left; under-replicated now: {:?} and {} partitions",
        h.under_replicated_namespaces,
        h.under_replicated_partitions.len()
    );
    println!(
        "user/ada still: {:?}",
        users.get("user/ada").await?.map(|e| e.value)
    );
    Ok(())
}

fn leader(nodes: &[&Cluster]) -> String {
    nodes
        .iter()
        .find(|n| n.is_control_leader())
        .map_or("electing".into(), |n| n.local_node().to_string())
}
