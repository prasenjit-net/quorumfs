//! A quorumfs node with a small HTTP API, for the Docker and Kubernetes examples in
//! `deploy/`. Every setting comes from an environment variable (see `config.rs` and
//! `deploy/README.md`).
//!
//! - `GET /healthz`: 200 when the node holds its node lease, else 503; the body is the
//!   node's health as JSON. A load balancer can send requests to such a node.
//! - `GET /readyz`: 200 when, besides, nothing in the cluster is under-replicated. Use it
//!   as the readiness probe of a StatefulSet: a rolling update then restarts the next
//!   pod only once the last one holds copies again. The data lives in memory, so
//!   restarting pods faster than the cluster copies it can lose a namespace's majority.
//! - `GET /metrics`: every quorumfs metric, in the Prometheus text format.
//! - `GET /kv/{key}` and `PUT /kv/{key}`: read and write the replicated KV namespace
//!   `demo`, from any node.
//!
//! `quorumfs-demo certs <dir>` writes `ca.crt`, `node.crt` and `node.key` for a cluster
//! whose nodes share one certificate (every node's certificate carries the same name).
//!
//! On SIGTERM the node leaves the cluster, handing its replicas to other nodes. With no
//! node to take them, as when a three-node StatefulSet restarts a pod, it leaves anyway
//! and the cluster runs one copy short until the pod is back.

mod config;

use std::net::{IpAddr, SocketAddr};
use std::process::ExitCode;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use quorumfs::{
    Cluster, ClusterCa, Discovery, Error, Extension, Kv, KvConfig, LeaveOptions, TlsConfig,
};
use tokio::sync::OnceCell;

use crate::config::Config;

/// The KV namespace the HTTP API reads and writes.
const NAMESPACE: &str = "demo";

struct App {
    cluster: Cluster,
    replicas: u8,
    kv: OnceCell<Kv>,
    metrics: PrometheusHandle,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,quorumfs=info".into()),
        )
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [] => run().await,
        [cmd, dir] if cmd == "certs" => certs(dir.into()),
        _ => Err("usage: quorumfs-demo [certs <dir>]".into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_env(|name| std::env::var(name).ok())?;
    // Install the recorder before the node starts, so it sees every metric.
    let metrics = PrometheusBuilder::new().install_recorder()?;
    let ip = match config.advertise_ip {
        Some(ip) => ip,
        None => own_ip().await?,
    };
    let tls = TlsConfig::from_pem(
        tokio::fs::read(config.tls_dir.join("node.crt")).await?,
        tokio::fs::read(config.tls_dir.join("node.key")).await?,
        tokio::fs::read(config.tls_dir.join("ca.crt")).await?,
    )?;
    let mut builder = Cluster::builder()
        .cluster_id(&config.cluster_id)
        .gossip_key(config.gossip_key.clone())
        .tls(tls)
        .gossip_bind(SocketAddr::new([0, 0, 0, 0].into(), config.gossip_port))
        .gossip_advertise(SocketAddr::new(ip, config.gossip_port))
        .data_bind(SocketAddr::new([0, 0, 0, 0].into(), config.data_port))
        .data_advertise(SocketAddr::new(ip, config.data_port))
        .tag("zone", &config.zone)
        .with(Extension::Kv)
        .store_memory(config.store_memory)
        .leave_timeout(config.leave_timeout);
    if let Some(seeds) = &config.seeds {
        builder = builder.discovery(Discovery::Dns(seeds.clone()));
    }
    tracing::info!(%ip, bootstrap = config.bootstrap, seeds = ?config.seeds, "starting");
    let cluster = if config.bootstrap {
        // Joins the cluster instead if one is already running, so a restarted node 0
        // doesn't start a second one.
        builder.bootstrap().await?
    } else {
        builder.join().await?
    };
    tracing::info!(node = %cluster.local_node().addr, "in the cluster");

    let app = Arc::new(App {
        cluster: cluster.clone(),
        replicas: config.replicas,
        kv: OnceCell::new(),
        metrics,
    });
    let router = Router::new()
        .route("/healthz", get(|state| health(state, false)))
        .route("/readyz", get(|state| health(state, true)))
        .route("/metrics", get(metrics_text))
        .route("/kv/{key}", get(kv_get).put(kv_put))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(config.http).await?;
    tracing::info!(http = %config.http, "serving");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    leave(&cluster).await;
    Ok(())
}

/// Leave the cluster, handing duties to other nodes; without a node to take them, leave
/// a copy short rather than look like a crash.
async fn leave(cluster: &Cluster) {
    tracing::info!("leaving the cluster");
    match cluster.leave().await {
        Ok(()) => tracing::info!("left"),
        Err(Error::NoReplacementTarget) => {
            tracing::warn!(
                "no spare node to take over; leaving one copy short until a node returns"
            );
            let shrink = LeaveOptions { shrink: true };
            match cluster.leave_with(shrink).await {
                Ok(()) => tracing::info!("left, one copy short"),
                Err(e) => tracing::error!("leave failed: {e}"),
            }
        }
        Err(e) => tracing::error!("leave failed: {e}"),
    }
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}

/// This host's address as its own name resolves: what Docker and Kubernetes put in
/// /etc/hosts for the container.
async fn own_ip() -> Result<IpAddr, Box<dyn std::error::Error>> {
    let host = std::env::var("HOSTNAME").map_err(|_| "set HOSTNAME or QUORUMFS_ADVERTISE_IP")?;
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
    addrs
        .iter()
        .map(SocketAddr::ip)
        .find(|ip| ip.is_ipv4() && !ip.is_loopback())
        .or_else(|| {
            addrs
                .iter()
                .map(SocketAddr::ip)
                .find(|ip| !ip.is_loopback())
        })
        .ok_or_else(|| {
            format!("{host} resolves to no usable address; set QUORUMFS_ADVERTISE_IP").into()
        })
}

/// The node's health as JSON; 200 if it holds its node lease and, with `whole`, nothing
/// is under-replicated.
async fn health(State(app): State<Arc<App>>, whole: bool) -> Response {
    let h = app.cluster.health().await;
    let ok = h.is_ready() && (!whole || h.under_replicated_namespaces.is_empty());
    let body = serde_json::json!({
        "ready": h.is_ready(),
        "joined": h.joined,
        "node_lease": h.node_lease,
        "control_leader": h.control_leader,
        "control_voter": h.control_voter,
        "under_replicated_namespaces": h.under_replicated_namespaces,
    });
    let status = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, axum::Json(body)).into_response()
}

async fn metrics_text(State(app): State<Arc<App>>) -> String {
    app.metrics.render()
}

/// The `demo` namespace: opened, or created on the first request once enough nodes run.
async fn kv(app: &App) -> Result<&Kv, Response> {
    app.kv
        .get_or_try_init(|| {
            let config = KvConfig::new(16 << 20).replicas(app.replicas);
            app.cluster.kv(NAMESPACE, config)
        })
        .await
        .map_err(unavailable)
}

async fn kv_get(State(app): State<Arc<App>>, Path(key): Path<String>) -> Response {
    let kv = match kv(&app).await {
        Ok(kv) => kv,
        Err(response) => return response,
    };
    match kv.get(&key).await {
        Ok(Some(entry)) => (StatusCode::OK, entry.value).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => unavailable(e),
    }
}

async fn kv_put(State(app): State<Arc<App>>, Path(key): Path<String>, body: Bytes) -> Response {
    let kv = match kv(&app).await {
        Ok(kv) => kv,
        Err(response) => return response,
    };
    match kv.put(&key, body).await {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => unavailable(e),
    }
}

fn unavailable(e: Error) -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, format!("{e}\n")).into_response()
}

/// Write a new CA's certificate and one node certificate and key that every node shares.
/// The CA's key isn't kept: to issue more later, use the `gen-certs` example instead.
/// Does nothing if `dir` already holds a node certificate.
fn certs(dir: std::path::PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    if dir.join("node.crt").exists() {
        tracing::info!("{} already holds certificates", dir.display());
        return Ok(());
    }
    std::fs::create_dir_all(&dir)?;
    let ca = ClusterCa::new()?;
    let node = ca.issue()?;
    std::fs::write(dir.join("ca.crt"), &node.ca_pem)?;
    std::fs::write(dir.join("node.crt"), &node.cert_pem)?;
    write_secret(&dir.join("node.key"), &node.key_pem)?;
    tracing::info!("wrote ca.crt, node.crt and node.key to {}", dir.display());
    Ok(())
}

/// Write `contents` readable by its owner only, on Unix.
fn write_secret(path: &std::path::Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)?.write_all(contents.as_bytes())
}
