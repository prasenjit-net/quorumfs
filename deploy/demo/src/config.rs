//! Settings from environment variables, so one image serves every node.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

/// Every setting, with its variable and default in [`Config::from_env`].
#[derive(Debug, PartialEq)]
pub(crate) struct Config {
    pub(crate) cluster_id: String,
    pub(crate) gossip_key: Vec<u8>,
    pub(crate) tls_dir: PathBuf,
    /// The address peers reach this node at; `None` resolves the host name.
    pub(crate) advertise_ip: Option<IpAddr>,
    pub(crate) gossip_port: u16,
    pub(crate) data_port: u16,
    pub(crate) http: SocketAddr,
    /// A DNS name that resolves to every node, such as a headless service.
    pub(crate) seeds: Option<String>,
    pub(crate) bootstrap: bool,
    pub(crate) zone: String,
    pub(crate) store_memory: u64,
    pub(crate) replicas: u8,
    pub(crate) leave_timeout: Duration,
}

impl Config {
    /// Read the settings through `var`, which is `std::env::var` outside tests.
    pub(crate) fn from_env(var: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |name: &str, default: &str| var(name).unwrap_or_else(|| default.to_owned());
        let hostname = get("HOSTNAME", "localhost");
        let gossip_key = var("QUORUMFS_GOSSIP_KEY")
            .ok_or("QUORUMFS_GOSSIP_KEY is required: at least 16 bytes, the same on every node")?
            .into_bytes();
        if gossip_key.len() < 16 {
            return Err("QUORUMFS_GOSSIP_KEY must be at least 16 bytes".into());
        }
        let bootstrap = match get("QUORUMFS_BOOTSTRAP", "auto").as_str() {
            // StatefulSet pods and the compose services are named <name>-<ordinal>.
            "auto" => hostname.ends_with("-0"),
            "true" => true,
            "false" => false,
            other => {
                return Err(format!(
                    "QUORUMFS_BOOTSTRAP must be auto, true or false, not {other:?}"
                ));
            }
        };
        Ok(Self {
            cluster_id: get("QUORUMFS_CLUSTER_ID", "quorumfs-demo"),
            gossip_key,
            tls_dir: get("QUORUMFS_TLS_DIR", "/etc/quorumfs/tls").into(),
            advertise_ip: var("QUORUMFS_ADVERTISE_IP")
                .map(|ip| parse("QUORUMFS_ADVERTISE_IP", &ip))
                .transpose()?,
            gossip_port: parse("QUORUMFS_GOSSIP_PORT", &get("QUORUMFS_GOSSIP_PORT", "7946"))?,
            data_port: parse("QUORUMFS_DATA_PORT", &get("QUORUMFS_DATA_PORT", "7947"))?,
            http: parse("QUORUMFS_HTTP", &get("QUORUMFS_HTTP", "0.0.0.0:8080"))?,
            seeds: var("QUORUMFS_SEEDS").filter(|s| !s.is_empty()),
            bootstrap,
            zone: get("QUORUMFS_ZONE", &hostname),
            store_memory: bytes(
                "QUORUMFS_STORE_MEMORY",
                &get("QUORUMFS_STORE_MEMORY", "256Mi"),
            )?,
            replicas: parse("QUORUMFS_REPLICAS", &get("QUORUMFS_REPLICAS", "3"))?,
            leave_timeout: Duration::from_secs(parse(
                "QUORUMFS_LEAVE_TIMEOUT_SECS",
                &get("QUORUMFS_LEAVE_TIMEOUT_SECS", "60"),
            )?),
        })
    }
}

fn parse<T: std::str::FromStr>(name: &str, value: &str) -> Result<T, String> {
    value
        .trim()
        .parse()
        .map_err(|_| format!("{name}: can't parse {value:?}"))
}

/// A byte count, with an optional Kubernetes-style suffix: `Ki`, `Mi` or `Gi`.
fn bytes(name: &str, value: &str) -> Result<u64, String> {
    let value = value.trim();
    let (number, shift) = [("Ki", 10), ("Mi", 20), ("Gi", 30)]
        .into_iter()
        .find_map(|(suffix, shift)| value.strip_suffix(suffix).map(|n| (n, shift)))
        .unwrap_or((value, 0));
    let n: u64 = parse(name, number)?;
    n.checked_mul(1 << shift)
        .ok_or_else(|| format!("{name}: {value:?} is too large"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn config(vars: &[(&str, &str)]) -> Result<Config, String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Config::from_env(|name| vars.get(name).cloned())
    }

    const KEY: (&str, &str) = ("QUORUMFS_GOSSIP_KEY", "sixteen-bytes-ok");

    #[test]
    fn defaults_need_only_the_gossip_key() {
        let c = config(&[KEY, ("HOSTNAME", "quorumfs-1")]).unwrap();
        assert_eq!(c.cluster_id, "quorumfs-demo");
        assert_eq!(c.tls_dir, PathBuf::from("/etc/quorumfs/tls"));
        assert_eq!((c.gossip_port, c.data_port), (7946, 7947));
        assert_eq!(c.http, "0.0.0.0:8080".parse().unwrap());
        assert_eq!(c.store_memory, 256 << 20);
        assert_eq!(c.replicas, 3);
        assert_eq!(c.zone, "quorumfs-1");
        assert!(!c.bootstrap);
        assert!(c.seeds.is_none() && c.advertise_ip.is_none());
    }

    #[test]
    fn node_zero_bootstraps_unless_told_otherwise() {
        assert!(
            config(&[KEY, ("HOSTNAME", "quorumfs-0")])
                .unwrap()
                .bootstrap
        );
        assert!(
            !config(&[KEY, ("HOSTNAME", "quorumfs-10")])
                .unwrap()
                .bootstrap
        );
        let off = [
            KEY,
            ("HOSTNAME", "quorumfs-0"),
            ("QUORUMFS_BOOTSTRAP", "false"),
        ];
        assert!(!config(&off).unwrap().bootstrap);
        assert!(config(&[KEY, ("QUORUMFS_BOOTSTRAP", "yes")]).is_err());
    }

    #[test]
    fn bad_values_are_refused_with_their_variable() {
        assert!(config(&[]).unwrap_err().contains("QUORUMFS_GOSSIP_KEY"));
        assert!(config(&[("QUORUMFS_GOSSIP_KEY", "short")]).is_err());
        let err = config(&[KEY, ("QUORUMFS_ADVERTISE_IP", "pod")]).unwrap_err();
        assert!(err.contains("QUORUMFS_ADVERTISE_IP"), "{err}");
    }

    #[test]
    fn byte_counts_take_suffixes() {
        assert_eq!(bytes("x", "1024").unwrap(), 1024);
        assert_eq!(bytes("x", "64Ki").unwrap(), 64 << 10);
        assert_eq!(bytes("x", "512Mi").unwrap(), 512 << 20);
        assert_eq!(bytes("x", "2Gi").unwrap(), 2 << 30);
        assert!(bytes("x", "1Ti").is_err());
        assert!(bytes("x", "99999999999999Gi").is_err());
    }
}
