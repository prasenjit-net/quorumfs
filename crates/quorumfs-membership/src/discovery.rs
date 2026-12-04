use std::net::SocketAddr;

/// Where a node finds seeds to announce itself to.
///
/// Seeds are resolved again before every announce, so a DNS name that tracks the current
/// pods (such as a Kubernetes headless service) keeps working as the cluster changes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Discovery {
    /// No seeds: only for a node that bootstraps a new cluster alone.
    #[default]
    None,
    /// A fixed list of gossip addresses.
    Static(Vec<SocketAddr>),
    /// A DNS name whose A/AAAA records are the seeds, as `host` (this node's gossip port is
    /// used) or `host:port`. Resolved with the system resolver.
    Dns(String),
}

impl Discovery {
    /// The current seed addresses. `default_port` applies to DNS names given without one.
    /// Resolution failures yield no seeds; the next announce tries again.
    pub async fn resolve(&self, default_port: u16) -> Vec<SocketAddr> {
        match self {
            Discovery::None => Vec::new(),
            Discovery::Static(addrs) => addrs.clone(),
            Discovery::Dns(name) => {
                let target = if name.contains(':') {
                    name.clone()
                } else {
                    format!("{name}:{default_port}")
                };
                match tokio::net::lookup_host(&target).await {
                    Ok(addrs) => {
                        let mut addrs: Vec<_> = addrs.collect();
                        addrs.sort();
                        addrs.dedup();
                        addrs
                    }
                    Err(e) => {
                        tracing::warn!(name = %target, error = %e, "seed lookup failed");
                        Vec::new()
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolves_static_and_dns_seeds() {
        let a: SocketAddr = "10.0.0.1:7946".parse().unwrap();
        assert_eq!(Discovery::Static(vec![a]).resolve(1).await, vec![a]);
        assert!(Discovery::None.resolve(1).await.is_empty());

        let local = Discovery::Dns("localhost".into()).resolve(7946).await;
        assert!(!local.is_empty());
        assert!(
            local
                .iter()
                .all(|s| s.port() == 7946 && s.ip().is_loopback())
        );
        let with_port = Discovery::Dns("localhost:9000".into()).resolve(7946).await;
        assert!(with_port.iter().all(|s| s.port() == 9000));
        assert!(
            Discovery::Dns("does-not-exist.invalid".into())
                .resolve(1)
                .await
                .is_empty()
        );
    }
}
