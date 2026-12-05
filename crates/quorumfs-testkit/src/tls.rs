use quorumfs_transport::{ClusterCa, TlsConfig};

/// A node's certificate, key and cluster CA, as PEM.
#[derive(Clone, Debug)]
pub struct NodePem {
    /// The node's certificate.
    pub cert: String,
    /// The node's private key.
    pub key: String,
    /// The cluster CA certificate.
    pub ca: String,
}

/// A throwaway cluster CA for tests: a [`ClusterCa`] that panics instead of failing.
pub struct TestCa {
    ca: ClusterCa,
}

impl TestCa {
    /// A new CA with a fresh key.
    pub fn new() -> Self {
        Self {
            ca: ClusterCa::new().expect("CA certificate"),
        }
    }

    /// A node certificate carrying the default server name.
    pub fn node_pem(&self) -> NodePem {
        let node = self.ca.issue().expect("node certificate");
        NodePem {
            cert: node.cert_pem,
            key: node.key_pem,
            ca: node.ca_pem,
        }
    }

    /// TLS settings for a node of this CA.
    pub fn node_tls(&self) -> TlsConfig {
        self.ca.node_tls().expect("valid test certificates")
    }
}

impl Default for TestCa {
    fn default() -> Self {
        Self::new()
    }
}
