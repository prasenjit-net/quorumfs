use quorumfs_transport::{DEFAULT_SERVER_NAME, TlsConfig};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};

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

/// A throwaway cluster CA for tests.
pub struct TestCa {
    cert: Certificate,
    key: KeyPair,
}

impl TestCa {
    /// A new CA with a fresh key.
    pub fn new() -> Self {
        let key = KeyPair::generate().expect("key generation");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("CA params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let cert = params.self_signed(&key).expect("CA certificate");
        Self { cert, key }
    }

    /// A node certificate carrying the default server name.
    pub fn node_pem(&self) -> NodePem {
        let key = KeyPair::generate().expect("key generation");
        let mut params =
            CertificateParams::new(vec![DEFAULT_SERVER_NAME.to_owned()]).expect("node params");
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = params
            .signed_by(&key, &self.cert, &self.key)
            .expect("node certificate");
        NodePem {
            cert: cert.pem(),
            key: key.serialize_pem(),
            ca: self.cert.pem(),
        }
    }

    /// TLS settings for a node of this CA.
    pub fn node_tls(&self) -> TlsConfig {
        let pem = self.node_pem();
        TlsConfig::from_pem(pem.cert, pem.key, pem.ca).expect("valid test certificates")
    }
}

impl Default for TestCa {
    fn default() -> Self {
        Self::new()
    }
}
