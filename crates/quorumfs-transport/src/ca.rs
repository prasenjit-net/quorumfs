//! A cluster certificate authority, for deployments without a PKI of their own (feature
//! `certs`).

use std::fmt;
use std::sync::Arc;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use rustls::RootCertStore;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::ServerCertVerifier;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};

use crate::tls::{provider, tls_err};
use crate::{DEFAULT_SERVER_NAME, TlsConfig, TransportError};

/// The subject of every CA [`ClusterCa::new`] makes. Node certificates name it as their
/// issuer, so a CA loaded back from PEM signs exactly as the one that was generated.
const CA_NAME: &str = "quorumfs cluster CA";

/// A cluster CA: makes the node certificates that quorumfs's mutual TLS needs.
///
/// Every node of a cluster needs a certificate signed by one CA and carrying the shared
/// server name, `quorumfs` unless changed with [`TlsConfig::server_name`]. Deployments
/// with a PKI of their own issue those and load them with [`TlsConfig::from_pem`]; this
/// is for the others.
///
/// Make the CA once with [`new`](Self::new) and keep [`cert_pem`](Self::cert_pem) and
/// [`key_pem`](Self::key_pem) somewhere safe: a secret store, say. Each node then loads
/// the CA with [`from_pem`](Self::from_pem) and issues itself a certificate with
/// [`node_tls`](Self::node_tls), or an operator issues them ahead of time with
/// [`issue`](Self::issue). Anyone holding the CA key can join the cluster's data plane.
///
/// Certificates don't expire (rcgen's default validity runs to the year 4096). To rotate,
/// make a new CA, give every node both CA certificates in [`TlsConfig::from_pem`]'s `ca`,
/// restart the nodes one at a time with certificates from the new CA, then drop the old.
#[derive(Clone)]
pub struct ClusterCa {
    issuer: Arc<Issuer<'static, KeyPair>>,
    cert_pem: String,
    key_pem: String,
}

impl fmt::Debug for ClusterCa {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Leaves out the key.
        f.debug_struct("ClusterCa").finish_non_exhaustive()
    }
}

/// A node certificate from a [`ClusterCa`], as PEM: what [`TlsConfig::from_pem`] takes.
#[derive(Clone)]
pub struct NodeCert {
    /// The node's certificate.
    pub cert_pem: String,
    /// The node's private key.
    pub key_pem: String,
    /// The CA's certificate.
    pub ca_pem: String,
}

impl fmt::Debug for NodeCert {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Leaves out the key.
        f.debug_struct("NodeCert")
            .field("cert_pem", &self.cert_pem)
            .finish_non_exhaustive()
    }
}

impl NodeCert {
    /// TLS settings for the node, with the default server name.
    pub fn tls(&self) -> Result<TlsConfig, TransportError> {
        TlsConfig::from_pem(&self.cert_pem, &self.key_pem, &self.ca_pem)
    }
}

/// The CA's own settings: always the same, so that [`ClusterCa::from_pem`] can rebuild the
/// issuer from the key alone.
fn ca_params() -> Result<CertificateParams, TransportError> {
    let mut params = CertificateParams::new(Vec::<String>::new()).map_err(tls_err)?;
    let mut name = DistinguishedName::new();
    name.push(DnType::CommonName, CA_NAME);
    params.distinguished_name = name;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    Ok(params)
}

impl ClusterCa {
    /// A new CA with a fresh key.
    pub fn new() -> Result<Self, TransportError> {
        let key = KeyPair::generate().map_err(tls_err)?;
        let cert = ca_params()?.self_signed(&key).map_err(tls_err)?;
        let key_pem = key.serialize_pem();
        Ok(Self {
            issuer: Arc::new(Issuer::new(ca_params()?, key)),
            cert_pem: cert.pem(),
            key_pem,
        })
    }

    /// Load a CA that [`new`](Self::new) made, from its certificate and key.
    ///
    /// Fails if the pair can't sign certificates that the certificate verifies: a
    /// mismatched key, or a CA made by other tools.
    pub fn from_pem(
        cert_pem: impl AsRef<str>,
        key_pem: impl AsRef<str>,
    ) -> Result<Self, TransportError> {
        let key = KeyPair::from_pem(key_pem.as_ref()).map_err(tls_err)?;
        let ca = Self {
            issuer: Arc::new(Issuer::new(ca_params()?, key)),
            cert_pem: cert_pem.as_ref().to_owned(),
            key_pem: key_pem.as_ref().to_owned(),
        };
        ca.check()?;
        Ok(ca)
    }

    /// Issue a certificate and verify it against the CA certificate, as peers will.
    fn check(&self) -> Result<(), TransportError> {
        let probe = self.issue()?;
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(self.cert_pem.as_bytes()) {
            roots.add(cert.map_err(tls_err)?).map_err(tls_err)?;
        }
        let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider())
            .build()
            .map_err(tls_err)?;
        let leaf = CertificateDer::from_pem_slice(probe.cert_pem.as_bytes()).map_err(tls_err)?;
        let name = ServerName::try_from(DEFAULT_SERVER_NAME).map_err(tls_err)?;
        verifier
            .verify_server_cert(&leaf, &[], &name, &[], UnixTime::now())
            .map_err(|e| {
                tls_err(format!(
                    "the CA key doesn't match a certificate made by ClusterCa::new: {e}"
                ))
            })?;
        Ok(())
    }

    /// The CA's certificate, as PEM: give it to every node.
    pub fn cert_pem(&self) -> &str {
        &self.cert_pem
    }

    /// The CA's private key, as PEM. Keep it secret: it lets anyone join the cluster.
    pub fn key_pem(&self) -> &str {
        &self.key_pem
    }

    /// A node certificate carrying the default server name, `quorumfs`.
    pub fn issue(&self) -> Result<NodeCert, TransportError> {
        self.issue_for(DEFAULT_SERVER_NAME)
    }

    /// A node certificate carrying `server_name`, for clusters that set
    /// [`TlsConfig::server_name`].
    pub fn issue_for(&self, server_name: &str) -> Result<NodeCert, TransportError> {
        let key = KeyPair::generate().map_err(tls_err)?;
        let mut params = CertificateParams::new(vec![server_name.to_owned()]).map_err(tls_err)?;
        let mut name = DistinguishedName::new();
        name.push(DnType::CommonName, server_name);
        params.distinguished_name = name;
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let cert = params.signed_by(&key, &*self.issuer).map_err(tls_err)?;
        Ok(NodeCert {
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
            ca_pem: self.cert_pem.clone(),
        })
    }

    /// TLS settings for a node: a fresh certificate from this CA, with the default server
    /// name.
    pub fn node_tls(&self) -> Result<TlsConfig, TransportError> {
        self.issue()?.tls()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ca_loaded_from_pem_signs_like_the_original() {
        let ca = ClusterCa::new().unwrap();
        let loaded = ClusterCa::from_pem(ca.cert_pem(), ca.key_pem()).unwrap();
        // A certificate from the loaded CA verifies against the original certificate.
        let node = loaded.issue().unwrap();
        assert_eq!(node.ca_pem, ca.cert_pem());
        node.tls().unwrap();
    }

    #[test]
    fn a_mismatched_key_is_refused() {
        let a = ClusterCa::new().unwrap();
        let b = ClusterCa::new().unwrap();
        let err = ClusterCa::from_pem(a.cert_pem(), b.key_pem()).unwrap_err();
        assert!(err.to_string().contains("doesn't match"), "{err}");
    }

    #[test]
    fn debug_output_leaves_out_keys() {
        let ca = ClusterCa::new().unwrap();
        assert!(!format!("{ca:?}").contains("PRIVATE KEY"));
        assert!(!format!("{:?}", ca.issue().unwrap()).contains("PRIVATE KEY"));
    }
}
