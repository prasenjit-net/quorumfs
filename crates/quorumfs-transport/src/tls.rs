use std::fmt;
use std::sync::Arc;

use rustls::RootCertStore;
use rustls::crypto::CryptoProvider;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::{Handshake, TransportError};

/// ALPN protocol id for quorumfs's QUIC connections.
pub(crate) const ALPN: &[u8] = b"quorumfs/1";

/// The DNS name peers check in each other's certificates, unless changed with
/// [`TlsConfig::server_name`].
pub const DEFAULT_SERVER_NAME: &str = "quorumfs";

/// TLS settings for QUIC: mutual TLS against a cluster CA.
///
/// Every node presents a certificate chain signed by the CA and checks that its peer does
/// the same. Peers are dialled by IP address, so certificates are checked against one shared
/// DNS name rather than per-node names: every node certificate must carry that name
/// (`quorumfs` by default) as a subject alternative name.
#[derive(Clone)]
pub struct TlsConfig {
    pub(crate) server: Arc<rustls::ServerConfig>,
    pub(crate) client: Arc<rustls::ClientConfig>,
    pub(crate) server_name: String,
}

impl fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsConfig")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

pub(crate) fn tls_err(e: impl fmt::Display) -> TransportError {
    TransportError::Tls(e.to_string())
}

pub(crate) fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

impl TlsConfig {
    /// Mutual TLS from PEM: this node's certificate chain, its private key, and the cluster
    /// CA certificates.
    pub fn from_pem(
        cert_chain: impl AsRef<[u8]>,
        key: impl AsRef<[u8]>,
        ca: impl AsRef<[u8]>,
    ) -> Result<Self, TransportError> {
        let certs = CertificateDer::pem_slice_iter(cert_chain.as_ref())
            .collect::<Result<Vec<_>, _>>()
            .map_err(tls_err)?;
        if certs.is_empty() {
            return Err(tls_err("no certificate in the certificate chain"));
        }
        let key = PrivateKeyDer::from_pem_slice(key.as_ref()).map_err(tls_err)?;
        let mut roots = RootCertStore::empty();
        for ca in CertificateDer::pem_slice_iter(ca.as_ref()) {
            roots.add(ca.map_err(tls_err)?).map_err(tls_err)?;
        }
        if roots.is_empty() {
            return Err(tls_err("no CA certificate"));
        }
        Self::mutual(certs, key, Arc::new(roots))
    }

    fn mutual(
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        roots: Arc<RootCertStore>,
    ) -> Result<Self, TransportError> {
        let provider = provider();
        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
            .build()
            .map_err(tls_err)?;
        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(tls_err)?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs.clone(), key.clone_key())
            .map_err(tls_err)?;
        server.alpn_protocols = vec![ALPN.to_vec()];
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(tls_err)?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .map_err(tls_err)?;
        client.alpn_protocols = vec![ALPN.to_vec()];
        Ok(Self {
            server: Arc::new(server),
            client: Arc::new(client),
            server_name: DEFAULT_SERVER_NAME.to_owned(),
        })
    }

    /// Talk only to peers with a compatible [`Handshake`]. Without one, any peer with a
    /// valid certificate is accepted.
    pub fn handshake(mut self, handshake: &Handshake) -> Self {
        let ids = handshake.alpn_ids();
        let mut server = (*self.server).clone();
        server.alpn_protocols = ids.clone();
        let mut client = (*self.client).clone();
        client.alpn_protocols = ids;
        self.server = Arc::new(server);
        self.client = Arc::new(client);
        self
    }

    /// Check peer certificates against `name` instead of [`DEFAULT_SERVER_NAME`].
    pub fn server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = name.into();
        self
    }

    /// A throwaway self-signed certificate, with no peer verification at all.
    ///
    /// For local development only: anyone who can reach the port can join the data plane.
    #[cfg(feature = "dev-insecure")]
    pub fn insecure_self_signed() -> Result<Self, TransportError> {
        use rustls_pki_types::PrivatePkcs8KeyDer;

        let generated = rcgen::generate_simple_self_signed(vec![DEFAULT_SERVER_NAME.to_owned()])
            .map_err(tls_err)?;
        let cert = generated.cert.der().clone();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            generated.signing_key.serialize_der(),
        ));
        let provider = provider();
        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(tls_err)?
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .map_err(tls_err)?;
        server.alpn_protocols = vec![ALPN.to_vec()];
        let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(tls_err)?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(insecure::AcceptAnyServer(provider)))
            .with_no_client_auth();
        client.alpn_protocols = vec![ALPN.to_vec()];
        Ok(Self {
            server: Arc::new(server),
            client: Arc::new(client),
            server_name: DEFAULT_SERVER_NAME.to_owned(),
        })
    }
}

#[cfg(feature = "dev-insecure")]
mod insecure {
    use std::sync::Arc;

    use rustls::DigitallySignedStruct;
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::crypto::CryptoProvider;
    use rustls_pki_types::{CertificateDer, ServerName, UnixTime};

    /// Accepts any server certificate, but still checks handshake signatures.
    #[derive(Debug)]
    pub(super) struct AcceptAnyServer(pub(super) Arc<CryptoProvider>);

    impl ServerCertVerifier for AcceptAnyServer {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }
}
