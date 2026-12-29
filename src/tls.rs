//! TLS configuration shared by the first connection and reconnects.

use std::{fmt, io};

use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
use tokio_rustls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, ServerName,
    pem::{self, PemObject},
};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::{Error, Result};

/// TLS settings for [`ConnectOptions::tls`](crate::ConnectOptions::tls).
/// Clones share the parsed credentials and trust store.
#[derive(Clone)]
pub struct TlsOptions {
    name: ServerName<'static>,
    connector: TlsConnector,
}

impl fmt::Debug for TlsOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsOptions").field("server_name", &self.name).finish_non_exhaustive()
    }
}

fn tls_error(
    context: &'static str,
    source: impl std::error::Error + Send + Sync + 'static,
) -> Error {
    Error::Tls { context, source: Box::new(source) }
}

fn pem_error(context: &'static str, error: pem::Error) -> Error {
    // Malformed section markers can contain the original input, including key bytes.
    match error {
        pem::Error::IllegalSectionStart { .. } => tls_error(
            context,
            io::Error::new(io::ErrorKind::InvalidData, "invalid PEM section header"),
        ),
        pem::Error::MissingSectionEnd { .. } => tls_error(
            context,
            io::Error::new(io::ErrorKind::InvalidData, "missing PEM section footer"),
        ),
        _ => tls_error(context, error),
    }
}

pub(crate) fn handshake_error(err: io::Error) -> Error {
    if err.kind() == io::ErrorKind::InvalidData {
        tls_error("handshake", err)
    } else {
        Error::Io(err)
    }
}

impl TlsOptions {
    /// Verify the server name or IP address against the supplied PEM CA bundle.
    /// Only certificates in this bundle are trusted. Omit the port from `server_name`.
    ///
    /// # Errors
    /// Returns an error for an invalid server name, malformed CA or empty trust store.
    pub fn new(server_name: &str, ca_pem: &[u8]) -> Result<Self> {
        Self::build(server_name, ca_pem, None)
    }

    /// Verify the server as in [`Self::new`] and supply a client identity for mutual TLS.
    /// Provide a PEM chain with the client certificate first and an unencrypted PEM key.
    ///
    /// # Errors
    /// In addition to [`Self::new`] errors, rejects invalid or mismatched credentials.
    pub fn with_client_auth(
        server_name: &str,
        ca_pem: &[u8],
        chain_pem: &[u8],
        key_pem: &[u8],
    ) -> Result<Self> {
        Self::build(server_name, ca_pem, Some((chain_pem, key_pem)))
    }

    pub(crate) async fn connect(
        &self,
        stream: tokio::net::TcpStream,
    ) -> Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>> {
        self.connector.connect(self.name.clone(), stream).await.map_err(handshake_error)
    }

    fn build(server_name: &str, ca_pem: &[u8], identity: Option<(&[u8], &[u8])>) -> Result<Self> {
        let name = ServerName::try_from(server_name)
            .map_err(|err| tls_error("server name", err))?
            .to_owned();
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_pem) {
            let cert = cert.map_err(|err| pem_error("CA PEM", err))?;
            roots.add(cert).map_err(|err| tls_error("CA certificate", err))?;
        }
        if roots.is_empty() {
            return Err(Error::InvalidInput("TLS requires at least one CA certificate"));
        }
        let builder = ClientConfig::builder_with_provider(default_provider().into())
            .with_safe_default_protocol_versions()
            .map_err(|err| tls_error("protocol versions", err))?
            .with_root_certificates(roots);
        let config = if let Some((chain, key)) = identity {
            let certs = CertificateDer::pem_slice_iter(chain)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|err| pem_error("client certificate PEM", err))?;
            let key = PrivateKeyDer::from_pem_slice(key)
                .map_err(|err| pem_error("client key PEM", err))?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|err| tls_error("client certificate chain or key", err))?
        } else {
            builder.with_no_client_auth()
        };
        Ok(Self { name, connector: TlsConnector::from(std::sync::Arc::new(config)) })
    }
}
