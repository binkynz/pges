//! TLS for `https` endpoints: checking the client's certificates up front, and telling a refused
//! certificate from a failure that may pass.

#[cfg(feature = "wake-grpc-tls")]
use std::{fmt, time::Duration};

use crate::waker::grpc;
#[cfg(feature = "wake-grpc-tls")]
use crate::waker::grpc::TlsError;

#[cfg(feature = "wake-grpc-tls")]
impl grpc::ClientTls {
    /// Trusts the operating system's root certificates. If none can be loaded, every `https` endpoint fails
    /// with that reason.
    pub fn system_roots() -> Self {
        Self {
            config: tonic::transport::ClientTlsConfig::new()
                .with_native_roots()
                .timeout(TLS_HANDSHAKE_TIMEOUT),
        }
    }

    /// Trusts only `ca`, PEM: servers must present a certificate it signed.
    ///
    /// Fails with [`TlsError`] when `ca` holds no certificate, unreadable PEM, or a certificate that
    /// cannot be a trust anchor.
    pub fn ca(ca: impl AsRef<[u8]>) -> Result<Self, TlsError> {
        ca_certificates(ca.as_ref())?;

        Self::checked(
            tonic::transport::ClientTlsConfig::new()
                .ca_certificate(tonic::transport::Certificate::from_pem(ca))
                .timeout(TLS_HANDSHAKE_TIMEOUT),
        )
    }

    /// Presents the certificate chain `cert` with its private key `key`, both PEM, to servers that require
    /// client certificates.
    ///
    /// Fails with [`TlsError`] when they cannot be used: no certificate or no private key, more than one
    /// key, unreadable PEM, an invalid certificate, or a key that does not match it. With
    /// [`ClientTls::system_roots`](grpc::ClientTls::system_roots), also when the system has no root
    /// certificates.
    pub fn identity(self, cert: impl AsRef<[u8]>, key: impl AsRef<[u8]>) -> Result<Self, TlsError> {
        certificates(cert.as_ref())?;
        private_key(key.as_ref())?;

        Self::checked(
            self.config
                .identity(tonic::transport::Identity::from_pem(cert, key)),
        )
    }

    /// Builds the rustls configuration once, so bad certificates fail here, not on every connection attempt.
    fn checked(config: tonic::transport::ClientTlsConfig) -> Result<Self, TlsError> {
        tonic::transport::Endpoint::from_static("https://localhost")
            .tls_config(config.clone())
            .map_err(|error| refused(&error))?;

        Ok(Self { config })
    }
}

/// Checks that `pem` holds certificates, and only readable ones: tonic accepts text with none.
#[cfg(feature = "wake-grpc-tls")]
fn certificates(pem: &[u8]) -> Result<(), TlsError> {
    match pem_certificates(pem) {
        Ok(certificates) if certificates.is_empty() => Err(TlsError::NoCertificate),
        Ok(_) => Ok(()),
        Err(error) => Err(TlsError::UnreadableCertificate {
            reason: error.to_string(),
        }),
    }
}

/// Checks that `pem` holds certificates that can all be trust anchors: tonic skips those that cannot.
#[cfg(feature = "wake-grpc-tls")]
fn ca_certificates(pem: &[u8]) -> Result<(), TlsError> {
    let certificates =
        pem_certificates(pem).map_err(|error| TlsError::UnreadableCaCertificate {
            reason: error.to_string(),
        })?;
    if certificates.is_empty() {
        return Err(TlsError::NoCaCertificate);
    }

    let mut roots = rustls::RootCertStore::empty();
    for certificate in certificates {
        roots
            .add(certificate)
            .map_err(|error| TlsError::InvalidCaCertificate {
                reason: error.to_string(),
            })?;
    }

    Ok(())
}

/// Checks that `pem` holds exactly one private key: tonic takes the first and ignores the rest.
#[cfg(feature = "wake-grpc-tls")]
fn private_key(pem: &[u8]) -> Result<(), TlsError> {
    use rustls_pki_types::pem::PemObject as _;

    let keys = rustls_pki_types::PrivateKeyDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| TlsError::UnreadablePrivateKey {
            reason: error.to_string(),
        })?;

    match keys.len() {
        0 => Err(TlsError::NoPrivateKey),
        1 => Ok(()),
        count => Err(TlsError::MultiplePrivateKeys { count }),
    }
}

/// The certificates in `pem`, skipping its other sections.
#[cfg(feature = "wake-grpc-tls")]
fn pem_certificates(
    pem: &[u8],
) -> Result<Vec<rustls_pki_types::CertificateDer<'static>>, rustls_pki_types::pem::Error> {
    use rustls_pki_types::pem::PemObject as _;

    rustls_pki_types::CertificateDer::pem_slice_iter(pem).collect()
}

/// Why tonic refused the settings, from the rustls error it wraps. The PEM was checked before, so what is
/// left is the key and the certificate themselves.
#[cfg(feature = "wake-grpc-tls")]
fn refused(error: &tonic::transport::Error) -> TlsError {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        match cause.downcast_ref::<rustls::Error>() {
            Some(rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch)) => {
                return TlsError::KeyMismatch;
            }
            Some(tls @ rustls::Error::InvalidCertificate(_)) => {
                return TlsError::InvalidCertificate {
                    reason: tls.to_string(),
                };
            }
            Some(_) => break,
            None => source = cause.source(),
        }
    }

    TlsError::Rejected {
        reason: grpc::connect::chain(error),
    }
}

#[cfg(feature = "wake-grpc-tls")]
impl fmt::Debug for grpc::ClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTls").finish_non_exhaustive()
    }
}

/// How long a TLS handshake may take. It is set so that a stalled handshake ends; an attempt's own
/// [`GrpcConfig::connect_timeout`](grpc::GrpcConfig::connect_timeout), 5 s by default, usually ends it first.
#[cfg(feature = "wake-grpc-tls")]
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// [`Rejection::Tls`](grpc::Rejection::Tls) if `error`, or an error it wraps, is a TLS failure caused by a
/// certificate.
#[cfg(feature = "wake-grpc-tls")]
pub(super) fn tls_rejection(error: &(dyn std::error::Error + 'static)) -> Option<grpc::Rejection> {
    let mut next = Some(error);
    while let Some(current) = next {
        if let Some(tls) = current.downcast_ref::<rustls::Error>() {
            return certificate_failure(tls).then_some(grpc::Rejection::Tls);
        }
        // `io::Error::source` skips the error it wraps, which is where rustls puts its own.
        if let Some(io) = current.downcast_ref::<std::io::Error>()
            && let Some(inner) = io.get_ref()
            && let Some(rejection) = tls_rejection(inner)
        {
            return Some(rejection);
        }
        next = current.source();
    }

    None
}

#[cfg(not(feature = "wake-grpc-tls"))]
pub(super) fn tls_rejection(_error: &(dyn std::error::Error + 'static)) -> Option<grpc::Rejection> {
    None
}

/// Whether a TLS error comes from a certificate, which a retry does not change.
#[cfg(feature = "wake-grpc-tls")]
fn certificate_failure(error: &rustls::Error) -> bool {
    use rustls::AlertDescription as Alert;

    match error {
        rustls::Error::InvalidCertificate(_)
        | rustls::Error::NoCertificatesPresented
        | rustls::Error::PeerIncompatible(_) => true,
        rustls::Error::AlertReceived(alert) => matches!(
            alert,
            Alert::BadCertificate
                | Alert::UnsupportedCertificate
                | Alert::CertificateRevoked
                | Alert::CertificateExpired
                | Alert::CertificateUnknown
                | Alert::UnknownCA
                | Alert::AccessDenied
                | Alert::CertificateRequired
        ),
        _ => false,
    }
}

#[cfg(all(test, feature = "wake-grpc-tls"))]
mod tests {
    use super::*;
    use crate::waker::grpc::ClientTls;

    /// A PEM section that never ends.
    #[cfg(feature = "wake-grpc-tls")]
    const UNTERMINATED: &str = "-----BEGIN CERTIFICATE-----\nAAAA\n";
    /// A certificate whose DER is three zero bytes.
    #[cfg(feature = "wake-grpc-tls")]
    const GARBAGE_CERTIFICATE: &str =
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    /// A PKCS#8 private key whose DER is three zero bytes.
    #[cfg(feature = "wake-grpc-tls")]
    const GARBAGE_KEY: &str = "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n";

    #[cfg(feature = "wake-grpc-tls")]
    #[test]
    fn valid_tls_files_are_accepted() {
        let pki = pges_testing::tls::Pki::generate().unwrap();

        let tls = ClientTls::ca(&pki.ca).unwrap();
        assert!(tls.identity(&pki.client_cert, &pki.client_key).is_ok());
    }

    /// The debug form names the type and shows none of the certificates or the key.
    #[cfg(feature = "wake-grpc-tls")]
    #[test]
    fn the_debug_form_hides_the_files() {
        let pki = pges_testing::tls::Pki::generate().unwrap();
        let tls = ClientTls::ca(&pki.ca)
            .unwrap()
            .identity(&pki.client_cert, &pki.client_key)
            .unwrap();

        assert_eq!(format!("{tls:?}"), "ClientTls { .. }");
    }

    #[cfg(feature = "wake-grpc-tls")]
    #[test]
    fn each_unusable_ca_is_refused_up_front_with_its_cause() {
        let pki = pges_testing::tls::Pki::generate().unwrap();
        let refused = |ca: &str| ClientTls::ca(ca).unwrap_err();

        assert_eq!(refused("not a certificate"), TlsError::NoCaCertificate);
        assert_eq!(refused(&pki.client_key), TlsError::NoCaCertificate);
        assert!(matches!(
            refused(UNTERMINATED),
            TlsError::UnreadableCaCertificate { .. }
        ));
        assert!(matches!(
            refused(&format!("{}{GARBAGE_CERTIFICATE}", pki.ca)),
            TlsError::InvalidCaCertificate { .. }
        ));
    }

    #[cfg(feature = "wake-grpc-tls")]
    #[test]
    fn each_unusable_client_identity_is_refused_up_front_with_its_cause() {
        let pki = pges_testing::tls::Pki::generate().unwrap();
        let tls = ClientTls::ca(&pki.ca).unwrap();
        let refused = |cert: &str, key: &str| tls.clone().identity(cert, key).unwrap_err();

        assert_eq!(
            refused("not a certificate", &pki.client_key),
            TlsError::NoCertificate
        );
        assert!(matches!(
            refused(UNTERMINATED, &pki.client_key),
            TlsError::UnreadableCertificate { .. }
        ));
        assert!(matches!(
            refused(GARBAGE_CERTIFICATE, &pki.client_key),
            TlsError::InvalidCertificate { .. }
        ));
        assert_eq!(
            refused(&pki.client_cert, &pki.client_cert),
            TlsError::NoPrivateKey
        );
        assert!(matches!(
            refused(&pki.client_cert, "-----BEGIN PRIVATE KEY-----\nAAAA\n"),
            TlsError::UnreadablePrivateKey { .. }
        ));
        assert_eq!(
            refused(
                &pki.client_cert,
                &format!("{}{}", pki.client_key, pki.server_key)
            ),
            TlsError::MultiplePrivateKeys { count: 2 }
        );
        assert_eq!(
            refused(&pki.client_cert, &pki.server_key),
            TlsError::KeyMismatch
        );
        assert!(matches!(
            refused(&pki.client_cert, GARBAGE_KEY),
            TlsError::Rejected { .. }
        ));
    }
}
