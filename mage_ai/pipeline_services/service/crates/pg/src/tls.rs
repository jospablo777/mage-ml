//! TLS as libpq does it, the same as the Rust block SDK's (sdk/src/postgres.rs), so a
//! profile connects the same way from blocks and from stream sinks: `disable`; `allow` and
//! `prefer` (TLS when offered, unchecked); `require` (unchecked, unless a root certificate
//! is given, which makes it `verify-ca`); `verify-ca` (the chain); `verify-full` (and the
//! name). The SDK keeps a copy, since it builds alone; `test_sdk_copies.py` keeps the
//! certificate checks of both the same.

use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, Error, RootCertStore, SignatureScheme};

/// What of the server's certificate is checked.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Check {
    None,
    Chain,
    Full,
}

pub fn connector(
    check: Check,
    root_file: Option<&str>,
) -> Result<tokio_postgres_rustls::MakeRustlsConnect, String> {
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(
        client_config(check, root_file)?,
    ))
}

/// The rustls settings of a check, for connections tokio-postgres does not make (logical
/// replication).
pub fn client_config(
    check: Check,
    root_file: Option<&str>,
) -> Result<rustls::ClientConfig, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let (check, roots) = trusted_roots(check, root_file, default_root_file())?;
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?;
    let config = if check == Check::Full {
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
        let webpki = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
            .build()
            .map_err(|e| e.to_string())?;
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Verifier {
                check,
                webpki,
                provider,
            }))
            .with_no_client_auth()
    };
    Ok(config)
}

/// The certificates a check trusts, as libpq: those of the root file alone when one is
/// given (`sslrootcert`); for `verify-ca` without one, libpq's `~/.postgresql/root.crt`
/// (`default_file`); otherwise the public certificate authorities. `sslrootcert=system` is
/// the public ones with the name checked, as libpq makes it. `verify-ca` against the public
/// authorities passed any publicly trusted certificate, whatever its name (I-1051).
fn trusted_roots(
    check: Check,
    root_file: Option<&str>,
    default_file: Option<String>,
) -> Result<(Check, RootCertStore), String> {
    let public = || RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let path = match root_file {
        Some("system") => return Ok((Check::Full, public())),
        Some(path) => path.to_owned(),
        None if check == Check::Chain => default_file.ok_or_else(|| {
            "sslmode=verify-ca checks the server's certificate against the root certificates \
             of sslrootcert, which is not given, and ~/.postgresql/root.crt does not exist: \
             add sslrootcert=/path/to/ca.pem, or use sslmode=verify-full to trust the public \
             certificate authorities"
                .to_string()
        })?,
        None => return Ok((check, public())),
    };
    let mut roots = RootCertStore::empty();
    let certificates = CertificateDer::pem_file_iter(&path)
        .map_err(|e| format!("could not read the root certificates in {path}: {e}"))?;
    for certificate in certificates {
        let certificate =
            certificate.map_err(|e| format!("{path} is not a PEM certificate: {e}"))?;
        roots
            .add(certificate)
            .map_err(|e| format!("{path} holds a certificate rustls can't use: {e}"))?;
    }
    if roots.is_empty() {
        return Err(format!("{path} holds no certificate"));
    }
    Ok((check, roots))
}

/// libpq's default root certificate file, when it exists.
fn default_root_file() -> Option<String> {
    let path = std::path::Path::new(&std::env::var_os("HOME")?).join(".postgresql/root.crt");
    path.is_file().then(|| path.to_string_lossy().into_owned())
}

/// `require` and `verify-ca`: the handshake's signatures are always verified, the
/// certificate's chain only for `verify-ca`, its name never.
#[derive(Debug)]
struct Verifier {
    check: Check,
    webpki: Arc<WebPkiServerVerifier>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if self.check == Check::None {
            return Ok(ServerCertVerified::assertion());
        }
        match self.webpki.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Err(Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_CA: &str = "-----BEGIN CERTIFICATE-----\n\
MIIBdzCCAR6gAwIBAgIUI200A+81UFrGV8I3SBRge5vgFAUwCgYIKoZIzj0EAwIw\n\
GTEXMBUGA1UEAwwOTWFnZU1MIHRlc3QgQ0EwIBcNMjYxMjEzMTkxMDMxWhgPMjEy\n\
NjExMTkxOTEwMzFaMBkxFzAVBgNVBAMMDk1hZ2VNTCB0ZXN0IENBMFkwEwYHKoZI\n\
zj0CAQYIKoZIzj0DAQcDQgAEZmW8aX/sBjdcu9/0S6oWcTu0heNgjrtdRpA8/2vT\n\
Sp8gMEgKpWPTu5PgZ2eI48y5RWRM7Q5c+HvOMWBNf1Mf3qNCMEAwHQYDVR0OBBYE\n\
FOUUS/RDSW3+mLSzs4HsaUxNRbasMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/\n\
BAQDAgIEMAoGCCqGSM49BAMCA0cAMEQCID5ym5T3a7Z/DJVNKmou9pBQJF+i7a/E\n\
oyYlbn3m7dLVAiBnhG3vd4Z9ompxlaZosYvm99D5GTtIsqGMEC/JGrJphQ==\n\
-----END CERTIFICATE-----";

    fn ca_file(name: &str) -> String {
        let path =
            std::env::temp_dir().join(format!("mage-test-ca-{name}-{}.pem", std::process::id()));
        std::fs::write(&path, TEST_CA).unwrap();
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn a_root_file_is_trusted_alone() {
        let path = ca_file("alone");
        for check in [Check::Chain, Check::Full] {
            let (kept, roots) = trusted_roots(check, Some(&path), None).unwrap();
            assert_eq!((kept, roots.len()), (check, 1));
        }
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn verify_ca_without_a_root_file_takes_libpqs_or_none() {
        let error = trusted_roots(Check::Chain, None, None).unwrap_err();
        assert!(error.contains("sslrootcert"), "{error}");
        let path = ca_file("default");
        let (_, roots) = trusted_roots(Check::Chain, None, Some(path.clone())).unwrap();
        assert_eq!(roots.len(), 1);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn verify_full_and_system_trust_the_public_authorities() {
        let (check, roots) = trusted_roots(Check::Full, None, None).unwrap();
        assert_eq!(check, Check::Full);
        assert!(roots.len() > 100, "{}", roots.len());
        let (check, roots) = trusted_roots(Check::Chain, Some("system"), None).unwrap();
        assert_eq!(check, Check::Full);
        assert!(roots.len() > 100, "{}", roots.len());
    }
}
