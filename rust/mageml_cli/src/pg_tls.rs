//! TLS to the metadata database as libpq does it: `disable`; `allow` and `prefer` (TLS when
//! offered, unchecked); `require` (unchecked, unless a root certificate is given, which
//! makes it `verify-ca`); `verify-ca` (the chain); `verify-full` (and the name). A copy of the
//! engine's (`crates/pg/src/tls.rs`), since the CLI builds alone; `test_sdk_copies.py` keeps
//! the certificate checks of the copies the same. The URL's `sslmode` and `sslrootcert` are
//! libpq's, which the postgres crate does not read: `verify-ca` made the URL invalid.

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

/// The rustls settings of a check, for connections tokio-postgres does not make (logical
/// replication).
pub fn client_config(
    check: Check,
    root_file: Option<&str>,
) -> Result<rustls::ClientConfig, String> {
    // ring, as the engine's PostgreSQL client: no C toolchain beyond cc to build. It lacks
    // the post-quantum key exchange that aws-lc-rs adds.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(path) = root_file {
        let certificates = CertificateDer::pem_file_iter(path)
            .map_err(|e| format!("could not read the root certificates in {path}: {e}"))?;
        for certificate in certificates {
            let certificate =
                certificate.map_err(|e| format!("{path} is not a PEM certificate: {e}"))?;
            roots
                .add(certificate)
                .map_err(|e| format!("{path} holds a certificate rustls can't use: {e}"))?;
        }
    }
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

/// The URL without `sslmode` and `sslrootcert`, and their values.
pub fn split_tls(url: &str) -> (String, Option<String>, Option<String>) {
    let Some((base, query)) = url.split_once('?') else {
        return (url.to_string(), None, None);
    };
    let (mut sslmode, mut sslrootcert) = (None, None);
    let kept: Vec<&str> = query
        .split('&')
        .filter(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            match key {
                "sslmode" => sslmode = Some(percent_decode(value)),
                "sslrootcert" => sslrootcert = Some(percent_decode(value)),
                _ => return true,
            }
            false
        })
        .collect();
    let rest = if kept.is_empty() {
        base.to_string()
    } else {
        format!("{base}?{}", kept.join("&"))
    };
    (rest, sslmode, sslrootcert)
}

/// The postgres crate's mode and the check of the server's certificate, as libpq reads them.
pub fn tls_mode(
    sslmode: Option<&str>,
    sslrootcert: Option<&str>,
) -> Result<(postgres::config::SslMode, Check), String> {
    use postgres::config::SslMode;

    Ok(match sslmode.unwrap_or("prefer") {
        "disable" => (SslMode::Disable, Check::None),
        "allow" | "prefer" => (SslMode::Prefer, Check::None),
        "require" if sslrootcert.is_some() => (SslMode::Require, Check::Chain),
        "require" => (SslMode::Require, Check::None),
        "verify-ca" => (SslMode::Require, Check::Chain),
        "verify-full" => (SslMode::Require, Check::Full),
        other => {
            return Err(format!(
                "sslmode {other} is not one of disable, allow, prefer, require, verify-ca, \
                 verify-full"
            ));
        }
    })
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Some(byte) = std::str::from_utf8(&bytes[i + 1..i + 3])
                .ok()
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
        {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_settings_come_out_of_the_url() {
        let (rest, mode, root) = split_tls(
            "postgresql://u:p@h/db?sslmode=verify-ca&options=-csearch_path%3Dmage&sslrootcert=%2Fca.pem",
        );
        assert_eq!(rest, "postgresql://u:p@h/db?options=-csearch_path%3Dmage");
        assert_eq!(mode.as_deref(), Some("verify-ca"));
        assert_eq!(root.as_deref(), Some("/ca.pem"));
        assert_eq!(
            split_tls("postgresql://h/db?sslmode=require").0,
            "postgresql://h/db"
        );
        assert_eq!(split_tls("postgresql://h/db").1, None);
    }

    #[test]
    fn modes_are_libpq_s() {
        use postgres::config::SslMode;

        assert_eq!(
            tls_mode(None, None).unwrap(),
            (SslMode::Prefer, Check::None)
        );
        assert_eq!(
            tls_mode(Some("require"), None).unwrap(),
            (SslMode::Require, Check::None)
        );
        assert_eq!(
            tls_mode(Some("require"), Some("/ca.pem")).unwrap(),
            (SslMode::Require, Check::Chain)
        );
        assert_eq!(tls_mode(Some("verify-ca"), None).unwrap().1, Check::Chain);
        assert_eq!(tls_mode(Some("verify-full"), None).unwrap().1, Check::Full);
        assert_eq!(tls_mode(Some("disable"), None).unwrap().0, SslMode::Disable);
        assert!(
            tls_mode(Some("verify"), None)
                .unwrap_err()
                .contains("verify-full")
        );
    }

    #[test]
    fn a_root_file_that_is_not_there_is_named() {
        let error = client_config(Check::Chain, Some("/no/such/ca.pem")).unwrap_err();
        assert!(error.contains("/no/such/ca.pem"), "{error}");
    }
}
