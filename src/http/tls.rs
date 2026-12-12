//! Loads the PKCS#12 certificate the server hands out (`hathcert.p12`, protected with
//! the client key) into a rustls server configuration.

use std::path::Path;
use std::sync::Arc;

use p12_keystore::{KeyStore, KeyStoreEntry, Pkcs12ImportPolicy};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

/// The alias the server stores the certificate under.
pub const CERT_ALIAS: &str = "hath.network";

pub struct LoadedCert {
    pub config: Arc<ServerConfig>,
    /// `notAfter` of the client certificate, in Unix seconds.
    pub not_after: i64,
    pub subject: String,
}

pub fn load_pkcs12(path: &Path, password: &str) -> Result<LoadedCert, String> {
    let data = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    load_pkcs12_bytes(&data, password)
}

pub fn load_pkcs12_bytes(data: &[u8], password: &str) -> Result<LoadedCert, String> {
    let ks = KeyStore::from_pkcs12(data, password, Pkcs12ImportPolicy::Relaxed)
        .map_err(|e| format!("Could not load the certificate keystore: {e}"))?;

    let chain = match ks.entry(CERT_ALIAS) {
        Some(KeyStoreEntry::PrivateKeyChain(c)) => c,
        _ => ks
            .private_key_chain()
            .map(|(_, c)| c)
            .ok_or("The certificate keystore has no private key")?,
    };

    let certs: Vec<CertificateDer<'static>> = chain
        .certs()
        .iter()
        .map(|c| CertificateDer::from(c.as_der().to_vec()))
        .collect();
    let leaf = certs
        .first()
        .ok_or("The certificate keystore has no certificate")?;

    let (_, parsed) = x509_parser::parse_x509_certificate(leaf)
        .map_err(|e| format!("Could not parse the certificate: {e}"))?;
    let not_after = parsed.validity().not_after.timestamp();
    let subject = parsed.subject().to_string();

    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(chain.key().as_der().to_vec()));

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("Could not use the certificate: {e}"))?;

    Ok(LoadedCert {
        config: Arc::new(config),
        not_after,
        subject,
    })
}

/// Builds a PKCS#12 file like the server's, for tests.
#[cfg(test)]
pub(crate) fn test_pkcs12(password: &str, not_after: (i32, u8, u8)) -> Vec<u8> {
    use p12_keystore::{Certificate, PrivateKey, PrivateKeyChain};

    let mut params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params.not_after = rcgen::date_time_ymd(not_after.0, not_after.1, not_after.2);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();

    let chain = PrivateKeyChain::new(
        "1",
        PrivateKey::from_der(&key.serialize_der()).unwrap(),
        [Certificate::from_der(cert.der()).unwrap()],
    );
    let mut ks = KeyStore::new();
    ks.add_entry(CERT_ALIAS, KeyStoreEntry::PrivateKeyChain(chain));
    ks.writer(password).write().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_generated_keystore() {
        let p12 = test_pkcs12("abcdefghij0123456789", (2099, 1, 1));
        let c = load_pkcs12_bytes(&p12, "abcdefghij0123456789").unwrap();
        assert!(c.not_after > 4_000_000_000);
        assert!(load_pkcs12_bytes(&p12, "wrong").is_err());
    }
}
