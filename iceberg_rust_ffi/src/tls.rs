//! Selection of the TLS crypto provider.

/// Installs aws-lc-rs as the process-wide rustls `CryptoProvider`.
///
/// The HTTP clients in this library (REST catalog, storage) are built on rustls, and a
/// client that is not given a provider uses the process default. Without one, which
/// provider a client ends up with depends on the features of the `reqwest` version it was
/// built with: `ring` has no ML-KEM at all, and aws-lc-rs only offers a post-quantum key
/// share first when rustls' `prefer-post-quantum` feature is on, which no dependency
/// enables. In both cases servers negotiate a classical key exchange
/// (X25519/P-256/P-384), and recorded traffic can be decrypted by a future quantum
/// computer.
///
/// With this provider installed (and `prefer-post-quantum` enabled in `Cargo.toml`), every
/// client offers the hybrid X25519MLKEM768 group first and still falls back to the
/// classical groups for servers that do not support it.
///
/// Idempotent: does nothing if a provider is already installed.
pub(crate) fn install_default_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[cfg(test)]
mod tests {
    use super::install_default_crypto_provider;
    use iceberg::{Catalog, CatalogBuilder};
    use iceberg_catalog_rest::RestCatalogBuilder;
    use rustls::crypto::{aws_lc_rs, CryptoProvider};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::NamedGroup;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_rustls::LazyConfigAcceptor;

    /// Starts a minimal REST catalog on localhost that speaks TLS 1.3 and supports no key
    /// exchange group other than the hybrid X25519MLKEM768. Returns its port and the key
    /// exchange groups that clients offered, in their order of preference, per connection.
    async fn start_hybrid_only_catalog() -> (u16, Arc<Mutex<Vec<Vec<NamedGroup>>>>) {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()));
        let provider = CryptoProvider {
            kx_groups: vec![aws_lc_rs::kx_group::X25519MLKEM768],
            ..aws_lc_rs::default_provider()
        };
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.cert.der().clone()], key)
            .unwrap();
        let config = Arc::new(config);

        let offered = Arc::new(Mutex::new(vec![]));
        let recorded = Arc::clone(&offered);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                let config = Arc::clone(&config);
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let acceptor =
                        LazyConfigAcceptor::new(rustls::server::Acceptor::default(), tcp);
                    let Ok(start) = acceptor.await else {
                        return;
                    };
                    let groups = start.client_hello().named_groups().unwrap_or_default();
                    recorded.lock().unwrap().push(groups.to_vec());
                    // The handshake fails for clients that cannot do the hybrid key exchange,
                    // and for clients that do not trust the self-signed certificate.
                    let Ok(mut tls) = start.into_stream(config).await else {
                        return;
                    };
                    let mut request = [0u8; 8192];
                    let n = tls.read(&mut request).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&request[..n]);
                    let body = if request.starts_with("GET /v1/config") {
                        r#"{"defaults":{},"overrides":{}}"#
                    } else {
                        r#"{"namespaces":[["pq"]]}"#
                    };
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = tls.write_all(response.as_bytes()).await;
                    let _ = tls.shutdown().await;
                });
            }
        });
        (port, offered)
    }

    /// The REST catalog's own HTTP client offers the hybrid group first. The check is on the
    /// client's hello, because whether the client then trusts the test server's self-signed
    /// certificate depends on the platform's certificate verifier.
    #[tokio::test]
    async fn rest_catalog_client_offers_hybrid_post_quantum_key_exchange_first() {
        install_default_crypto_provider();
        let (port, offered) = start_hybrid_only_catalog().await;

        let props = HashMap::from([("uri".to_string(), format!("https://localhost:{port}"))]);
        let _ = async {
            let catalog = RestCatalogBuilder::default().load("rest", props).await?;
            catalog.list_namespaces(None).await
        }
        .await;

        let offered = offered.lock().unwrap().clone();
        assert!(!offered.is_empty(), "the client did not connect");
        for groups in offered {
            assert_eq!(
                groups.first(),
                Some(&NamedGroup::X25519MLKEM768),
                "groups: {groups:?}"
            );
        }
    }

    #[test]
    fn hybrid_group_is_preferred_and_classical_groups_remain() {
        install_default_crypto_provider();
        let provider = CryptoProvider::get_default().expect("provider is installed");
        let names: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(
            names[0],
            rustls::NamedGroup::X25519MLKEM768,
            "groups: {names:?}"
        );
        // Servers without ML-KEM support must keep working.
        assert!(
            names.contains(&rustls::NamedGroup::X25519),
            "groups: {names:?}"
        );
    }
}
