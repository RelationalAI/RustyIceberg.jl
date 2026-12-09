//! The catalog and storage clients use rustls with aws-lc-rs. With rustls' `prefer-post-quantum`
//! feature (see `Cargo.toml`) they offer the hybrid post-quantum key exchange X25519MLKEM768
//! first, and still offer classical groups for servers without it.

use iceberg::{Catalog, CatalogBuilder};
use iceberg_catalog_rest::RestCatalogBuilder;
use rustls::NamedGroup;
use std::collections::HashMap;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::LazyConfigAcceptor;

#[tokio::test]
async fn rest_catalog_client_offers_hybrid_post_quantum_key_exchange_first() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    // Records the key exchange groups of the first client hello, then hangs up.
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let acceptor = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), tcp);
        let hello = acceptor.await.unwrap();
        hello
            .client_hello()
            .named_groups()
            .unwrap_or_default()
            .to_vec()
    });
    let props = HashMap::from([("uri".to_string(), uri)]);
    let _ = async {
        let catalog = RestCatalogBuilder::default().load("rest", props).await?;
        catalog.list_namespaces(None).await
    }
    .await;
    let groups = tokio::time::timeout(Duration::from_secs(30), server)
        .await
        .expect("the client did not connect")
        .unwrap();
    assert_eq!(
        groups.first(),
        Some(&NamedGroup::X25519MLKEM768),
        "{groups:?}"
    );
    assert!(groups.contains(&NamedGroup::X25519), "{groups:?}");
}
