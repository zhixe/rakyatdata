//! Read-only integration tests run by the disposable database CI lane.

use std::{path::Path, time::Duration};

use rakyatdata_core::domain::DatasetId;
use rakyatdata_metadata::find_dataset;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn catalogue_read_and_privilege_boundary() {
    // Test connection is restricted to the harness's private Unix socket.
    let socket = std::env::var("RAKYATDATA_TEST_SOCKET").expect("isolated socket required");
    assert!(socket.starts_with("/tmp/rakyatdata-ci."));
    assert!(Path::new(&socket).is_dir());
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("ring provider must be installed before connection");
    let options = PgConnectOptions::new()
        .socket(&socket)
        .username("catalogue_reader")
        .database("rakyatdata_ci")
        .ssl_mode(PgSslMode::Disable);
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options)
        .await
        .unwrap();

    let dataset = find_dataset(&pool, DatasetId::new("synthetic_dataset").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dataset.dataset_id, "synthetic_dataset");
    assert_eq!(dataset.publisher, "Synthetic publisher");
    assert_eq!(dataset.source_url, "https://example.invalid/catalogue");
    assert_eq!(dataset.license.as_deref(), Some("CC-BY-4.0"));
    assert!(!dataset.enabled);
    assert_eq!(dataset.agency_ids, ["a_agency", "z_agency"]);

    let empty = find_dataset(&pool, DatasetId::new("empty_dataset").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(empty.agency_ids.is_empty());
    assert!(empty.license.is_none());
    assert!(
        find_dataset(&pool, DatasetId::new("missing_dataset").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    // Static negative probes; no user-controlled SQL is accepted.
    let error = sqlx::query("SELECT access_url FROM rakyatdata.source")
        .fetch_all(&pool)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
    let error = sqlx::query("UPDATE rakyatdata.dataset SET enabled = false")
        .execute(&pool)
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
    pool.close().await;
}
