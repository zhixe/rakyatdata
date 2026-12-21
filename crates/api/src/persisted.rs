//! Local Unix profile for published Parquet snapshots.

mod national_records;
#[cfg(feature = "staging")]
pub(super) mod public;
#[cfg(feature = "staging")]
pub(super) mod staging;

use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use arrow_array::{Array, StringArray};
use arrow_schema::DataType;
use axum::{
    Router,
    extract::{
        Path, Query, RawQuery, State,
        rejection::{PathRejection, QueryRejection},
    },
    response::Response,
    routing::get,
};
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, file::reader::ChunkReader};
use rakyatdata_artifacts::{Artifact, LocalArtifactStore, StoreLimits};
use rakyatdata_core::{catalogue::get_dataset, domain::DatasetId};
use rakyatdata_metadata::{PgCatalogueReader, snapshot_reader::PgSnapshotReader};
use serde::{Deserialize, Serialize};
use sqlx::{
    PgPool, Row,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};
use tokio::{net::TcpListener, sync::Semaphore};
use url::Url;

use crate::{
    ApiError, UNKNOWN_FRESHNESS, default_page_limit, health, next_request_id, problem, respond,
    valid_page_query, valid_snapshot_version,
};

const MAX_ARTIFACT_BYTES: u64 = 1024 * 1024;
const SYNTHETIC_DATASET: &str = "verified_storage_dataset";

struct LocalState {
    pool: PgPool,
    store_path: PathBuf,
    blood_donations_source: Arc<national_records::RecordSource>,
    blood_donations_reads: Arc<Semaphore>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedRecordQuery {
    version: Option<String>,
    cursor: Option<String>,
    #[serde(default = "default_page_limit")]
    limit: u16,
}

#[derive(Serialize)]
struct Record {
    id: String,
    title_en: String,
}

#[derive(Serialize)]
struct Provenance {
    dataset_id: String,
    version_id: String,
    source: String,
    publisher: String,
    license: String,
    freshness: crate::Freshness,
}

#[derive(Serialize)]
struct Page {
    data: Vec<Record>,
    next_cursor: Option<String>,
    metadata: Provenance,
}

pub(super) async fn serve(port: u16) -> io::Result<()> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid local database configuration",
        )
    };
    let socket = PathBuf::from(std::env::var_os("RAKYATDATA_DB_SOCKET").ok_or_else(invalid)?);
    let store_path =
        PathBuf::from(std::env::var_os("RAKYATDATA_ARTIFACT_DIR").ok_or_else(invalid)?);
    let user = std::env::var("RAKYATDATA_DB_USER").map_err(|_| invalid())?;
    let database = std::env::var("RAKYATDATA_DB_NAME").map_err(|_| invalid())?;
    if !socket.is_absolute() || !store_path.is_absolute() || user.is_empty() || database.is_empty()
    {
        return Err(invalid());
    }
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    let options = PgConnectOptions::new()
        .socket(socket)
        .username(&user)
        .database(&database)
        .ssl_mode(PgSslMode::Disable);
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options)
        .await
        .map_err(|_| io::Error::other("local database unavailable"))?;
    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).await?;
    println!("Listening on http://{}", listener.local_addr()?);
    let state = Arc::new(LocalState {
        pool,
        blood_donations_source: Arc::new(national_records::RecordSource::PrivateStore(
            store_path.clone(),
        )),
        store_path,
        blood_donations_reads: Arc::new(Semaphore::new(2)),
    });
    let app = Router::new()
        .route("/health", get(health))
        .route("/v1/datasets/{id}/records", get(records))
        .with_state(state);
    axum::serve(listener, app).await
}

async fn records(
    State(state): State<Arc<LocalState>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<PersistedRecordQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let (id, query) = match parse_records(path, raw, query) {
        Ok(parsed) => parsed,
        Err(error) => return problem(error, &request_id),
    };
    let blood_donations = national_records::Dataset::BloodDonations;
    if id == blood_donations.id() {
        return respond(
            national_records::read_page(
                blood_donations,
                Some(&state.pool),
                state.blood_donations_source.clone(),
                &state.blood_donations_reads,
                &query,
            )
            .await,
            &request_id,
        );
    }
    if query.cursor.is_some() {
        return problem(
            ApiError::InvalidRequest("Invalid record query"),
            &request_id,
        );
    }
    let result = read_page(state, &id, query.version.as_deref()).await;
    respond(result, &request_id)
}

fn parse_records(
    path: Result<Path<String>, PathRejection>,
    raw: Option<String>,
    query: Result<Query<PersistedRecordQuery>, QueryRejection>,
) -> Result<(String, PersistedRecordQuery), ApiError> {
    let query = match query {
        Ok(Query(query))
            if valid_page_query(query.limit, raw.as_deref())
                && valid_snapshot_version(query.version.as_deref()) =>
        {
            query
        }
        _ => {
            return Err(ApiError::InvalidRequest("Invalid record query"));
        }
    };
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => {
            return Err(ApiError::InvalidRequest("Invalid dataset identifier"));
        }
    };
    Ok((id, query))
}

async fn read_page(
    state: Arc<LocalState>,
    id: &str,
    version: Option<&str>,
) -> Result<Page, ApiError> {
    let (artifact, metadata) = read_synthetic_receipt(&state.pool, id, version).await?;
    let directory = state.store_path.clone();
    let record = tokio::task::spawn_blocking(move || decode(directory, artifact))
        .await
        .map_err(|_| ApiError::Unavailable)??;
    Ok(Page {
        data: vec![record],
        next_cursor: None,
        metadata,
    })
}

async fn read_synthetic_receipt(
    pool: &PgPool,
    id: &str,
    version: Option<&str>,
) -> Result<(Artifact, Provenance), ApiError> {
    let catalogue = PgCatalogueReader::new(pool.clone());
    let dataset = get_dataset(&catalogue, id).await?;
    if !dataset.enabled {
        return Err(ApiError::DatasetDisabled);
    }
    if id != SYNTHETIC_DATASET {
        return Err(ApiError::Unavailable);
    }
    let dataset_id =
        DatasetId::new(id).map_err(|_| ApiError::InvalidRequest("Invalid dataset identifier"))?;
    let snapshot = PgSnapshotReader::new(pool.clone())
        .current(dataset_id)
        .await
        .map_err(|_| ApiError::Unavailable)?
        .ok_or(ApiError::Unavailable)?;
    if version.is_some_and(|requested| requested != snapshot.version_id) {
        return Err(ApiError::NotFound);
    }
    let metadata = read_provenance(pool, id, snapshot.version_id).await?;
    let url = Url::parse(&metadata.source).map_err(|_| ApiError::Unavailable)?;
    if url.scheme() != "https"
        || url.host_str() != Some("example.invalid")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || metadata.publisher.trim().is_empty()
        || metadata.license.trim().is_empty()
        || snapshot.artifacts.len() != 1
        || snapshot.artifacts[0].row_count != 1
    {
        return Err(ApiError::Unavailable);
    }
    let receipt = &snapshot.artifacts[0];
    if receipt.size_bytes > MAX_ARTIFACT_BYTES {
        return Err(ApiError::Unavailable);
    }
    let artifact = Artifact {
        sha256: receipt.sha256,
        size_bytes: receipt.size_bytes,
    };
    Ok((artifact, metadata))
}

async fn read_provenance(
    pool: &PgPool,
    id: &str,
    version_id: String,
) -> Result<Provenance, ApiError> {
    let row = sqlx::query(
        "SELECT d.source_url, v.source_attribution, v.source_license
         FROM rakyatdata.dataset d JOIN rakyatdata.dataset_version v USING (dataset_id)
         WHERE d.dataset_id=$1 AND d.enabled AND v.version_id=$2",
    )
    .bind(id)
    .bind(&version_id)
    .fetch_optional(pool)
    .await
    .map_err(|_| ApiError::Unavailable)?
    .ok_or(ApiError::Unavailable)?;
    let source: String = row
        .try_get("source_url")
        .map_err(|_| ApiError::Unavailable)?;
    let publisher: String = row
        .try_get("source_attribution")
        .map_err(|_| ApiError::Unavailable)?;
    let license: String = row
        .try_get("source_license")
        .map_err(|_| ApiError::Unavailable)?;
    Ok(Provenance {
        dataset_id: id.to_owned(),
        version_id,
        source,
        publisher,
        license,
        freshness: UNKNOWN_FRESHNESS,
    })
}

fn decode(path: PathBuf, artifact: Artifact) -> Result<Record, ApiError> {
    let limits = StoreLimits {
        max_artifact_bytes: MAX_ARTIFACT_BYTES,
        max_store_bytes: 16 * MAX_ARTIFACT_BYTES,
        max_entries: 1024,
    };
    let store = LocalArtifactStore::new(&path, limits).map_err(|_| ApiError::Unavailable)?;
    let file = store
        .open_verified(artifact)
        .map_err(|_| ApiError::Unavailable)?;
    decode_record(file)
}

fn decode_record(bytes: impl ChunkReader + 'static) -> Result<Record, ApiError> {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|_| ApiError::Unavailable)?;
    let schema = builder.schema();
    let metadata = builder.metadata();
    if metadata.num_row_groups() > 16 {
        return Err(ApiError::Unavailable);
    }
    let mut uncompressed = 0_u64;
    for group in metadata.row_groups() {
        for column in group.columns() {
            let size =
                u64::try_from(column.uncompressed_size()).map_err(|_| ApiError::Unavailable)?;
            uncompressed = uncompressed
                .checked_add(size)
                .ok_or(ApiError::Unavailable)?;
            if uncompressed > MAX_ARTIFACT_BYTES {
                return Err(ApiError::Unavailable);
            }
        }
    }
    if schema.fields().len() != 2
        || schema
            .fields()
            .iter()
            .zip(["id", "title_en"])
            .any(|(field, name)| {
                field.name() != name || field.data_type() != &DataType::Utf8 || field.is_nullable()
            })
        || builder.metadata().file_metadata().num_rows() != 1
    {
        return Err(ApiError::Unavailable);
    }
    let mut batches = builder
        .with_batch_size(1)
        .build()
        .map_err(|_| ApiError::Unavailable)?;
    let batch = batches
        .next()
        .ok_or(ApiError::Unavailable)?
        .map_err(|_| ApiError::Unavailable)?;
    if batch.num_rows() != 1 || batches.next().is_some() {
        return Err(ApiError::Unavailable);
    }
    let column = |index| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .filter(|column| !column.is_null(0))
            .map(|column| column.value(0).to_owned())
            .ok_or(ApiError::Unavailable)
    };
    Ok(Record {
        id: column(0)?,
        title_en: column(1)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch};
    use arrow_schema::{Field, Schema};
    use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
    use std::{
        fs::{self, DirBuilder},
        os::unix::fs::DirBuilderExt,
    };

    #[test]
    fn rejects_compressed_parquet_with_oversized_uncompressed_column() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("title_en", DataType::Utf8, false),
        ]));
        let large = "x".repeat(MAX_ARTIFACT_BYTES as usize + 1);
        let columns = vec![
            Arc::new(StringArray::from(vec!["fixture_a"])) as ArrayRef,
            Arc::new(StringArray::from(vec![large.as_str()])) as ArrayRef,
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let mut bytes = Vec::new();
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        assert!(bytes.len() < MAX_ARTIFACT_BYTES as usize);

        let root =
            std::env::temp_dir().join(format!("rakyatdata-oversized-{}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&root).unwrap();
        let limits = StoreLimits {
            max_artifact_bytes: MAX_ARTIFACT_BYTES,
            max_store_bytes: 16 * MAX_ARTIFACT_BYTES,
            max_entries: 1024,
        };
        let store = LocalArtifactStore::new(&root, limits).unwrap();
        let artifact = store.put(bytes.as_slice()).unwrap();
        assert!(matches!(
            decode(root.clone(), artifact),
            Err(ApiError::Unavailable)
        ));
        fs::remove_dir_all(root).unwrap();
    }
}
