//! Application tests with a deterministic in-memory read-port test double.

use std::{
    future::Future,
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

use rakyatdata_core::{
    catalogue::{
        CatalogueDataset, CatalogueError, CatalogueReader, CatalogueUnavailable, get_dataset,
    },
    domain::DatasetId,
};

struct TestReader {
    calls: AtomicUsize,
    result: Result<Option<CatalogueDataset>, CatalogueUnavailable>,
}

impl TestReader {
    fn new(result: Result<Option<CatalogueDataset>, CatalogueUnavailable>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            result,
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

impl CatalogueReader for TestReader {
    async fn find_dataset(
        &self,
        _id: DatasetId<'_>,
    ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.result.clone()
    }
}

// These unit-test futures perform no I/O and must complete on their first
// poll. Do not use this helper to execute a real asynchronous adapter.
fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("test double must complete immediately"),
    }
}

fn dataset(id: &str) -> CatalogueDataset {
    CatalogueDataset {
        dataset_id: id.to_owned(),
        publisher: "Synthetic publisher".to_owned(),
        source_url: "https://example.invalid/catalogue".to_owned(),
        license: None,
        enabled: false,
        agency_ids: Vec::new(),
    }
}

#[test]
fn invalid_identifier_never_calls_storage() {
    let reader = TestReader::new(Err(CatalogueUnavailable));
    for value in ["", "INVALID", "a/b", "a b"] {
        assert_eq!(
            ready(get_dataset(&reader, value)),
            Err(CatalogueError::InvalidIdentifier)
        );
    }
    let oversized = "a".repeat(129);
    assert_eq!(
        ready(get_dataset(&reader, &oversized)),
        Err(CatalogueError::InvalidIdentifier)
    );
    assert_eq!(reader.calls(), 0);
}

#[test]
fn disabled_dataset_is_discoverable_without_fabricating_metadata() {
    let expected = dataset("synthetic_dataset");
    let reader = TestReader::new(Ok(Some(expected.clone())));
    assert_eq!(
        ready(get_dataset(&reader, "synthetic_dataset")),
        Ok(expected)
    );
    assert_eq!(reader.calls(), 1);
}

#[test]
fn missing_dataset_is_distinct_from_storage_failure() {
    let missing = TestReader::new(Ok(None));
    let failed = TestReader::new(Err(CatalogueUnavailable));
    assert_eq!(
        ready(get_dataset(&missing, "synthetic_dataset")),
        Err(CatalogueError::NotFound)
    );
    assert_eq!(
        ready(get_dataset(&failed, "synthetic_dataset")),
        Err(CatalogueError::Unavailable)
    );
    assert_eq!(missing.calls(), 1);
    assert_eq!(failed.calls(), 1);
}

#[test]
fn unexpected_storage_identity_fails_closed() {
    let reader = TestReader::new(Ok(Some(dataset("different_dataset"))));
    assert_eq!(
        ready(get_dataset(&reader, "synthetic_dataset")),
        Err(CatalogueError::Unavailable)
    );
    assert_eq!(reader.calls(), 1);
}

#[test]
fn service_errors_do_not_include_untrusted_values_or_backend_details() {
    assert_eq!(
        CatalogueError::InvalidIdentifier.to_string(),
        "invalid dataset identifier"
    );
    assert_eq!(CatalogueError::NotFound.to_string(), "dataset not found");
    assert_eq!(
        CatalogueError::Unavailable.to_string(),
        "catalogue unavailable"
    );
    assert_eq!(CatalogueUnavailable.to_string(), "catalogue unavailable");
}
