use std::{
    future::Future,
    io::ErrorKind,
    path::{Path, PathBuf},
    pin::Pin,
};

use fusiform_protocol::CatalogTrustState;

use super::{CatalogTrust, CatalogTrustReader};

/// The trust file the Model Catalog writes in CortexKit's data directory. It
/// replaces the file in one step, so a missing file never means "for a moment".
pub struct CatalogTrustFile(PathBuf);

impl CatalogTrustFile {
    pub fn in_data_dir(data_dir: &Path) -> Self {
        Self(fusiform_protocol::catalog_trust_path(data_dir))
    }
}

impl CatalogTrustReader for CatalogTrustFile {
    fn read(&self) -> Pin<Box<dyn Future<Output = CatalogTrust> + Send + '_>> {
        let path = self.0.clone();
        Box::pin(async move {
            // The library reads from disk and, on Windows, sleeps between retries.
            let read =
                tokio::task::spawn_blocking(move || fusiform_protocol::read_catalog_trust(&path));
            match read.await {
                Ok(Ok(trust)) => match trust.state {
                    CatalogTrustState::Verified => CatalogTrust::Verified { id: trust.id },
                    CatalogTrustState::Withdrawn => CatalogTrust::Withdrawn { id: trust.id },
                    CatalogTrustState::FirstReleasePending => CatalogTrust::FirstReleasePending,
                },
                Ok(Err(error)) if error.kind() == ErrorKind::NotFound => CatalogTrust::Absent,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "the model catalog's trust file can't be read; held work keeps waiting");
                    CatalogTrust::Unavailable
                }
                Err(error) => {
                    tracing::warn!(%error, "the model catalog's trust file was not read");
                    CatalogTrust::Unavailable
                }
            }
        })
    }

    fn is_missing(&self) -> bool {
        std::fs::metadata(&self.0).is_err_and(|error| error.kind() == ErrorKind::NotFound)
    }
}
