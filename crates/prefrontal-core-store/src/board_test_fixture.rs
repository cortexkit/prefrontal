//! A scratch store location for board tests.

use crate::{dev_descriptor, ScratchDir, StorageDescriptor};

pub(crate) struct Fixture {
    _dir: ScratchDir,
    pub(crate) descriptor: StorageDescriptor,
}

impl Fixture {
    pub(crate) fn fresh() -> Self {
        let dir = ScratchDir::new("board-fixture");
        let descriptor = dev_descriptor("board-fixture", dir.join("store.db").to_string_lossy());
        Self {
            _dir: dir,
            descriptor,
        }
    }
}
