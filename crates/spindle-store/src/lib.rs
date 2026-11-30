//! SQLite-backed implementation of `spindle_core::SpindleStore`.

use spindle_core::{SpindleError, SpindleResult};
use std::path::Path;

pub struct SqliteStore {
    _private: (),
}

impl SqliteStore {
    pub fn open(_path: impl AsRef<Path>) -> SpindleResult<Self> {
        Err(SpindleError::Store("SqliteStore not implemented yet".into()))
    }

    pub fn open_in_memory() -> SpindleResult<Self> {
        Err(SpindleError::Store("SqliteStore not implemented yet".into()))
    }
}
