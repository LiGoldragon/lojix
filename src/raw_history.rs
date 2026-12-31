//! The owner's raw replay budget is independent of the Matrix policy
//! retained in the store for older binaries.

use crate::{Error, Result};
use std::path::PathBuf;

pub(crate) struct RawHistoryRetention {
    pub(crate) configuration_path: Option<PathBuf>,
}

pub(crate) trait RawHistoryPolicy: Sized {
    fn from_environment() -> Result<Self>;
    fn maximum_entries(&self) -> Result<u64>;
}

impl RawHistoryPolicy for RawHistoryRetention {
    fn from_environment() -> Result<Self> {
        let name = include_str!("../data/raw-history-retention-environment").trim_ascii_end();
        let configuration_path = std::env::var_os(name).map(PathBuf::from);
        if configuration_path
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err(Error::StoreMaintenance(format!(
                "{name} must be an absolute path"
            )));
        }
        Ok(Self { configuration_path })
    }

    fn maximum_entries(&self) -> Result<u64> {
        let read;
        let datum = match &self.configuration_path {
            Some(path) => {
                read = std::fs::read_to_string(path)?;
                read.as_str()
            }
            None => include_str!("../data/raw-history-retention"),
        };
        datum
            .trim_ascii()
            .parse::<u64>()
            .ok()
            .filter(|count| *count > 0)
            .ok_or_else(|| {
                Error::StoreMaintenance("raw history retention must be a positive integer".into())
            })
    }
}
