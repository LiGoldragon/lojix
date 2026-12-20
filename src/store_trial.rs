//! Exercise the real open path on a private copy, without starting a Nexus.
//! The engine, not the trial, performs any suffix upgrade.
use std::fs::{File, Permissions};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use matrix_engine::LegacyStore;

use crate::{
    ConfigurationSeedAuthority, Error, NexusConfiguration, OpeningConfiguredStore as _, Result,
    Store, StoreOpenInputs,
};

pub(crate) struct ColdStoreSource<'a>(pub(crate) &'a Path);

#[derive(Debug, thiserror::Error)]
pub(crate) enum ColdCopyError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Lock(#[from] std::fs::TryLockError),
}

pub(crate) trait CopyingColdStore {
    fn write_snapshot(&self, target: &mut File) -> std::result::Result<(), ColdCopyError>;
}

impl CopyingColdStore for ColdStoreSource<'_> {
    fn write_snapshot(&self, target: &mut File) -> std::result::Result<(), ColdCopyError> {
        let mut source = File::open(self.0)?;
        source.try_lock_shared()?;
        let copied = std::io::copy(&mut source, target);
        // A child between fork and exec may still hold this open file
        // description. Closing our descriptor alone would not unlock it.
        let released = source.unlock();
        copied?;
        released?;
        Ok(())
    }
}

/// The file to read and the path the actual open will request. Their
/// basenames are preserved inside a fresh scratch directory.
pub(crate) struct StoreTrial {
    pub source: PathBuf,
    pub target: PathBuf,
}

pub(crate) trait TrialOpening: Sized {
    fn for_open(target: &Path) -> Result<Option<Self>>;
    #[cfg(feature = "tools")]
    fn for_cold_source(source: &Path) -> Self;
    fn on_copy<T>(
        &self,
        configuration: NexusConfiguration,
        inputs: StoreOpenInputs<'_>,
        observe: impl FnOnce(&Store) -> Result<T>,
    ) -> Result<T>;
}

impl TrialOpening for StoreTrial {
    fn for_open(target: &Path) -> Result<Option<Self>> {
        let source = if target.try_exists()? {
            target.to_owned()
        } else if let Some(old) = LegacyStore::beside(target)
            && old.path().try_exists()?
        {
            old.path().to_owned()
        } else {
            return Ok(None);
        };
        Ok(Some(Self {
            source,
            target: target.to_owned(),
        }))
    }

    #[cfg(feature = "tools")]
    fn for_cold_source(source: &Path) -> Self {
        // Ask the engine which sibling it would upgrade, rather than teaching
        // the offline operation a second copy of its suffix rules.
        let extension = Path::new(crate::STORE_FILE_NAME)
            .extension()
            .unwrap_or_default();
        let candidate = source.with_extension(extension);
        let target = if LegacyStore::beside(&candidate).is_some_and(|old| old.path() == source) {
            candidate
        } else {
            source.to_owned()
        };
        Self {
            source: source.to_owned(),
            target,
        }
    }

    fn on_copy<T>(
        &self,
        configuration: NexusConfiguration,
        inputs: StoreOpenInputs<'_>,
        observe: impl FnOnce(&Store) -> Result<T>,
    ) -> Result<T> {
        let scratch = tempfile::Builder::new()
            .permissions(Permissions::from_mode(crate::PRIVATE_DIRECTORY_MODE))
            .tempdir()?;
        let name = |path: &Path| {
            path.file_name()
                .map(|name| scratch.path().join(name))
                .ok_or_else(|| {
                    Error::StoreMaintenance(format!(
                        "store path has no filename: {}",
                        path.display()
                    ))
                })
        };
        let mut copy = File::create_new(name(&self.source)?)?;
        ColdStoreSource(&self.source)
            .write_snapshot(&mut copy)
            .map_err(|error| match error {
                ColdCopyError::Lock(error) => Error::StoreMaintenance(format!(
                    "cannot take a cold copy of {}: {error}",
                    self.source.display()
                )),
                ColdCopyError::Io(error) => error.into(),
            })?;
        drop(copy);
        let store = Store::open_prepared(
            name(&self.target)?,
            configuration,
            ConfigurationSeedAuthority::Startup,
            inputs,
        )?;
        observe(&store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DurableStore as _, LojixNexusConfigurable as _};

    #[test]
    fn disposable_database_directory_is_private() {
        let parent = tempfile::tempdir().unwrap();
        let source = parent.path().join(crate::STORE_FILE_NAME);
        drop(Store::open(&source).unwrap());
        StoreTrial::for_open(&source)
            .unwrap()
            .unwrap()
            .on_copy(
                NexusConfiguration::built_in(),
                StoreOpenInputs::default(),
                |store| {
                    let scratch = store.path().parent().unwrap();
                    assert_eq!(scratch.metadata()?.permissions().mode() & 0o077, 0);
                    Ok(())
                },
            )
            .unwrap();
    }
}
