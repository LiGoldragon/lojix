//! Exercise the real open path on a private copy, without starting a Nexus.
//! The engine, not the trial, performs any suffix upgrade.
use std::fs::{File, Permissions};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use matrix_engine::LegacyStore;

use crate::{
    ConfigurationSeedAuthority, Error, NexusConfiguration, OpeningConfiguredStore as _, Result,
    Store, ingress::StoreStartup,
};

pub(crate) struct ColdStoreSource<'a>(pub(crate) &'a Path);

#[derive(Debug, thiserror::Error)]
pub(crate) enum ColdCopyError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Lock(#[from] std::fs::TryLockError),
}

pub(crate) struct ColdStoreSnapshot {
    _directory: tempfile::TempDir,
    pub(crate) path: PathBuf,
}

pub(crate) trait SnapshottingColdStore {
    fn snapshot(&self) -> std::result::Result<ColdStoreSnapshot, ColdCopyError>;
}

impl SnapshottingColdStore for ColdStoreSource<'_> {
    fn snapshot(&self) -> std::result::Result<ColdStoreSnapshot, ColdCopyError> {
        let directory = tempfile::Builder::new()
            .permissions(Permissions::from_mode(crate::PRIVATE_DIRECTORY_MODE))
            .tempdir()?;
        let name = self.0.file_name().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "store path has no filename",
            )
        })?;
        let path = directory.path().join(name);
        self.write_snapshot(&mut File::create_new(&path)?)?;
        Ok(ColdStoreSnapshot {
            _directory: directory,
            path,
        })
    }
}

trait CopyingColdStore {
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

/// redb 4.1's read-only handle has no explicit unlock. Give that handle a
/// private inode, not the original that a subsequent Matrix open will need.
#[cfg(feature = "tools")]
pub(crate) struct ColdStoreInspection {
    database: redb::ReadOnlyDatabase,
    _snapshot: ColdStoreSnapshot,
}

#[cfg(feature = "tools")]
impl From<ColdCopyError> for redb::DatabaseError {
    fn from(error: ColdCopyError) -> Self {
        use redb::DatabaseError;
        match error {
            ColdCopyError::Io(error) | ColdCopyError::Lock(std::fs::TryLockError::Error(error)) => {
                DatabaseError::from(error)
            }
            ColdCopyError::Lock(std::fs::TryLockError::WouldBlock) => {
                DatabaseError::DatabaseAlreadyOpen
            }
        }
    }
}

#[cfg(feature = "tools")]
pub(crate) trait OpeningColdInspection: Sized {
    fn open(path: &Path) -> std::result::Result<Self, redb::DatabaseError>;
}

#[cfg(feature = "tools")]
impl OpeningColdInspection for ColdStoreInspection {
    fn open(path: &Path) -> std::result::Result<Self, redb::DatabaseError> {
        let snapshot = ColdStoreSource(path).snapshot()?;
        Ok(Self {
            database: redb::ReadOnlyDatabase::open(&snapshot.path)?,
            _snapshot: snapshot,
        })
    }
}

#[cfg(feature = "tools")]
impl std::ops::Deref for ColdStoreInspection {
    type Target = redb::ReadOnlyDatabase;

    fn deref(&self) -> &Self::Target {
        &self.database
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
        startup: Option<&StoreStartup>,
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
        startup: Option<&StoreStartup>,
        observe: impl FnOnce(&Store) -> Result<T>,
    ) -> Result<T> {
        let snapshot = ColdStoreSource(&self.source)
            .snapshot()
            .map_err(|error| match error {
                ColdCopyError::Lock(error) => Error::StoreMaintenance(format!(
                    "cannot take a cold copy of {}: {error}",
                    self.source.display()
                )),
                ColdCopyError::Io(error) => error.into(),
            })?;
        let target_name = self.target.file_name().ok_or_else(|| {
            Error::StoreMaintenance(format!(
                "store path has no filename: {}",
                self.target.display()
            ))
        })?;
        let store = Store::open_prepared(
            snapshot.path.with_file_name(target_name),
            configuration,
            ConfigurationSeedAuthority::Startup,
            startup,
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
            .on_copy(NexusConfiguration::built_in(), None, |store| {
                let scratch = store.path().parent().unwrap();
                assert_eq!(scratch.metadata()?.permissions().mode() & 0o077, 0);
                Ok(())
            })
            .unwrap();
    }
}
