//! Apply the operator's decisions on a new cold copy. The predecessor stays
//! readable by its own writer even if the interpreter is interrupted.
use super::{
    ClassifiesStorageFault as _, EmbeddedFamily, FamilyAddress as _, HorizonArchiveUpgrade,
    InspectingInventory as _, Inventory, PredecessorFamily, RefusesHorizonInspection as _,
    StoredFamily as _, UncarriedArchive, UpgradingEmbeddedHorizon as _,
    predecessor::{self as predecessor_archives, Carrying as _},
};
use crate::{
    Error, LojixNexusConfigurable as _, LojixRecord as _, MatrixDatabase, NexusConfigurationRecord,
    OpeningLojixMatrix as _, Result, TargetTools, TargetToolsRecord,
    ingress::{
        CarriedTargetToolSelection, HorizonInspectionRefusal, InterpretHorizon,
        InterpretationOutcome, RowInterpretation, RowResolution,
    },
    quarantine::UnreadRow,
    runtime_model::DeployJob,
    store_trial::{ColdCopyError, ColdStoreSource, CopyingColdStore as _},
};
use matrix_engine::{EngineRecord as _, RecordKey, StorageKernelError, TableName, TableReference};
use redb::TableDefinition;
use std::{collections::HashMap, fs::File, path::Path};

#[derive(Debug, thiserror::Error)]
pub enum RowDecisionFailure {
    #[error("no unique row awaiting interpretation at {0}")]
    NotPending(String),
    #[error("the original archive does not match {0}")]
    OriginalMismatch(String),
    #[error("the supplied whole-row archive for {0} does not decode")]
    InvalidArchive(String),
    #[error("the interpreted record does not belong at {0}")]
    KeyMismatch(String),
    #[error("the identified writer has no archive reader for {0}")]
    WriterMismatch(String),
    #[error("cannot carry {row}: {detail}")]
    Carry { row: String, detail: String },
    #[error("an active record already occupies {0}")]
    Occupied(String),
}

enum Location {
    Predecessor,
    Retained,
}

struct LocatedRow {
    location: Location,
    row: UncarriedArchive,
}

trait LocatingRows {
    fn by_key(self) -> Result<HashMap<String, LocatedRow>>;
}
impl LocatingRows for Inventory {
    fn by_key(self) -> Result<HashMap<String, LocatedRow>> {
        let mut map = HashMap::new();
        for located in self
            .pending
            .into_iter()
            .map(|row| LocatedRow {
                location: Location::Predecessor,
                row,
            })
            .chain(self.retained.into_iter().map(|row| LocatedRow {
                location: Location::Retained,
                row,
            }))
        {
            let key = located.row.record_key().to_owned_string();
            if map.insert(key.clone(), located).is_some() {
                return Err(RowDecisionFailure::NotPending(key).into());
            }
        }
        Ok(map)
    }
}

enum InterpretedValue {
    Job(Box<DeployJob>),
    Configuration(Box<NexusConfigurationRecord>),
}

trait ResolvingRow {
    fn resolve(
        &self,
        row: &UncarriedArchive,
        predecessor: Option<PredecessorFamily>,
    ) -> Result<InterpretedValue>;
}
impl ResolvingRow for RowInterpretation {
    fn resolve(
        &self,
        row: &UncarriedArchive,
        predecessor: Option<PredecessorFamily>,
    ) -> Result<InterpretedValue> {
        let name = row.record_key().to_owned_string();
        if std::fs::read(&self.original_archive.0)? != row.archive {
            return Err(RowDecisionFailure::OriginalMismatch(name).into());
        }
        let invalid = |_| RowDecisionFailure::InvalidArchive(name.clone());
        let failed = |error: predecessor_archives::CarryFailure| RowDecisionFailure::Carry {
            row: name.clone(),
            detail: error.to_string(),
        };
        let required_family = match self.row_resolution {
            RowResolution::IdentifiedWriter0283 => Some(PredecessorFamily::Transport),
            RowResolution::IdentifiedWriter02620 => Some(PredecessorFamily::Reused),
            RowResolution::Interpreted(_) => None,
        };
        if required_family.is_some() && required_family != predecessor {
            return Err(RowDecisionFailure::WriterMismatch(name).into());
        }
        let value =
            match (&self.embedded_family, &self.row_resolution) {
                (EmbeddedFamily::DeployJob, RowResolution::IdentifiedWriter0283) => {
                    InterpretedValue::Job(Box::new(
                        rkyv::from_bytes::<predecessor_archives::Job0283, rkyv::rancor::Error>(
                            &row.archive,
                        )
                        .map_err(invalid)?
                        .carry()
                        .map_err(failed)?,
                    ))
                }
                (EmbeddedFamily::NexusConfiguration, RowResolution::IdentifiedWriter0283) => {
                    InterpretedValue::Configuration(Box::new(
                        rkyv::from_bytes::<
                            predecessor_archives::Configuration0283,
                            rkyv::rancor::Error,
                        >(&row.archive)
                        .map_err(invalid)?
                        .carry()
                        .map_err(failed)?,
                    ))
                }
                (EmbeddedFamily::DeployJob, RowResolution::IdentifiedWriter02620) => {
                    InterpretedValue::Job(Box::new(
                        rkyv::from_bytes::<predecessor_archives::Job02620, rkyv::rancor::Error>(
                            &row.archive,
                        )
                        .map_err(invalid)?
                        .carry()
                        .map_err(failed)?,
                    ))
                }
                (EmbeddedFamily::NexusConfiguration, RowResolution::IdentifiedWriter02620) => {
                    InterpretedValue::Configuration(Box::new(
                        rkyv::from_bytes::<
                            predecessor_archives::Configuration02620,
                            rkyv::rancor::Error,
                        >(&row.archive)
                        .map_err(invalid)?
                        .carry()
                        .map_err(failed)?,
                    ))
                }
                (EmbeddedFamily::DeployJob, RowResolution::Interpreted(path)) => {
                    InterpretedValue::Job(Box::new(
                        rkyv::from_bytes::<DeployJob, rkyv::rancor::Error>(&std::fs::read(
                            &path.0,
                        )?)
                        .map_err(invalid)?,
                    ))
                }
                (EmbeddedFamily::NexusConfiguration, RowResolution::Interpreted(path)) => {
                    InterpretedValue::Configuration(Box::new(
                        rkyv::from_bytes::<NexusConfigurationRecord, rkyv::rancor::Error>(
                            &std::fs::read(&path.0)?,
                        )
                        .map_err(invalid)?,
                    ))
                }
            };
        let key = match &value {
            InterpretedValue::Job(job) => job.record_key(),
            InterpretedValue::Configuration(configuration) => {
                configuration.state.desired_configuration.validate()?;
                configuration.record_key()
            }
        };
        if key != RecordKey::new(self.stored_key.0.as_str()) {
            return Err(RowDecisionFailure::KeyMismatch(name).into());
        }
        Ok(value)
    }
}

impl From<&CarriedTargetToolSelection> for TargetToolsRecord {
    fn from(selection: &CarriedTargetToolSelection) -> Self {
        Self::from(TargetTools {
            systemd_run_path_option: Some(meta_signal_lojix::SystemdRunPath(
                selection.carry_systemd_run_path.0.clone(),
            )),
            bash_path_option: Some(meta_signal_lojix::BashPath(
                selection.carry_bash_path.0.clone(),
            )),
        })
    }
}

pub(crate) trait ApplyingInterpretation {
    fn apply(&self) -> Result<InterpretationOutcome>;
}

trait ClassifiesCopyOpen {
    fn inspection_refusal(&self) -> Option<HorizonInspectionRefusal>;
}

impl ClassifiesCopyOpen for Error {
    fn inspection_refusal(&self) -> Option<HorizonInspectionRefusal> {
        let Self::StoreStartupCompatibility { source, .. } = self else {
            return None;
        };
        match source.as_ref() {
            matrix_engine::Error::Matrix(StorageKernelError::SchemaVersionMismatch { .. }) => {
                Some(HorizonInspectionRefusal::UnsupportedSchema)
            }
            matrix_engine::Error::Matrix(StorageKernelError::LegacyFileLacksSchema { .. }) => {
                Some(HorizonInspectionRefusal::InvalidStore)
            }
            matrix_engine::Error::Matrix(StorageKernelError::Database(error)) => {
                Some(error.horizon_inspection_refusal())
            }
            _ => None,
        }
    }
}

impl ApplyingInterpretation for InterpretHorizon {
    fn apply(&self) -> Result<InterpretationOutcome> {
        let target = Path::new(&self.destination_path.0);
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut copy = tempfile::NamedTempFile::new_in(parent)?;
        match ColdStoreSource(Path::new(&self.store_path.0)).write_snapshot(copy.as_file_mut()) {
            Ok(()) => {}
            Err(ColdCopyError::Lock(std::fs::TryLockError::WouldBlock)) => {
                return Ok(HorizonInspectionRefusal::WriterHoldingFile.outcome());
            }
            Err(
                ColdCopyError::Io(error) | ColdCopyError::Lock(std::fs::TryLockError::Error(error)),
            ) => {
                return Err(error.into());
            }
        }
        // Inspect through the sole Matrix handle on the private copy. A
        // separate read-only open leaves a shared lock inherited by any child
        // between fork and exec, even after its handle drops in this process.
        let mut database = match MatrixDatabase::open_lojix(copy.path()) {
            Ok(database) => database,
            Err(error) => {
                return match error.inspection_refusal() {
                    Some(refusal) => Ok(refusal.outcome()),
                    None => Err(error),
                };
            }
        };
        if database.sema_conversion().is_some() {
            return Ok(HorizonInspectionRefusal::InvalidStore.outcome());
        }
        let upgrade = HorizonArchiveUpgrade;
        let mut rows = match database
            .storage_reader()
            .read(|tx| Ok(upgrade.inspected_inventory(tx)))
            .map_err(matrix_engine::Error::from)?
        {
            Ok(inventory) => inventory.by_key()?,
            Err(refusal) => return Ok(refusal.outcome()),
        };
        let mut values = Vec::new();
        let mut removals = database.begin_atomic_commit();
        for decision in &self.row_interpretation_vector {
            let family = &decision.embedded_family;
            let key = &decision.stored_key.0;
            let name = format!("{}/{}", family.table(), key);
            let located = rows
                .remove(&name)
                .ok_or_else(|| RowDecisionFailure::NotPending(name.clone()))?;
            let predecessor = match located.location {
                Location::Predecessor => database
                    .storage_reader()
                    .read(|tx| Ok(tx.registration(family.table())))
                    .map_err(matrix_engine::Error::from)??
                    .and_then(|registration| family.predecessor(registration.identity())),
                Location::Retained => None,
            };
            values.push((family, key, decision.resolve(&located.row, predecessor)?));
            let (table, key) = match located.location {
                Location::Predecessor => (family.table(), RecordKey::new(key.as_str())),
                Location::Retained => (UncarriedArchive::TABLE, located.row.record_key()),
            };
            removals =
                removals.retract(TableReference::<UnreadRow>::new(TableName::new(table)), key);
        }
        if removals.operation_count() > 0 {
            database.commit_atomic(removals)?;
        }
        // Until persist_noclobber below no partly interpreted store has the
        // requested destination name. Refusal leaves no destination at all.
        upgrade.upgrade(&mut database)?;
        let table = TargetToolsRecord::register(&mut database, copy.path())?;
        let selection = TargetToolsRecord::from(&self.carried_target_tool_selection);
        let present = database
            .storage_reader()
            .read(|tx| {
                match tx.open_table(TableDefinition::<String, &[u8]>::new(
                    TargetToolsRecord::TABLE,
                )) {
                    Ok(rows) => Ok(rows
                        .get(selection.record_key().to_owned_string())?
                        .is_some()),
                    Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
                    Err(error) => Err(error.into()),
                }
            })
            .map_err(matrix_engine::Error::from)?;
        let mut restored = database.begin_atomic_commit();
        restored = if present {
            restored.mutate(table, selection)
        } else {
            restored.assert(table, selection)
        };
        for (family, key, value) in values {
            let occupied = database
                .storage_reader()
                .read(|tx| {
                    match tx.open_table(TableDefinition::<String, &[u8]>::new(family.table())) {
                        Ok(table) => Ok(table.get(key.clone())?.is_some()),
                        Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
                        Err(error) => Err(error.into()),
                    }
                })
                .map_err(matrix_engine::Error::from)?;
            if occupied {
                return Err(
                    RowDecisionFailure::Occupied(format!("{}/{}", family.table(), key)).into(),
                );
            }
            restored = match value {
                InterpretedValue::Job(row) => {
                    restored.assert(TableReference::new(TableName::new(DeployJob::TABLE)), *row)
                }
                InterpretedValue::Configuration(row) => restored.assert(
                    TableReference::new(TableName::new(NexusConfigurationRecord::TABLE)),
                    *row,
                ),
            };
        }
        database.commit_atomic(restored)?;
        drop(database);
        copy.as_file().sync_all()?;
        copy.persist_noclobber(target)
            .map_err(|e| Error::Io(e.error))?;
        File::open(parent)?.sync_all()?;
        Ok(InterpretationOutcome::NoInterpretationRequired)
    }
}
