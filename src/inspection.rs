//! Read-only store inspection for operator diagnostics.
//!
//! This module deliberately bypasses `Store::open`: registering tables through
//! `matrix-engine` is a write when a catalog entry is missing. The inspector opens
//! redb in read-only mode and decodes known Lojix tables independently, so
//! generation/event-log schema failures can be diagnosed without changing the
//! inspected store.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use crate::quarantine::OpenedStore as _;
use crate::store_trial::{StoreTrial, TrialOpening as _};
use crate::{DeploymentLedger as _, LojixNexusConfigurable as _, NexusConfiguration};
use datom_codec::{Actualizing, Datomizable, Potential};
use matrix_engine::TableRegistration;
use protos::{Compactable, Protosizable};
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use rkyv::Deserialize as RkyvDeserialize;
use rkyv::api::high::HighDeserializer;
use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::{self, Strategy};
use rkyv::validation::Validator;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;

use crate::quarantine::QuarantinedRow;
use crate::runtime_model::{
    ContainerLifecycleRecord, DeployJob, DeploymentOutboxRecord, DeploymentRecord, EventLogEntry,
    GcRoot, IdentifierAllocation, LiveGeneration, PendingTransitionIntent, StoredTestRun,
    UserEnvironmentRetirementJob,
};
use crate::{Error, InlineDatomArguments as _, LojixRecord, OfflineCommand, Result, ingress};

use crate::horizon_upgrade::CATALOG as CATALOG_TABLE;
pub(crate) const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("__memory_meta");
pub(crate) const SCHEMA_VERSION_KEY: &str = "schema_version";
/// The two offline observations share the inspector's bounded input and do
/// not contact the daemon. InspectStore keeps its historical display format.
pub type StoreInspectionCommand = ingress::InspectionRequest;

impl OfflineCommand for StoreInspectionCommand {
    type Outcome = Result<String>;

    fn from_arguments(arguments: impl IntoIterator<Item = OsString>) -> Result<Self> {
        let text = arguments.single_inline_datom()?;
        Potential::<Self>::from(text.to_owned())
            .actualize(&mut <crate::Ingress as crate::Budgeted>::budget())
            .map_err(|fault| Error::DatomRequestText(format!("{fault:?}")))
    }

    fn run(&self) -> Self::Outcome {
        match self {
            Self::InspectStore(request) => Ok(StoreInspector {
                path: PathBuf::from(&request.string),
            }
            .inspect()
            .to_string()),
            // These spellings belonged to the .28 0.27→0.28 interpreter.  Keep
            // them in the parser so a stale operator command is understood,
            // but never run that interpreter in .29: use the released .28
            // executable at the old edge first.
            Self::InterpretHorizon(_) | Self::InspectHorizon(_) => Ok(format!(
                "{}\n",
                ingress::HardwareOutcome::Refused(
                    ingress::HardwareRefusal::Requires028Interpreter,
                )
                .datomize(vec![])
                .protosize()
                .compact()
            )),
            Self::InspectHardware(request) => {
                use crate::hardware_upgrade::InspectingHardware as _;
                Ok(format!(
                    "{}\n",
                    request.inspect()?.datomize(vec![]).protosize().compact()
                ))
            }
            Self::InterpretHardware(request) => {
                use crate::hardware_upgrade::InterpretingHardware as _;
                Ok(format!(
                    "{}\n",
                    request.interpret()?.datomize(vec![]).protosize().compact()
                ))
            }
            Self::TrialOpen(request) => {
                let trial = StoreTrial::for_cold_source(Path::new(&request.store_path.0));
                let report = trial.report()?;
                Ok(format!(
                    "{}\n",
                    ingress::TrialOutcome::TrialOpened(report)
                        .datomize(vec![])
                        .protosize()
                        .compact()
                ))
            }
        }
    }
}

/// Record what this particular open did. The original paths in the receipt
/// identify the requested upgrade; the temporary paths never escape.
trait ReportsTrial {
    fn report(&self) -> Result<ingress::TrialReport>;
}

impl ReportsTrial for StoreTrial {
    fn report(&self) -> Result<ingress::TrialReport> {
        self.on_copy(NexusConfiguration::built_in(), |store| {
            let opening = store.opening();
            let store_upgrade_option = opening
                .suffix_upgrade
                .as_ref()
                .map(|upgrade| -> Result<_> {
                    Ok(ingress::StoreUpgrade {
                        source_path: ingress::SourcePath(self.source.display().to_string()),
                        target_path: ingress::TargetPath(self.target.display().to_string()),
                        byte_count: ingress::ByteCount(
                            i64::try_from(upgrade.bytes())
                                .map_err(|error| Error::StoreMaintenance(error.to_string()))?,
                        ),
                    })
                })
                .transpose()?;
            let mut by_table = BTreeMap::new();
            for row in &opening.quarantined_rows {
                *by_table.entry(row.table.clone()).or_insert(0) += 1;
            }
            Ok(ingress::TrialReport {
                store_upgrade_option,
                interpretation_case_vector: opening.interpretation_cases.clone(),
                quarantine_count_vector: by_table
                    .into_iter()
                    .map(|(table_name, row_count)| ingress::QuarantineCount {
                        table_name: ingress::TableName(table_name),
                        row_count: ingress::RowCount(row_count),
                    })
                    .collect(),
                configuration_rebuilt: ingress::ConfigurationRebuilt(opening.configuration_rebuilt),
                deploy_job_count: ingress::DeployJobCount(
                    i64::try_from(store.deploy_jobs()?.len())
                        .map_err(|error| Error::StoreMaintenance(error.to_string()))?,
                ),
            })
        })
    }
}

pub struct StoreInspector {
    pub path: PathBuf,
}

/// Reading a store file without changing it. Registering tables through
/// `matrix-engine` is a write when a catalog entry is missing, so the inspector
/// opens redb read-only and decodes the known families itself.
pub trait StoreInspecting {
    fn inspect(&self) -> StoreInspection;
}

impl StoreInspecting for StoreInspector {
    fn inspect(&self) -> StoreInspection {
        if !self.path.exists() {
            return StoreInspection {
                path: self.path.clone(),
                database: DatabaseInspection::MissingPath,
                schema: SchemaInspection::Unreadable {
                    message: "store path does not exist".to_string(),
                },
                catalog: CatalogInspection::Unreadable {
                    message: "store path does not exist".to_string(),
                },
                tables: Vec::new(),
            };
        }

        let database = match redb::ReadOnlyDatabase::open(&self.path) {
            Ok(database) => database,
            Err(error) => {
                return StoreInspection {
                    path: self.path.clone(),
                    database: DatabaseInspection::OpenFailed {
                        message: error.to_string(),
                    },
                    schema: SchemaInspection::Unreadable {
                        message: "database did not open".to_string(),
                    },
                    catalog: CatalogInspection::Unreadable {
                        message: "database did not open".to_string(),
                    },
                    tables: Vec::new(),
                };
            }
        };

        let catalog = StoreCatalogReader {
            database: &database,
        }
        .read();
        let registered_tables = catalog.registered_tables();
        StoreInspection {
            path: self.path.clone(),
            database: DatabaseInspection::Opened,
            schema: StoreSchemaReader {
                database: &database,
            }
            .read(),
            tables: StoreTableReader {
                database: &database,
                registered_tables,
            }
            .read(),
            catalog,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreInspection {
    pub path: PathBuf,
    pub database: DatabaseInspection,
    pub schema: SchemaInspection,
    pub catalog: CatalogInspection,
    pub tables: Vec<TableInspection>,
}

/// Finding one family's row in a whole-store report.
pub trait InspectedTables {
    fn table_named(&self, name: &str) -> Option<&TableInspection>;

    /// How many rows the Nexus has set aside because they no longer decode.
    /// A store the Nexus has not yet opened under this schema has none.
    fn quarantined_row_count(&self) -> usize;

    /// How many rows would be set aside the next time the Nexus opens the
    /// store: the rows the current schema does not read, across every family.
    fn undecodable_row_count(&self) -> usize;
}

impl InspectedTables for StoreInspection {
    fn table_named(&self, name: &str) -> Option<&TableInspection> {
        self.tables.iter().find(|table| table.name == name)
    }

    fn quarantined_row_count(&self) -> usize {
        match self
            .table_named(QuarantinedRow::TABLE)
            .map(|table| &table.status)
        {
            Some(TableInspectionStatus::Readable { row_count }) => *row_count,
            _ => 0,
        }
    }

    fn undecodable_row_count(&self) -> usize {
        self.tables
            .iter()
            .map(|table| match table.status {
                TableInspectionStatus::DecodeFailed {
                    undecodable_row_count,
                    ..
                } => undecodable_row_count,
                _ => 0,
            })
            .sum()
    }
}

impl std::fmt::Display for StoreInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(formatter, "StoreInspection {}", self.path.display())?;
        writeln!(formatter, "Database {}", self.database)?;
        writeln!(formatter, "Schema {}", self.schema)?;
        writeln!(formatter, "Catalog {}", self.catalog)?;
        for table in &self.tables {
            writeln!(formatter, "Table {table}")?;
        }
        writeln!(
            formatter,
            "Quarantine quarantined_row_count={} undecodable_row_count={}",
            self.quarantined_row_count(),
            self.undecodable_row_count()
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseInspection {
    Opened,
    MissingPath,
    OpenFailed { message: String },
}

impl std::fmt::Display for DatabaseInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Opened => write!(formatter, "opened-read-only"),
            Self::MissingPath => write!(formatter, "missing-path"),
            Self::OpenFailed { message } => write!(formatter, "open-failed [{message}]"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaInspection {
    Matches { version: u32 },
    Mismatched { expected: u32, found: u32 },
    Missing,
    Unreadable { message: String },
}

impl std::fmt::Display for SchemaInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Matches { version } => write!(formatter, "matches version={version}"),
            Self::Mismatched { expected, found } => {
                write!(formatter, "mismatched expected={expected} found={found}")
            }
            Self::Missing => write!(formatter, "missing"),
            Self::Unreadable { message } => write!(formatter, "unreadable [{message}]"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogInspection {
    Readable { registered_tables: BTreeSet<String> },
    Missing,
    Unreadable { message: String },
}

/// What a catalog read says the store has registered, whether or not it could
/// be read at all.
trait RegisteredTables {
    fn registered_tables(&self) -> BTreeSet<String>;
}

impl RegisteredTables for CatalogInspection {
    fn registered_tables(&self) -> BTreeSet<String> {
        match self {
            Self::Readable { registered_tables } => registered_tables.clone(),
            Self::Missing | Self::Unreadable { .. } => BTreeSet::new(),
        }
    }
}

impl std::fmt::Display for CatalogInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Readable { registered_tables } => {
                write!(
                    formatter,
                    "readable registered_tables={}",
                    registered_tables.len()
                )
            }
            Self::Missing => write!(formatter, "missing"),
            Self::Unreadable { message } => write!(formatter, "unreadable [{message}]"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableInspection {
    pub name: &'static str,
    pub role: &'static str,
    pub status: TableInspectionStatus,
}

impl std::fmt::Display for TableInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} role=\"{}\" {}",
            self.name, self.role, self.status
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableInspectionStatus {
    OtherFormat {
        row_count: u64,
    },
    Missing,
    Empty,
    Readable {
        row_count: usize,
    },
    ReadFailed {
        message: String,
    },
    /// Some rows do not decode under the current schema; the Nexus sets
    /// them aside when it next opens the store. `message` is the first
    /// failure's decode error.
    DecodeFailed {
        undecodable_row_count: usize,
        row_count: usize,
        message: String,
    },
}

impl std::fmt::Display for TableInspectionStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OtherFormat { row_count } => {
                write!(formatter, "other-format row_count={row_count}")
            }
            Self::Missing => write!(formatter, "missing"),
            Self::Empty => write!(formatter, "empty row_count=0"),
            Self::Readable { row_count } => write!(formatter, "readable row_count={row_count}"),
            Self::ReadFailed { message } => write!(formatter, "read-failed [{message}]"),
            Self::DecodeFailed {
                undecodable_row_count,
                row_count,
                message,
            } => write!(
                formatter,
                "decode-failed undecodable_row_count={undecodable_row_count} row_count={row_count} [{message}]"
            ),
        }
    }
}

struct StoreSchemaReader<'database> {
    database: &'database redb::ReadOnlyDatabase,
}

/// One part of a store report, read from an already-open read-only database.
trait InspectionReader {
    type Read;

    fn read(&self) -> Self::Read;
}

impl InspectionReader for StoreSchemaReader<'_> {
    type Read = SchemaInspection;

    fn read(&self) -> SchemaInspection {
        let transaction = match self.database.begin_read() {
            Ok(transaction) => transaction,
            Err(error) => {
                return SchemaInspection::Unreadable {
                    message: error.to_string(),
                };
            }
        };
        let table = match transaction.open_table(META_TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return SchemaInspection::Missing,
            Err(error) => {
                return SchemaInspection::Unreadable {
                    message: error.to_string(),
                };
            }
        };
        let found = match table.get(SCHEMA_VERSION_KEY) {
            Ok(Some(value)) => value.value() as u32,
            Ok(None) => return SchemaInspection::Missing,
            Err(error) => {
                return SchemaInspection::Unreadable {
                    message: error.to_string(),
                };
            }
        };
        let expected = crate::LOJIX_SCHEMA_VERSION.value();
        if found == expected {
            SchemaInspection::Matches { version: found }
        } else {
            SchemaInspection::Mismatched { expected, found }
        }
    }
}

struct StoreCatalogReader<'database> {
    database: &'database redb::ReadOnlyDatabase,
}

impl InspectionReader for StoreCatalogReader<'_> {
    type Read = CatalogInspection;

    fn read(&self) -> CatalogInspection {
        let transaction = match self.database.begin_read() {
            Ok(transaction) => transaction,
            Err(error) => {
                return CatalogInspection::Unreadable {
                    message: error.to_string(),
                };
            }
        };
        let table = match transaction.open_table(CATALOG_TABLE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return CatalogInspection::Missing,
            Err(error) => {
                return CatalogInspection::Unreadable {
                    message: error.to_string(),
                };
            }
        };

        let mut registered_tables = BTreeSet::new();
        let rows = match table.iter() {
            Ok(rows) => rows,
            Err(error) => {
                return CatalogInspection::Unreadable {
                    message: error.to_string(),
                };
            }
        };
        for row in rows {
            let (_key, value) = match row {
                Ok(row) => row,
                Err(error) => {
                    return CatalogInspection::Unreadable {
                        message: error.to_string(),
                    };
                }
            };
            let registration =
                match rkyv::from_bytes::<TableRegistration, rancor::Error>(value.value()) {
                    Ok(registration) => registration,
                    Err(error) => {
                        return CatalogInspection::Unreadable {
                            message: error.to_string(),
                        };
                    }
                };
            registered_tables.insert(registration.table_name().to_string());
        }
        CatalogInspection::Readable { registered_tables }
    }
}

struct StoreTableReader<'database> {
    database: &'database redb::ReadOnlyDatabase,
    registered_tables: BTreeSet<String>,
}

impl InspectionReader for StoreTableReader<'_> {
    type Read = Vec<TableInspection>;

    fn read(&self) -> Vec<TableInspection> {
        vec![
            self.inspect::<LiveGeneration>(),
            self.inspect::<GcRoot>(),
            self.inspect::<EventLogEntry>(),
            self.inspect::<ContainerLifecycleRecord>(),
            self.inspect::<DeployJob>(),
            self.inspect::<StoredTestRun>(),
            self.inspect::<DeploymentRecord>(),
            self.inspect::<IdentifierAllocation>(),
            self.inspect::<DeploymentOutboxRecord>(),
            self.inspect::<PendingTransitionIntent>(),
            self.inspect::<UserEnvironmentRetirementJob>(),
            self.inspect::<crate::NexusConfigurationRecord>(),
            self.inspect::<crate::TargetToolsRecord>(),
            self.inspect::<crate::TargetLayoutRecord>(),
            self.inspect::<crate::DeploymentHomesRecord>(),
            self.inspect::<QuarantinedRow>(),
            self.inspect::<crate::horizon_upgrade::UncarriedArchive>(),
            self.inspect::<crate::hardware_upgrade::LibraryReceipt>(),
        ]
    }
}

/// Reading one known family's rows back out of a store, to say whether they are
/// there and whether they still decode.
trait FamilyInspecting {
    fn inspect<Record: LojixRecord>(&self) -> TableInspection
    where
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >;

    fn inspect_rows<Record: LojixRecord>(&self, registered: bool) -> TableInspectionStatus
    where
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >;
}

impl FamilyInspecting for StoreTableReader<'_> {
    fn inspect<Record: LojixRecord>(&self) -> TableInspection
    where
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >,
    {
        let registered = self.registered_tables.contains(Record::TABLE);
        TableInspection {
            name: Record::TABLE,
            role: Record::ROLE,
            status: self.inspect_rows::<Record>(registered),
        }
    }

    fn inspect_rows<Record: LojixRecord>(&self, registered: bool) -> TableInspectionStatus
    where
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >,
    {
        let transaction = match self.database.begin_read() {
            Ok(transaction) => transaction,
            Err(error) => {
                return TableInspectionStatus::ReadFailed {
                    message: error.to_string(),
                };
            }
        };
        let table =
            match transaction.open_table(TableDefinition::<String, &[u8]>::new(Record::TABLE)) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) if registered => {
                    return TableInspectionStatus::Empty;
                }
                Err(redb::TableError::TableDoesNotExist(_)) => {
                    return TableInspectionStatus::Missing;
                }
                Err(error) => {
                    return TableInspectionStatus::ReadFailed {
                        message: error.to_string(),
                    };
                }
            };
        if table.is_empty().unwrap_or(false) {
            return TableInspectionStatus::Empty;
        }
        // A successful byte check is not evidence of a writer. Do not
        // present old archives as valid instances of today's type.
        use crate::horizon_upgrade::StoredFamily as _;
        match transaction.registration(Record::TABLE) {
            Ok(Some(registration))
                if registration.identity() == &Record::descriptor().family_identity() => {}
            Ok(_) => {
                return match table.len() {
                    Ok(row_count) => TableInspectionStatus::OtherFormat { row_count },
                    Err(error) => TableInspectionStatus::ReadFailed {
                        message: error.to_string(),
                    },
                };
            }
            Err(error) => {
                return TableInspectionStatus::ReadFailed {
                    message: error.to_string(),
                };
            }
        }
        let rows = match table.iter() {
            Ok(rows) => rows,
            Err(error) => {
                return TableInspectionStatus::ReadFailed {
                    message: error.to_string(),
                };
            }
        };
        let mut row_count = 0;
        let mut undecodable_row_count = 0;
        let mut first_failure = None;
        for row in rows {
            let (_key, value) = match row {
                Ok(row) => row,
                Err(error) => {
                    return TableInspectionStatus::ReadFailed {
                        message: error.to_string(),
                    };
                }
            };
            row_count += 1;
            if let Err(error) = rkyv::from_bytes::<Record, rancor::Error>(value.value()) {
                undecodable_row_count += 1;
                first_failure.get_or_insert_with(|| error.to_string());
            }
        }
        match first_failure {
            Some(message) => TableInspectionStatus::DecodeFailed {
                undecodable_row_count,
                row_count,
                message,
            },
            None => TableInspectionStatus::Readable { row_count },
        }
    }
}
