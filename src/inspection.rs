//! Read-only store inspection for operator diagnostics.
//!
//! This module deliberately bypasses `Store::open`: registering tables through
//! `memory-engine` is a write when a catalog entry is missing. The inspector opens
//! redb in read-only mode and decodes known Lojix tables independently, so
//! generation/event-log schema failures can be diagnosed without changing the
//! inspected store.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use datom_codec::{Actualizing, Potential};
use memory_engine::TableRegistration;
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
    ContainerLifecycleRecord, DeployJob, DeployResumeStage, DeploySubmission,
    DeploymentOutboxRecord, DeploymentRecord, DeploymentTerminal, EventLogEntry, GcRoot,
    IdentifierAllocation, LiveGeneration, PendingTransitionIntent, RequestedDeploymentAction,
    StoredTestRun,
};
use crate::{
    Error, InlineDatomArguments as _, LojixRecord, OfflineCommand, Payload as _, Result, ingress,
};

const CATALOG_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("__memory_engine_catalog");
const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("__memory_meta");
const SCHEMA_VERSION_KEY: &str = "schema_version";

pub enum StoreInspectionCommand {
    Store(PathBuf),
    DeployJobKeys(PathBuf),
    DeployJobs(PathBuf),
}

impl OfflineCommand for StoreInspectionCommand {
    type Outcome = StoreInspectionOutcome;

    fn from_arguments(arguments: impl IntoIterator<Item = OsString>) -> Result<Self> {
        let text = (arguments).single_inline_datom()?;
        let request = Potential::<ingress::InspectionRequest>::from(text)
            .actualize(&mut <crate::Ingress as crate::Budgeted>::budget())
            .map_err(|fault| Error::DatomRequestText(format!("{fault:?}")))?;
        match request {
            ingress::InspectionRequest::InspectStore(ingress::InspectStore { string }) => {
                Ok(Self::Store(PathBuf::from(string)))
            }
            ingress::InspectionRequest::InspectDeployJobKeys(ingress::InspectStore { string }) => {
                Ok(Self::DeployJobKeys(PathBuf::from(string)))
            }
            ingress::InspectionRequest::InspectDeployJobs(ingress::InspectStore { string }) => {
                Ok(Self::DeployJobs(PathBuf::from(string)))
            }
        }
    }

    fn run(&self) -> StoreInspectionOutcome {
        match self {
            Self::Store(path) => StoreInspectionOutcome::Store(Box::new(
                StoreInspector { path: path.clone() }.inspect(),
            )),
            Self::DeployJobKeys(path) => {
                StoreInspectionOutcome::DeployJobKeys(path.as_path().inspect_deploy_job_keys())
            }
            Self::DeployJobs(path) => {
                StoreInspectionOutcome::DeployJobs(path.as_path().inspect_deploy_jobs())
            }
        }
    }
}

pub enum StoreInspectionOutcome {
    Store(Box<StoreInspection>),
    DeployJobKeys(DeployJobKeyInspection),
    DeployJobs(DeployJobInspection),
}

impl std::fmt::Display for StoreInspectionOutcome {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(inspection) => std::fmt::Display::fmt(inspection, formatter),
            Self::DeployJobKeys(inspection) => std::fmt::Display::fmt(inspection, formatter),
            Self::DeployJobs(inspection) => std::fmt::Display::fmt(inspection, formatter),
        }
    }
}

pub enum DeployJobKeyInspection {
    Rows(Vec<DeployJobKeyRow>),
    Refused(DeployJobKeyStatus),
}

pub struct DeployJobKeyRow {
    key: Option<u64>,
    status: DeployJobKeyStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployJobKeyStatus {
    Decoded,
    DecodeFailed,
    KeyMismatch,
    InvalidKey,
    InvalidPath,
    OpenFailed,
    SchemaMismatch,
    CatalogUnreadable,
    FamilyUnregistered,
    ReadFailed,
    /// No row of the family is stored under the key.
    Absent,
}

impl std::fmt::Display for DeployJobKeyInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let table = DeployJob::TABLE;
        match self {
            Self::Rows(rows) if rows.is_empty() => writeln!(formatter, "{table} - Empty"),
            Self::Rows(rows) => {
                for row in rows {
                    match row.key {
                        Some(key) => writeln!(formatter, "{table} {key} {:?}", row.status)?,
                        None => writeln!(formatter, "{table} - {:?}", row.status)?,
                    }
                }
                Ok(())
            }
            Self::Refused(status) => writeln!(formatter, "{table} - {status:?}"),
        }
    }
}

trait InspectingDeployJobKeys {
    fn inspect_deploy_job_keys(&self) -> DeployJobKeyInspection;
}

impl InspectingDeployJobKeys for Path {
    fn inspect_deploy_job_keys(&self) -> DeployJobKeyInspection {
        match self
            .open_frozen()
            .and_then(|store| store.family_rows::<DeployJob>())
        {
            Ok(rows) => DeployJobKeyInspection::Rows(
                rows.iter()
                    .map(|row| DeployJobKeyRow {
                        key: row.key,
                        status: row.status(),
                    })
                    .collect(),
            ),
            Err(status) => DeployJobKeyInspection::Refused(status),
        }
    }
}

/// A Field-owned frozen copy opened for reading only. The reader never opens
/// an engine, starts a daemon, or asks redb for a write transaction.
pub struct FrozenStore {
    transaction: redb::ReadTransaction,
    _database: redb::ReadOnlyDatabase,
}

trait FrozenStoreOpening {
    fn open_frozen(&self) -> std::result::Result<FrozenStore, DeployJobKeyStatus>;
}

impl FrozenStoreOpening for Path {
    fn open_frozen(&self) -> std::result::Result<FrozenStore, DeployJobKeyStatus> {
        use DeployJobKeyStatus as Status;

        if !self.is_absolute()
            || !self
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.is_file())
        {
            return Err(Status::InvalidPath);
        }
        let database = redb::ReadOnlyDatabase::open(self).map_err(|_| Status::OpenFailed)?;
        let transaction = database.begin_read().map_err(|_| Status::ReadFailed)?;
        let schema_matches = transaction
            .open_table(META_TABLE)
            .map_err(|_| Status::SchemaMismatch)?
            .get(SCHEMA_VERSION_KEY)
            .map_err(|_| Status::SchemaMismatch)?
            .is_some_and(|value| value.value() == u64::from(crate::LOJIX_SCHEMA_VERSION.value()));
        if !schema_matches {
            return Err(Status::SchemaMismatch);
        }
        Ok(FrozenStore {
            transaction,
            _database: database,
        })
    }
}

/// One stored row of a family in a frozen copy: its canonical numeric key, if
/// it has one, and the record decoded exactly as the store decodes it.
pub struct FrozenRow<Record> {
    key: Option<u64>,
    reading: std::result::Result<Record, FrozenRowFault>,
}

pub struct FrozenRowFault {
    status: DeployJobKeyStatus,
    detail: Option<String>,
}

trait FrozenRowStatus {
    fn status(&self) -> DeployJobKeyStatus;
}

impl<Record> FrozenRowStatus for FrozenRow<Record> {
    fn status(&self) -> DeployJobKeyStatus {
        match &self.reading {
            Ok(_) => DeployJobKeyStatus::Decoded,
            Err(fault) => fault.status,
        }
    }
}

impl std::fmt::Display for FrozenRowFault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.detail {
            Some(detail) => write!(formatter, "{:?} [{detail}]", self.status),
            None => write!(formatter, "{:?}", self.status),
        }
    }
}

trait FrozenFamilyReading {
    fn family_rows<Record: LojixRecord>(
        &self,
    ) -> std::result::Result<Vec<FrozenRow<Record>>, DeployJobKeyStatus>
    where
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >;
}

impl FrozenFamilyReading for FrozenStore {
    fn family_rows<Record: LojixRecord>(
        &self,
    ) -> std::result::Result<Vec<FrozenRow<Record>>, DeployJobKeyStatus>
    where
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >,
    {
        use DeployJobKeyStatus as Status;

        let catalog = self
            .transaction
            .open_table(CATALOG_TABLE)
            .map_err(|_| Status::CatalogUnreadable)?;
        let registration = catalog
            .get(Record::TABLE)
            .map_err(|_| Status::CatalogUnreadable)?
            .ok_or(Status::FamilyUnregistered)?;
        let registration =
            rkyv::from_bytes::<TableRegistration, rancor::Error>(registration.value())
                .map_err(|_| Status::CatalogUnreadable)?;
        if registration.table_name() != Record::TABLE
            || registration.identity().family().as_str() != Record::FAMILY
            || registration.identity().schema_hash()
                != memory_engine::SchemaHash::new(Record::SCHEMA_HASH)
        {
            return Err(Status::FamilyUnregistered);
        }

        let table = match self
            .transaction
            .open_table(TableDefinition::<String, &[u8]>::new(Record::TABLE))
        {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(_) => return Err(Status::ReadFailed),
        };
        let mut rows = Vec::new();
        for row in table.iter().map_err(|_| Status::ReadFailed)? {
            let (stored, bytes) = row.map_err(|_| Status::ReadFailed)?;
            let entry = stored.value();
            let key = entry
                .parse::<u64>()
                .ok()
                .filter(|key| key.to_string() == entry);
            // The same call `memory::Table` makes for every family row it
            // hands the store: the bare rkyv archive, validated and
            // deserialized in place.
            let reading = match key {
                None => Err(FrozenRowFault {
                    status: Status::InvalidKey,
                    detail: None,
                }),
                Some(_) => match rkyv::from_bytes::<Record, rancor::Error>(bytes.value()) {
                    Ok(record) if record.record_key().to_owned_string() == entry => Ok(record),
                    Ok(_) => Err(FrozenRowFault {
                        status: Status::KeyMismatch,
                        detail: None,
                    }),
                    Err(error) => Err(FrozenRowFault {
                        status: Status::DecodeFailed,
                        detail: Some(error.to_string()),
                    }),
                },
            };
            rows.push(FrozenRow { key, reading });
        }
        rows.sort_by_key(|row| row.key);
        Ok(rows)
    }
}

/// Every in-flight deploy job of a frozen copy, decoded with the types and the
/// decode call of the Lojix that wrote it, each joined with the deployment
/// record stored under the same deployment identifier.
pub enum DeployJobInspection {
    Rows {
        jobs: Vec<FrozenRow<DeployJob>>,
        records: std::result::Result<Vec<FrozenRow<DeploymentRecord>>, DeployJobKeyStatus>,
    },
    Refused(DeployJobKeyStatus),
}

trait InspectingDeployJobs {
    fn inspect_deploy_jobs(&self) -> DeployJobInspection;
}

impl InspectingDeployJobs for Path {
    fn inspect_deploy_jobs(&self) -> DeployJobInspection {
        let store = match self.open_frozen() {
            Ok(store) => store,
            Err(status) => return DeployJobInspection::Refused(status),
        };
        match store.family_rows::<DeployJob>() {
            Ok(jobs) => DeployJobInspection::Rows {
                jobs,
                records: store.family_rows::<DeploymentRecord>(),
            },
            Err(status) => DeployJobInspection::Refused(status),
        }
    }
}

impl std::fmt::Display for DeployJobInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let job_table = DeployJob::TABLE;
        let record_table = DeploymentRecord::TABLE;
        let (jobs, records) = match self {
            Self::Refused(status) => return writeln!(formatter, "{job_table} - {status:?}"),
            Self::Rows { jobs, .. } if jobs.is_empty() => {
                return writeln!(formatter, "{job_table} - Empty");
            }
            Self::Rows { jobs, records } => (jobs, records),
        };
        for job in jobs {
            let Some(key) = job.key else {
                writeln!(formatter, "{job_table} - {:?}", job.status())?;
                continue;
            };
            match &job.reading {
                Ok(job) => writeln!(formatter, "{job_table} {key} Decoded {}", job.summary())?,
                Err(fault) => writeln!(formatter, "{job_table} {key} {fault}")?,
            }
            let record = match records {
                Err(status) => {
                    writeln!(formatter, "{record_table} {key} {status:?}")?;
                    continue;
                }
                Ok(records) => records.iter().find(|record| record.key == Some(key)),
            };
            match record.map(|record| &record.reading) {
                None => writeln!(
                    formatter,
                    "{record_table} {key} {:?}",
                    DeployJobKeyStatus::Absent
                )?,
                Some(Ok(record)) => writeln!(
                    formatter,
                    "{record_table} {key} Decoded {}",
                    record.summary()
                )?,
                Some(Err(fault)) => writeln!(formatter, "{record_table} {key} {fault}")?,
            }
        }
        Ok(())
    }
}

/// One line of what an operator needs to dispose of a stored row: never a
/// secret, never an archive body.
trait DispositionSummary {
    fn summary(&self) -> String;
}

impl DispositionSummary for DeployJob {
    fn summary(&self) -> String {
        let (artifact, user, action) = match &self.optional_deploy_submission {
            Some(DeploySubmission::Host(host)) => (
                format!("{:?}", host.host_composition),
                "-".to_string(),
                format!("Host.{:?}", host.host_deploy_action),
            ),
            Some(DeploySubmission::UserEnvironment(environment)) => (
                "UserEnvironment".to_string(),
                environment.user_name.payload().clone(),
                format!("UserEnvironment.{:?}", environment.user_environment_action),
            ),
            None => ("-".to_string(), "-".to_string(), "-".to_string()),
        };
        format!(
            "cluster={} node={} generation={} artifact={artifact} user={user} action={action} input={:?} phase={:?} resume={:?} done=[{}] closure={} slot={} flake={} resolved={} receipt={}",
            self.cluster_name.payload(),
            self.node_name.payload(),
            self.generation_identifier.payload(),
            self.deployment_input_mode,
            self.deploy_job_phase,
            self.deploy_resume_stage,
            self.deploy_resume_stage.done(),
            self.optional_closure_path
                .as_ref()
                .map_or("-", |path| path.payload().as_str()),
            self.optional_generation_slot
                .map_or("-".to_string(), |slot| format!("{slot:?}")),
            self.flake_reference.payload(),
            self.resolved_revision.as_deref().unwrap_or("-"),
            self.optional_phase_receipt
                .as_ref()
                .map_or("-".to_string(), |receipt| format!(
                    "{}@{}",
                    receipt.event_log_position.payload(),
                    receipt.state_marker.commit_sequence.payload()
                )),
        )
    }
}

impl DispositionSummary for DeploymentRecord {
    fn summary(&self) -> String {
        let identity = &self.deployment_request_identity;
        let action = match &identity.requested_deployment_action {
            RequestedDeploymentAction::Host(action) => format!("Host.{action:?}"),
            RequestedDeploymentAction::UserEnvironment(action) => {
                format!("UserEnvironment.{action:?}")
            }
        };
        let terminal = match &self.optional_deployment_terminal {
            None => "None".to_string(),
            Some(DeploymentTerminal::Succeeded) => "Succeeded".to_string(),
            Some(DeploymentTerminal::Rejected(reason)) => format!("Rejected.{reason:?}"),
            Some(DeploymentTerminal::Failed(failure)) => format!(
                "Failed.{:?}.{:?}",
                failure.deployment_failure_stage, failure.deployment_terminal_reason
            ),
        };
        format!(
            "cluster={} node={} generation={} artifact={:?} action={action} lifecycle={:?} terminal={terminal} revision={} admitted={} terminated={}",
            identity.cluster_name.payload(),
            identity.node_name.payload(),
            self.generation_identifier.payload(),
            identity.generation_artifact,
            self.deployment_lifecycle,
            identity
                .optional_immutable_revision
                .as_ref()
                .map_or("-", |revision| revision.payload().as_str()),
            self.optional_admission_marker
                .as_ref()
                .map_or("-".to_string(), |marker| marker
                    .payload()
                    .commit_sequence
                    .payload()
                    .to_string()),
            self.optional_terminal_marker
                .as_ref()
                .map_or("-".to_string(), |marker| marker
                    .payload()
                    .commit_sequence
                    .payload()
                    .to_string()),
        )
    }
}

/// What a deploy job's persisted resume cursor says is already behind it.
/// The cursor names the step a resumed pipeline replays as completed
/// (`DeployDriving::resume_deploy_job`), so each stage implies the work before
/// it: `CopyClosure` is written once the closure is built, `ActivateGeneration`
/// once it is copied, `RecordGenerationActivated` once it is activated.
/// `FinishDeployment` is written when the pipeline has ended, succeeded or
/// failed, with only its terminal delivery left; the phase says which.
trait ResumeProgress {
    fn done(&self) -> &'static str;
}

impl ResumeProgress for DeployResumeStage {
    fn done(&self) -> &'static str {
        match self {
            Self::ResolveFlakeAuth => "",
            Self::MaterializeHorizon | Self::RecordBuilding => "SourceResolved",
            Self::NixEval => "SourceResolved BuildingRecorded",
            Self::NixBuild => "SourceResolved Evaluated",
            Self::CopyClosure => "SourceResolved Evaluated Built",
            Self::ActivateGeneration => "SourceResolved Evaluated Built Copied",
            Self::RecordGenerationActivated => "SourceResolved Evaluated Built Copied Activated",
            Self::FinishDeployment => "PipelineEnded",
        }
    }
}

pub struct StoreInspector {
    pub path: PathBuf,
}

/// Reading a store file without changing it. Registering tables through
/// `memory-engine` is a write when a catalog entry is missing, so the inspector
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
            self.inspect::<crate::NexusConfigurationRecord>(),
            self.inspect::<QuarantinedRow>(),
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
