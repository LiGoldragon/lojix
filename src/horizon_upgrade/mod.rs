//! Carry embedded Horizon records on open, before a current reader or seeder.
//! A family identity narrows the layout; only startup names the actual writer.
mod predecessor;

#[cfg(feature = "tools")]
use crate::store_trial::{ColdStoreSource, SnapshottingColdStore as _};
use std::{fmt, path::Path};

use matrix_engine::{
    Decision, EngineRecord, FamilyIdentity, MatrixDefinition, MatrixUpgrades as _, MatrixVersion,
    RecordKey, SchemaHash, TableReference, UpgradeFrom, UpgradeOutcome,
};
use redb::ReadableTable as _;
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    Error, LojixDirectory, LojixRecord, MatrixDatabase, NexusConfigurationRecord, Result,
    ingress::{PredecessorWriter, RetainedJobSource},
    runtime_model::DeployJob,
};

pub use crate::ingress::{EmbeddedFamily, InterpretationCase, InterpretationReason, StoredKey};
#[cfg(feature = "tools")]
use crate::ingress::{HorizonInspectionRefusal, InterpretationOutcome, InterpretationReport};
use predecessor::{
    CarryFailure, Carrying as _, Configuration026, Configuration0283, Configuration0301,
    Configuration02912, Job026, Job0283, Job0301, Job02912,
};
use redb::{ReadTransaction, TableDefinition};

pub(crate) trait FamilyAddress {
    fn current_identity(&self) -> FamilyIdentity;
    fn table(&self) -> &'static str;
    fn predecessor(&self, identity: &FamilyIdentity) -> Option<PredecessorFamily>;
    fn offline_family(&self, identity: &FamilyIdentity) -> bool;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PredecessorFamily {
    Reused,
    Transport,
    Main29,
    Main30,
}

impl FamilyAddress for EmbeddedFamily {
    fn current_identity(&self) -> FamilyIdentity {
        match self {
            Self::DeployJob => DeployJob::descriptor().family_identity(),
            Self::NexusConfiguration => NexusConfigurationRecord::descriptor().family_identity(),
        }
    }
    fn table(&self) -> &'static str {
        match self {
            Self::DeployJob => DeployJob::TABLE,
            Self::NexusConfiguration => NexusConfigurationRecord::TABLE,
        }
    }
    fn predecessor(&self, identity: &FamilyIdentity) -> Option<PredecessorFamily> {
        let current = self.current_identity();
        let (reused, transport, main29, main30) = match self {
            Self::DeployJob => (
                Job026::schema_hash(),
                Job0283::schema_hash(),
                Job02912::schema_hash(),
                Job0301::schema_hash(),
            ),
            Self::NexusConfiguration => (
                Configuration026::schema_hash(),
                Configuration0283::schema_hash(),
                Configuration02912::schema_hash(),
                Configuration0301::schema_hash(),
            ),
        };
        if identity.family() != current.family() || identity.table_name() != current.table_name() {
            return None;
        }
        match identity.schema_hash() {
            hash if hash == reused => Some(PredecessorFamily::Reused),
            hash if hash == transport => Some(PredecessorFamily::Transport),
            hash if hash == main29 => Some(PredecessorFamily::Main29),
            hash if hash == main30 => Some(PredecessorFamily::Main30),
            _ => None,
        }
    }
    fn offline_family(&self, identity: &FamilyIdentity) -> bool {
        identity == &self.current_identity() || self.predecessor(identity).is_some()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InterpretationRequired(pub Vec<InterpretationCase>);

impl fmt::Display for InterpretationRequired {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(feature = "datom")]
        {
            use crate::ingress::{InterpretationOutcome, InterpretationReport};
            use datom_codec::Datomizable as _;
            use protos::{Compactable as _, Protosizable as _};
            let outcome = InterpretationOutcome::InterpretationRequired(InterpretationReport {
                interpretation_case_vector: self.0.clone(),
            });
            f.write_str(&outcome.datomize(vec![]).protosize().compact())
        }
        #[cfg(not(feature = "datom"))]
        {
            write!(f, "InterpretationRequired {:?}", self.0)
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, Eq, PartialEq)]
pub(crate) struct UncarriedArchive {
    pub(crate) case: InterpretationCase,
    pub(crate) archive: Vec<u8>,
}
impl EngineRecord for UncarriedArchive {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(format!(
            "{}/{}",
            self.case.embedded_family.table(),
            self.case.stored_key.0
        ))
    }
}
impl LojixRecord for UncarriedArchive {
    const TABLE: &'static str = "horizon-interpretation";
    const FAMILY: &'static str = "HorizonInterpretationFamily";
    const SCHEMA_HASH: [u8; 32] = [18; 32];
    const ROLE: &'static str = "whole predecessor archives awaiting interpretation";
    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.uncarried_archives
    }
}

// Matrix commits each active family and its catalogue marker together.
// The same checked reader is used for a retained job of the same writer.
macro_rules! predecessor_edge {
    ($old:ty, $new:ty, $old_hash:expr, $version:expr) => {
        impl MatrixDefinition for $old {
            fn matrix_version() -> MatrixVersion {
                MatrixVersion::new($version)
            }
            fn schema_hash() -> SchemaHash {
                SchemaHash::new([$old_hash; 32])
            }
        }
        impl UpgradeFrom<$old> for $new {
            type Refusal = CarryFailure;
            fn upgrade_from(old: $old) -> Decision<Self, Self::Refusal> {
                match old.carry() {
                    Ok(current) => Decision::Ready(current),
                    Err(error) => Decision::Refused(error),
                }
            }
        }
        impl ReadingPredecessor for $old {
            fn read(row: &UncarriedArchive) -> Result<$new> {
                let result = rkyv::from_bytes::<Self, rkyv::rancor::Error>(&row.archive)
                    .map_err(CarryFailure::from)
                    .and_then(|old| old.carry());
                let current = result.map_err(|error| {
                    Error::StoreMaintenance(format!(
                        "cannot carry {}: {error}",
                        row.record_key().to_owned_string()
                    ))
                })?;
                if current.record_key().to_owned_string() != row.case.stored_key.0 {
                    return Err(Error::StoreMaintenance(format!(
                        "carried record does not match its stored key: {}",
                        row.record_key().to_owned_string(),
                    )));
                }
                Ok(current)
            }
        }
    };
}

trait ReadingPredecessor: predecessor::Carrying {
    fn read(row: &UncarriedArchive) -> Result<Self::Current>;
}

predecessor_edge!(Job026, DeployJob, 5, 27);
predecessor_edge!(Configuration026, NexusConfigurationRecord, 12, 27);
predecessor_edge!(Job0283, DeployJob, 16, 28);
predecessor_edge!(Configuration0283, NexusConfigurationRecord, 17, 28);
predecessor_edge!(Job02912, DeployJob, 27, 29);
predecessor_edge!(Configuration02912, NexusConfigurationRecord, 28, 29);
predecessor_edge!(Job0301, DeployJob, 30, 30);
predecessor_edge!(Configuration0301, NexusConfigurationRecord, 31, 30);

macro_rules! current_definition {
    ($($record:ty),+ $(,)?) => {$(
        impl MatrixDefinition for $record {
            fn matrix_version() -> MatrixVersion {
                MatrixVersion::new(31)
            }
            fn schema_hash() -> SchemaHash {
                SchemaHash::new(<Self as LojixRecord>::SCHEMA_HASH)
            }
        }
    )+};
}
current_definition!(DeployJob, NexusConfigurationRecord);

trait FamilyOutcome {
    fn finish(self) -> Result<()>;
}
impl<T> FamilyOutcome for UpgradeOutcome<T, CarryFailure> {
    fn finish(self) -> Result<()> {
        match self {
            Self::AlreadyCurrent(_) | Self::Upgraded(_) => Ok(()),
            Self::Refused(refusal) => Err(Error::StoreMaintenance(format!(
                "cannot upgrade predecessor record {:?}: {}",
                refusal.key(),
                refusal.reason(),
            ))),
            Self::Failed(failure) => Err(Error::HorizonFamilyUpgrade(failure)),
        }
    }
}

/// The retained rows and the predecessor rows that still need a decision.
struct Inventory {
    retained: Vec<UncarriedArchive>,
    pending: Vec<PendingArchive>,
}

struct PendingArchive {
    row: UncarriedArchive,
    predecessor: Option<PredecessorFamily>,
}

trait InventoryCases {
    fn cases(&self) -> Vec<InterpretationCase>;
}
impl InventoryCases for Inventory {
    fn cases(&self) -> Vec<InterpretationCase> {
        self.retained
            .iter()
            .map(|row| row.case.clone())
            .chain(self.pending.iter().map(|pending| pending.row.case.clone()))
            .collect()
    }
}

#[cfg(feature = "tools")]
pub(crate) trait ReportsInterpretation {
    fn outcome(self) -> InterpretationOutcome;
}
#[cfg(feature = "tools")]
impl ReportsInterpretation for Vec<InterpretationCase> {
    fn outcome(self) -> InterpretationOutcome {
        if self.is_empty() {
            InterpretationOutcome::NoInterpretationRequired
        } else {
            InterpretationOutcome::InterpretationRequired(InterpretationReport {
                interpretation_case_vector: self,
            })
        }
    }
}

pub(crate) trait StoredFamily {
    fn registration(&self, name: &str) -> Result<Option<matrix_engine::TableRegistration>>;
}
impl StoredFamily for ReadTransaction {
    fn registration(&self, name: &str) -> Result<Option<matrix_engine::TableRegistration>> {
        let catalog = match self.open_table(CATALOG) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(error) => return Err(Error::StoreMaintenance(error.to_string())),
        };
        catalog
            .get(name)
            .map_err(|e| Error::StoreMaintenance(e.to_string()))?
            .map(|entry| {
                rkyv::from_bytes::<matrix_engine::TableRegistration, rkyv::rancor::Error>(
                    entry.value(),
                )
                .map_err(|e| Error::StoreMaintenance(e.to_string()))
            })
            .transpose()
    }
}

trait EmbeddedInventory {
    fn inventory(&self, transaction: &ReadTransaction) -> Result<Inventory>;
}
impl EmbeddedInventory for HorizonArchiveUpgrade {
    fn inventory(&self, transaction: &ReadTransaction) -> Result<Inventory> {
        let fault = |error: String| Error::StoreMaintenance(error);
        let mut retained = Vec::new();
        match transaction.open_table(TableDefinition::<String, &[u8]>::new(
            UncarriedArchive::TABLE,
        )) {
            Ok(table) => {
                for entry in table.iter().map_err(|e| fault(e.to_string()))? {
                    let (key, archive) = entry.map_err(|e| fault(e.to_string()))?;
                    let row =
                        rkyv::from_bytes::<UncarriedArchive, rkyv::rancor::Error>(archive.value())
                            .map_err(|e| fault(e.to_string()))?;
                    if row.record_key().to_owned_string() != key.value() {
                        return Err(fault(format!(
                            "retained archive does not match its stored key: {}",
                            key.value()
                        )));
                    }
                    retained.push(row);
                }
            }
            Err(redb::TableError::TableDoesNotExist(_)) => {}
            Err(error) => return Err(fault(error.to_string())),
        }
        let mut pending = Vec::new();
        for family in [
            EmbeddedFamily::DeployJob,
            EmbeddedFamily::NexusConfiguration,
        ] {
            let identity = transaction.registration(family.table())?;
            let current = family.current_identity();
            if identity
                .as_ref()
                .is_some_and(|value| value.identity() == &current)
            {
                continue;
            }
            if let Some(value) = &identity
                && !family.offline_family(value.identity())
            {
                return Err(matrix_engine::Error::FamilyIdentityMismatch {
                    table: family.table().into(),
                    stored: value.identity().to_string(),
                    declared: current.to_string(),
                }
                .into());
            }
            let predecessor = identity
                .as_ref()
                .and_then(|value| family.predecessor(value.identity()));
            let table = match transaction
                .open_table(TableDefinition::<String, &[u8]>::new(family.table()))
            {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => continue,
                Err(error) => return Err(fault(error.to_string())),
            };
            for entry in table.iter().map_err(|e| fault(e.to_string()))? {
                let (key, archive) = entry.map_err(|e| fault(e.to_string()))?;
                let stored_key = key.value();
                let bytes = archive.value();
                pending.push(PendingArchive {
                    predecessor,
                    row: UncarriedArchive {
                        case: InterpretationCase {
                            embedded_family: family.clone(),
                            stored_key: StoredKey(stored_key),
                            interpretation_reason: InterpretationReason::UnidentifiedWriter,
                        },
                        archive: bytes.to_vec(),
                    },
                });
            }
        }
        Ok(Inventory { retained, pending })
    }
}

/// Matrix's catalog is read, never registered, by the offline enumerator.
pub(crate) const CATALOG: TableDefinition<&str, &[u8]> =
    TableDefinition::new("__memory_engine_catalog");

#[cfg(feature = "tools")]
pub(crate) trait InspectionCases {
    fn inspect_cases(&self, path: &Path) -> Result<InterpretationOutcome>;
}

#[cfg(feature = "tools")]
trait RefusesHorizonInspection {
    fn outcome(self) -> InterpretationOutcome;
}

#[cfg(feature = "tools")]
impl RefusesHorizonInspection for HorizonInspectionRefusal {
    fn outcome(self) -> InterpretationOutcome {
        InterpretationOutcome::InspectionRefused(self)
    }
}

#[cfg(feature = "tools")]
trait ClassifiesStorageFault {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal;
}

#[cfg(feature = "tools")]
impl ClassifiesStorageFault for &redb::StorageError {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            redb::StorageError::Corrupted(_) => HorizonInspectionRefusal::InvalidStore,
            _ => HorizonInspectionRefusal::UnreadableStore,
        }
    }
}

#[cfg(feature = "tools")]
impl ClassifiesStorageFault for &redb::DatabaseError {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            redb::DatabaseError::DatabaseAlreadyOpen => HorizonInspectionRefusal::WriterHoldingFile,
            redb::DatabaseError::UpgradeRequired(_) => HorizonInspectionRefusal::UnsupportedSchema,
            redb::DatabaseError::Storage(error) => error.horizon_inspection_refusal(),
            redb::DatabaseError::RepairAborted | redb::DatabaseError::TransactionInProgress => {
                HorizonInspectionRefusal::UnreadableStore
            }
            _ => HorizonInspectionRefusal::UnreadableStore,
        }
    }
}

#[cfg(feature = "tools")]
impl ClassifiesStorageFault for redb::TransactionError {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            Self::Storage(error) => error.horizon_inspection_refusal(),
            Self::ReadTransactionStillInUse(_) => HorizonInspectionRefusal::UnreadableStore,
            _ => HorizonInspectionRefusal::UnreadableStore,
        }
    }
}

#[cfg(feature = "tools")]
impl ClassifiesStorageFault for redb::TableError {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            Self::TableDoesNotExist(_) => HorizonInspectionRefusal::InvalidStore,
            Self::Storage(error) => error.horizon_inspection_refusal(),
            _ => HorizonInspectionRefusal::InvalidStore,
        }
    }
}

#[cfg(feature = "tools")]
trait ClassifiesInventoryFault {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal;
}

#[cfg(feature = "tools")]
impl ClassifiesInventoryFault for Error {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            Self::Database(matrix_engine::Error::FamilyIdentityMismatch { .. }) => {
                HorizonInspectionRefusal::UnsupportedFamily
            }
            _ => HorizonInspectionRefusal::UnreadableStore,
        }
    }
}

#[cfg(feature = "tools")]
impl InspectionCases for HorizonArchiveUpgrade {
    fn inspect_cases(&self, path: &Path) -> Result<InterpretationOutcome> {
        use redb::ReadableDatabase as _;
        let snapshot = match ColdStoreSource(path).snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Ok(redb::DatabaseError::from(error)
                    .horizon_inspection_refusal()
                    .outcome());
            }
        };
        // Repair only the private inode. The same open handle reads the
        // original families without registering or upgrading them.
        let db = match redb::Database::open(&snapshot.path) {
            Ok(database) => database,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        let tx = match db.begin_read() {
            Ok(transaction) => transaction,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        Ok(match self.inspected_inventory(&tx) {
            Ok(inventory) => inventory.cases().outcome(),
            Err(refusal) => refusal.outcome(),
        })
    }
}

#[cfg(feature = "tools")]
trait InspectingInventory {
    fn inspected_inventory(
        &self,
        tx: &ReadTransaction,
    ) -> std::result::Result<Inventory, HorizonInspectionRefusal>;
}

#[cfg(feature = "tools")]
impl InspectingInventory for HorizonArchiveUpgrade {
    fn inspected_inventory(
        &self,
        tx: &ReadTransaction,
    ) -> std::result::Result<Inventory, HorizonInspectionRefusal> {
        // Do not report a zero count for an unrelated redb file or an
        // unrecognised storage layout.
        use crate::inspection::{META_TABLE, SCHEMA_VERSION_KEY};
        let meta = tx
            .open_table(META_TABLE)
            .map_err(ClassifiesStorageFault::horizon_inspection_refusal)?;
        let schema = meta
            .get(SCHEMA_VERSION_KEY)
            .map_err(|error| error.horizon_inspection_refusal())?
            .ok_or(HorizonInspectionRefusal::InvalidStore)?;
        if schema.value() != u64::from(crate::LOJIX_SCHEMA_VERSION.value()) {
            return Err(HorizonInspectionRefusal::UnsupportedSchema);
        }
        let registrations = [
            EmbeddedFamily::DeployJob,
            EmbeddedFamily::NexusConfiguration,
        ]
        .map(|family| {
            tx.registration(family.table())
                .map(|registration| (family, registration))
        });
        let registrations = match registrations {
            [Ok(first), Ok(second)] => [first, second],
            [Err(error), _] | [_, Err(error)] => return Err(error.horizon_inspection_refusal()),
        };
        for (family, registration) in &registrations {
            if let Some(registration) = registration
                && !family.offline_family(registration.identity())
            {
                return Err(HorizonInspectionRefusal::UnsupportedFamily);
            }
        }
        let inventory = self
            .inventory(tx)
            .map_err(ClassifiesInventoryFault::horizon_inspection_refusal)?;
        // Some released files have the physical Lojix rows but no current
        // catalog table. Those rows are positive evidence of work to do,
        // never positive evidence of a particular writer.
        if inventory.pending.is_empty()
            && inventory.retained.is_empty()
            && registrations
                .iter()
                .all(|(_, registration)| registration.is_none())
        {
            return Err(HorizonInspectionRefusal::UnsupportedFamily);
        }
        Ok(inventory)
    }
}

/// Inspects the two catalog entries before *any* current-row reader or
/// default seeder runs. A missing family is a fresh registration, not
/// evidence about the writer of any other family.
pub struct HorizonArchiveUpgrade;
pub trait UpgradingEmbeddedHorizon {
    fn upgrade(
        &self,
        database: &mut MatrixDatabase,
        path: &Path,
        writer: Option<&PredecessorWriter>,
    ) -> Result<()>;
}

trait FamilyTransition {
    fn transition(&self, database: &mut MatrixDatabase) -> Result<()>;
}
impl FamilyTransition for EmbeddedFamily {
    fn transition(&self, database: &mut MatrixDatabase) -> Result<()> {
        let registration = database
            .storage_reader()
            .read(|tx| Ok(tx.registration(self.table())))
            .map_err(matrix_engine::Error::from)??;
        let prior = registration
            .as_ref()
            .and_then(|registration| self.predecessor(registration.identity()));
        match (self, prior) {
            (Self::NexusConfiguration, Some(PredecessorFamily::Main30)) => database
                .upgrade_table::<Configuration0301, NexusConfigurationRecord>(
                    NexusConfigurationRecord::descriptor().with_predecessor::<Configuration0301>(),
                )
                .finish(),
            (Self::DeployJob, Some(PredecessorFamily::Main30)) => database
                .upgrade_table::<Job0301, DeployJob>(
                    DeployJob::descriptor().with_predecessor::<Job0301>(),
                )
                .finish(),
            (Self::NexusConfiguration, Some(PredecessorFamily::Main29)) => database
                .upgrade_table::<Configuration02912, NexusConfigurationRecord>(
                    NexusConfigurationRecord::descriptor().with_predecessor::<Configuration02912>(),
                )
                .finish(),
            (Self::DeployJob, Some(PredecessorFamily::Main29)) => database
                .upgrade_table::<Job02912, DeployJob>(
                    DeployJob::descriptor().with_predecessor::<Job02912>(),
                )
                .finish(),
            (Self::NexusConfiguration, Some(PredecessorFamily::Transport)) => database
                .upgrade_table::<Configuration0283, NexusConfigurationRecord>(
                    NexusConfigurationRecord::descriptor().with_predecessor::<Configuration0283>(),
                )
                .finish(),
            (Self::DeployJob, Some(PredecessorFamily::Transport)) => database
                .upgrade_table::<Job0283, DeployJob>(
                    DeployJob::descriptor().with_predecessor::<Job0283>(),
                )
                .finish(),
            (Self::NexusConfiguration, _) => database
                .upgrade_table::<Configuration026, NexusConfigurationRecord>(
                    NexusConfigurationRecord::descriptor().with_predecessor::<Configuration026>(),
                )
                .finish(),
            (Self::DeployJob, _) => database
                .upgrade_table::<Job026, DeployJob>(
                    DeployJob::descriptor().with_predecessor::<Job026>(),
                )
                .finish(),
        }
    }
}

trait DeclaredWriter {
    fn family(&self) -> PredecessorFamily;
    fn carries_retained_jobs(&self) -> bool;
}

impl DeclaredWriter for PredecessorWriter {
    fn family(&self) -> PredecessorFamily {
        match self {
            Self::Writer02620 | Self::Writer02623 => PredecessorFamily::Reused,
            Self::Writer0283(_) => PredecessorFamily::Transport,
            Self::Writer02912 => PredecessorFamily::Main29,
            Self::Writer0301 => PredecessorFamily::Main30,
        }
    }

    fn carries_retained_jobs(&self) -> bool {
        matches!(self, Self::Writer0283(RetainedJobSource::Writer02620))
    }
}

struct RetainedJob {
    retained_key: RecordKey,
    job: DeployJob,
}

trait PlanningHorizonUpgrade {
    fn prepare(
        self,
        transaction: &ReadTransaction,
        writer: Option<&PredecessorWriter>,
    ) -> Result<Vec<RetainedJob>>;
}

impl PlanningHorizonUpgrade for Inventory {
    fn prepare(
        self,
        transaction: &ReadTransaction,
        writer: Option<&PredecessorWriter>,
    ) -> Result<Vec<RetainedJob>> {
        let Some(writer) = writer else {
            let cases = self.cases();
            return if cases.is_empty() {
                Ok(Vec::new())
            } else {
                Err(Error::InterpretationRequired(InterpretationRequired(cases)))
            };
        };
        for pending in self.pending {
            let row = &pending.row;
            if pending.predecessor != Some(writer.family()) {
                return Err(Error::StoreMaintenance(format!(
                    "declared predecessor {writer:?} does not match the registered family of {}",
                    row.record_key().to_owned_string(),
                )));
            }
            match (writer, &row.case.embedded_family) {
                (
                    PredecessorWriter::Writer02620 | PredecessorWriter::Writer02623,
                    EmbeddedFamily::DeployJob,
                ) => {
                    Job026::read(row)?;
                }
                (PredecessorWriter::Writer0283(_), EmbeddedFamily::DeployJob) => {
                    Job0283::read(row)?;
                }
                (PredecessorWriter::Writer02912, EmbeddedFamily::DeployJob) => {
                    Job02912::read(row)?;
                }
                (PredecessorWriter::Writer0301, EmbeddedFamily::DeployJob) => {
                    Job0301::read(row)?;
                }
                (
                    PredecessorWriter::Writer02620 | PredecessorWriter::Writer02623,
                    EmbeddedFamily::NexusConfiguration,
                ) => {
                    Configuration026::read(row)?;
                }
                (PredecessorWriter::Writer0283(_), EmbeddedFamily::NexusConfiguration) => {
                    Configuration0283::read(row)?;
                }
                (PredecessorWriter::Writer02912, EmbeddedFamily::NexusConfiguration) => {
                    Configuration02912::read(row)?;
                }
                (PredecessorWriter::Writer0301, EmbeddedFamily::NexusConfiguration) => {
                    Configuration0301::read(row)?;
                }
            }
        }
        if self.retained.is_empty() {
            return Ok(Vec::new());
        }
        if !writer.carries_retained_jobs() {
            return Err(Error::InterpretationRequired(InterpretationRequired(
                self.retained.into_iter().map(|row| row.case).collect(),
            )));
        }
        let active =
            match transaction.open_table(TableDefinition::<String, &[u8]>::new(DeployJob::TABLE)) {
                Ok(table) => Some(table),
                Err(redb::TableError::TableDoesNotExist(_)) => None,
                Err(error) => return Err(Error::StoreMaintenance(error.to_string())),
            };
        self.retained
            .into_iter()
            .map(|row| {
                let retained_key = row.record_key();
                if row.case.embedded_family != EmbeddedFamily::DeployJob {
                    return Err(Error::StoreMaintenance(format!(
                        "retained predecessor archive is not a deploy job: {}",
                        retained_key.to_owned_string(),
                    )));
                }
                let job = Job026::read(&row)?;
                if let Some(active) = &active
                    && active
                        .get(job.record_key().to_owned_string())
                        .map_err(|error| Error::StoreMaintenance(error.to_string()))?
                        .is_some()
                {
                    return Err(Error::StoreMaintenance(format!(
                        "a live job already occupies {}",
                        retained_key.to_owned_string(),
                    )));
                }
                Ok(RetainedJob { retained_key, job })
            })
            .collect()
    }
}

impl UpgradingEmbeddedHorizon for HorizonArchiveUpgrade {
    fn upgrade(
        &self,
        database: &mut MatrixDatabase,
        path: &Path,
        writer: Option<&PredecessorWriter>,
    ) -> Result<()> {
        // Check the complete old inventory before advancing either family.
        // After an interrupted open, a current family is already carried;
        // retained jobs are asserted and retracted in one atomic commit.
        let retained = database
            .storage_reader()
            .read(|transaction| {
                Ok(self
                    .inventory(transaction)
                    .and_then(|inventory| inventory.prepare(transaction, writer)))
            })
            .map_err(matrix_engine::Error::from)??;
        EmbeddedFamily::NexusConfiguration.transition(database)?;
        EmbeddedFamily::DeployJob.transition(database)?;
        if !retained.is_empty() {
            let evidence = UncarriedArchive::register(database, path)?;
            let active = TableReference::new(matrix_engine::TableName::new(DeployJob::TABLE));
            let mut commit = database.begin_atomic_commit();
            for row in retained {
                commit = commit
                    .assert(active, row.job)
                    .retract(evidence, row.retained_key);
            }
            database.commit_atomic(commit)?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "tools"))]
#[path = "../../tests/fixtures/media-center/upgrade.rs"]
mod tests;
