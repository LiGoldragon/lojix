//! Upgrade only positively identified whole rows. The old family addresses
//! were reused by incompatible writers; a successful decode is not proof.
//! Normal startup supplies no claims. Offline interpretation of a cold copy
//! can identify individual rows independently, before this code reads them.
#[cfg(feature = "tools")]
mod interpretation;
mod previous;
#[cfg(feature = "tools")]
pub(crate) use interpretation::ApplyingInterpretation;
#[cfg(feature = "tools")]
pub use interpretation::RowDecisionFailure;

use std::fmt;
use std::path::Path;

use matrix_engine::{
    Decision, EngineRecord, FamilyIdentity, MatrixDefinition, MatrixUpgrades as _, MatrixVersion,
    RecordKey, SchemaHash, TableName, TableReference, UpgradeFrom, UpgradeOutcome,
};
use previous::Carry as _;
use redb::ReadableTable as _;
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    Error, LojixDirectory, LojixRecord, MatrixDatabase, NexusConfigurationRecord, Result,
    quarantine::UnreadRow, runtime_model::DeployJob,
};

pub use crate::ingress::{EmbeddedFamily, InterpretationCase, InterpretationReason, StoredKey};
#[cfg(feature = "tools")]
use crate::ingress::{HorizonInspectionRefusal, InterpretationOutcome, InterpretationReport};
use redb::{ReadTransaction, TableDefinition};

pub(crate) trait FamilyAddress {
    fn current_identity(&self) -> FamilyIdentity;
    fn table(&self) -> &'static str;
    fn reused_identity(&self) -> FamilyIdentity;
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
    fn reused_identity(&self) -> FamilyIdentity {
        let (family, hash) = match self {
            Self::DeployJob => (DeployJob::FAMILY, previous::DeployJob::schema_hash()),
            Self::NexusConfiguration => (
                NexusConfigurationRecord::FAMILY,
                previous::ConfigurationRow::schema_hash(),
            ),
        };
        FamilyIdentity::new(
            matrix_engine::FamilyName::new(family),
            hash,
            TableName::new(self.table()),
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InterpretationRequired(pub Vec<InterpretationCase>);

impl fmt::Display for InterpretationRequired {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(feature = "tools")]
        {
            use datom_codec::Datomizable as _;
            use protos::{Compactable as _, Protosizable as _};
            let outcome = InterpretationOutcome::InterpretationRequired(InterpretationReport {
                interpretation_case_vector: self.0.clone(),
            });
            f.write_str(&outcome.datomize(vec![]).protosize().compact())
        }
        #[cfg(not(feature = "tools"))]
        {
            write!(f, "InterpretationRequired {:?}", self.0)
        }
    }
}

/// A positive identification by the offline caller, not an assertion
/// accepted from daemon arguments, proposal contents, or the store under
/// inspection. It is bound to this exact whole archive, family and key.
pub struct IdentifiedWriter021Row<'a> {
    pub family: EmbeddedFamily,
    pub stored_key: &'a str,
    pub archive: &'a [u8],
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

macro_rules! edge {
    ($old:ty, $new:ty, $old_hash:expr) => {
        impl MatrixDefinition for $old {
            fn matrix_version() -> MatrixVersion {
                MatrixVersion::new(27)
            }
            fn schema_hash() -> SchemaHash {
                SchemaHash::new([$old_hash; 32])
            }
        }
        impl MatrixDefinition for $new {
            fn matrix_version() -> MatrixVersion {
                MatrixVersion::new(28)
            }
            fn schema_hash() -> SchemaHash {
                SchemaHash::new(<Self as LojixRecord>::SCHEMA_HASH)
            }
        }
        impl UpgradeFrom<$old> for $new {
            type Refusal = std::convert::Infallible;
            fn upgrade_from(old: $old) -> Decision<Self, Self::Refusal> {
                Decision::Ready(old.carry())
            }
        }
    };
}
edge!(previous::DeployJob, DeployJob, 5);
edge!(previous::ConfigurationRow, NexusConfigurationRecord, 12);

trait FamilyOutcome {
    fn finish(self) -> Result<()>;
}
impl<T> FamilyOutcome for UpgradeOutcome<T, std::convert::Infallible> {
    fn finish(self) -> Result<()> {
        match self {
            Self::AlreadyCurrent(_) | Self::Upgraded(_) => Ok(()),
            Self::Refused(refusal) => match *refusal.reason() {},
            Self::Failed(failure) => Err(Error::HorizonFamilyUpgrade(failure)),
        }
    }
}

/// The retained rows and the predecessor rows that still need a decision.
struct Inventory {
    retained: Vec<UncarriedArchive>,
    pending: Vec<UncarriedArchive>,
}

trait InventoryCases {
    fn cases(&self) -> Vec<InterpretationCase>;
}
impl InventoryCases for Inventory {
    fn cases(&self) -> Vec<InterpretationCase> {
        self.retained
            .iter()
            .map(|row| row.case.clone())
            .chain(self.pending.iter().map(|row| row.case.clone()))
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
impl EmbeddedInventory for HorizonArchiveUpgrade<'_> {
    fn inventory(&self, transaction: &ReadTransaction) -> Result<Inventory> {
        let fault = |error: String| Error::StoreMaintenance(error);
        let mut retained = Vec::new();
        match transaction.open_table(TableDefinition::<String, &[u8]>::new(
            UncarriedArchive::TABLE,
        )) {
            Ok(table) => {
                for entry in table.iter().map_err(|e| fault(e.to_string()))? {
                    let (_, archive) = entry.map_err(|e| fault(e.to_string()))?;
                    let row =
                        rkyv::from_bytes::<UncarriedArchive, rkyv::rancor::Error>(archive.value())
                            .map_err(|e| fault(e.to_string()))?;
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
                && value.identity() != &family.reused_identity()
            {
                return Err(matrix_engine::Error::FamilyIdentityMismatch {
                    table: family.table().into(),
                    stored: value.identity().to_string(),
                    declared: current.to_string(),
                }
                .into());
            }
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
                let identified = identity.is_some()
                    && self.identified.iter().any(|claim| {
                        claim.family == family
                            && claim.stored_key == stored_key
                            && claim.archive == bytes
                    });
                let reason = if identified {
                    let valid = match family {
                        EmbeddedFamily::DeployJob => {
                            rkyv::from_bytes::<previous::DeployJob, rkyv::rancor::Error>(bytes)
                                .is_ok()
                        }
                        EmbeddedFamily::NexusConfiguration => rkyv::from_bytes::<
                            previous::ConfigurationRow,
                            rkyv::rancor::Error,
                        >(bytes)
                        .is_ok(),
                    };
                    (!valid).then_some(InterpretationReason::InvalidIdentifiedArchive)
                } else {
                    Some(InterpretationReason::UnidentifiedWriter)
                };
                if let Some(interpretation_reason) = reason {
                    pending.push(UncarriedArchive {
                        case: InterpretationCase {
                            embedded_family: family.clone(),
                            stored_key: StoredKey(stored_key),
                            interpretation_reason,
                        },
                        archive: bytes.to_vec(),
                    });
                }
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
impl ClassifiesStorageFault for redb::StorageError {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            Self::Corrupted(_) => HorizonInspectionRefusal::InvalidStore,
            _ => HorizonInspectionRefusal::UnreadableStore,
        }
    }
}

#[cfg(feature = "tools")]
impl ClassifiesStorageFault for redb::DatabaseError {
    fn horizon_inspection_refusal(self) -> HorizonInspectionRefusal {
        match self {
            Self::DatabaseAlreadyOpen => HorizonInspectionRefusal::WriterHoldingFile,
            Self::UpgradeRequired(_) => HorizonInspectionRefusal::UnsupportedSchema,
            Self::Storage(error) => error.horizon_inspection_refusal(),
            Self::RepairAborted | Self::TransactionInProgress => {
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
impl InspectionCases for HorizonArchiveUpgrade<'_> {
    fn inspect_cases(&self, path: &Path) -> Result<InterpretationOutcome> {
        use redb::ReadableDatabase as _;
        let db = match redb::ReadOnlyDatabase::open(path) {
            Ok(database) => database,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        let tx = match db.begin_read() {
            Ok(transaction) => transaction,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        // Do not report a zero count for an unrelated redb file or an
        // unrecognised storage layout. This observation never upgrades it.
        use crate::inspection::{META_TABLE, SCHEMA_VERSION_KEY};
        let meta = match tx.open_table(META_TABLE) {
            Ok(table) => table,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        let schema = match meta.get(SCHEMA_VERSION_KEY) {
            Ok(schema) => schema,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        let Some(schema) = schema else {
            return Ok(HorizonInspectionRefusal::InvalidStore.outcome());
        };
        if schema.value() != u64::from(crate::LOJIX_SCHEMA_VERSION.value()) {
            return Ok(HorizonInspectionRefusal::UnsupportedSchema.outcome());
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
            [Err(error), _] | [_, Err(error)] => {
                return Ok(error.horizon_inspection_refusal().outcome());
            }
        };
        for (family, registration) in &registrations {
            if let Some(registration) = registration
                && registration.identity() != &family.current_identity()
                && registration.identity() != &family.reused_identity()
            {
                return Ok(HorizonInspectionRefusal::UnsupportedFamily.outcome());
            }
        }
        let inventory = match self.inventory(&tx) {
            Ok(inventory) => inventory,
            Err(error) => return Ok(error.horizon_inspection_refusal().outcome()),
        };
        let cases = inventory.cases();
        // Some released files have the physical Lojix rows but no current
        // catalog table. Those rows are positive evidence of work to do,
        // never positive evidence of a particular writer.
        if cases.is_empty()
            && registrations
                .iter()
                .all(|(_, registration)| registration.is_none())
        {
            return Ok(HorizonInspectionRefusal::UnsupportedFamily.outcome());
        }
        Ok(cases.outcome())
    }
}

/// Inspects the two catalog entries before *any* current-row reader or
/// default seeder runs. A missing family is a fresh registration, not
/// evidence about the writer of any other family.
pub struct HorizonArchiveUpgrade<'a> {
    pub identified: &'a [IdentifiedWriter021Row<'a>],
}
pub trait UpgradingEmbeddedHorizon {
    /// An offline caller can use this on a private copy with independently
    /// identified rows. Ordinary startup uses an empty identification set.
    fn upgrade(
        &self,
        database: &mut MatrixDatabase,
        path: &Path,
    ) -> Result<Vec<InterpretationCase>>;
}
/// Establish the incompatible configuration identity before removing any job.
/// A stop immediately after this preparation is a valid recovery boundary.
trait PreparingJobFamily {
    fn prepare_jobs(
        &self,
        database: &mut MatrixDatabase,
        path: &Path,
    ) -> Result<Vec<InterpretationCase>>;
}
impl PreparingJobFamily for HorizonArchiveUpgrade<'_> {
    fn prepare_jobs(
        &self,
        database: &mut MatrixDatabase,
        path: &Path,
    ) -> Result<Vec<InterpretationCase>> {
        let inventory = database
            .storage_reader()
            .read(|transaction| Ok(self.inventory(transaction)))
            .map_err(matrix_engine::Error::from)??;
        if inventory
            .pending
            .iter()
            .any(|row| row.case.embedded_family == EmbeddedFamily::NexusConfiguration)
        {
            return Err(Error::InterpretationRequired(InterpretationRequired(
                inventory.cases(),
            )));
        }
        // The predecessor must see an incompatible configuration family
        // before a single job can leave its queue. Up to that boundary it
        // can still open its *complete* old store; afterwards it must refuse.
        database
            .upgrade_table::<previous::ConfigurationRow, NexusConfigurationRecord>(
                NexusConfigurationRecord::descriptor()
                    .with_predecessor::<previous::ConfigurationRow>(),
            )
            .finish()?;
        let evidence = UncarriedArchive::register(database, path)?;
        let cases = inventory.cases();
        if !inventory.pending.is_empty() {
            let mut moves = database.begin_atomic_commit();
            for row in inventory.pending {
                let raw = TableReference::<UnreadRow>::new(TableName::new(
                    row.case.embedded_family.table(),
                ));
                let key = RecordKey::new(row.case.stored_key.0.clone());
                moves = moves.assert(evidence, row).retract(raw, key);
            }
            database.commit_atomic(moves)?;
        }
        Ok(cases)
    }
}
impl UpgradingEmbeddedHorizon for HorizonArchiveUpgrade<'_> {
    fn upgrade(
        &self,
        database: &mut MatrixDatabase,
        path: &Path,
    ) -> Result<Vec<InterpretationCase>> {
        let cases = self.prepare_jobs(database, path)?;
        database
            .upgrade_table::<previous::DeployJob, DeployJob>(
                DeployJob::descriptor().with_predecessor::<previous::DeployJob>(),
            )
            .finish()?;
        Ok(cases)
    }
}

#[cfg(test)]
#[path = "../../tests/fixtures/whole021/migration.rs"]
mod tests;
