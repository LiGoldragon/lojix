//! Reconcile every row with the rehearsal and prepare its successor before
//! touching even the private copy. Only a finished, verified copy is named.
use super::inventory::{
    ColdInventory, DecodingLibrary as _, FrozenRow, IdentifiesWriter as _, Inventorying as _,
    Observation, ReadingFrozenRow as _,
};
use super::{
    Layout, LibraryReceipt,
    previous::{self, PredecessorRow as _},
};
use crate::horizon_upgrade::FamilyAddress as _;
use crate::ingress::*;
use crate::{
    Error, LojixNexusConfigurable as _, LojixRecord as _, MatrixDatabase, NexusConfigurationRecord,
    OpeningLojixMatrix as _, Result, runtime_model::DeployJob,
};
use matrix_engine::{
    Decision, MatrixDefinition, MatrixUpgrades as _, MatrixVersion, RecordKey, SchemaHash,
    TableName, TableReference, UpgradeFrom, UpgradeOutcome,
};
use std::{
    collections::HashMap,
    fs::{File, Permissions},
    os::unix::fs::PermissionsExt as _,
    path::Path,
};

// Each writer names its own archive identity. Unchanged leaves are shared,
// but the Matrix never chooses a reader by testing which one happens to work.
macro_rules! mechanical_edge {
    ($prior:ty, $current:ty, $family:ident, $identity:ident, $version:literal) => {
        impl MatrixDefinition for $prior {
            fn matrix_version() -> MatrixVersion {
                MatrixVersion::new($version)
            }
            fn schema_hash() -> SchemaHash {
                EmbeddedFamily::$family.$identity().schema_hash()
            }
        }
        impl UpgradeFrom<$prior> for $current {
            type Refusal = previous::CarryRefusal;
            fn upgrade_from(row: $prior) -> Decision<Self, Self::Refusal> {
                match row.convert(None) {
                    Ok(value) => Decision::Ready(value),
                    Err(reason) => Decision::Refused(reason),
                }
            }
        }
    };
}
macro_rules! current_family {
    ($current:ty) => {
        impl MatrixDefinition for $current {
            fn matrix_version() -> MatrixVersion {
                MatrixVersion::new(31)
            }
            fn schema_hash() -> SchemaHash {
                SchemaHash::new(Self::SCHEMA_HASH)
            }
        }
    };
}
current_family!(DeployJob);
current_family!(NexusConfigurationRecord);
mechanical_edge!(
    previous::Job,
    DeployJob,
    DeployJob,
    previous028_identity,
    28
);
mechanical_edge!(
    previous::Configuration,
    NexusConfigurationRecord,
    NexusConfiguration,
    previous028_identity,
    28
);
mechanical_edge!(
    previous::Job030,
    DeployJob,
    DeployJob,
    previous030_identity,
    30
);
mechanical_edge!(
    previous::Configuration030,
    NexusConfigurationRecord,
    NexusConfiguration,
    previous030_identity,
    30
);

enum ResolvedRow {
    Job(Box<DeployJob>),
    Configuration(Box<NexusConfigurationRecord>),
}
struct Resolved {
    evidence: LibraryReceipt,
    value: ResolvedRow,
}
struct Exchange {
    layout: Layout,
    resolved: Vec<Resolved>,
}
trait ReconcilingRehearsal {
    fn reconcile(self, decisions: &[HardwareRowDecision]) -> Observation<Exchange>;
}
impl ReconcilingRehearsal for ColdInventory {
    fn reconcile(self, decisions: &[HardwareRowDecision]) -> Observation<Exchange> {
        if self.layout == Layout::Released030 {
            // These rows already carry their authoritative library.
            if let Some(decision) = decisions.first() {
                return Err(HardwareRefusal::DecisionMismatch(
                    decision.hardware_row_identity.clone(),
                ));
            }
            return Ok(Exchange {
                layout: self.layout,
                resolved: Vec::new(),
            });
        }
        let mut claims = HashMap::new();
        for decision in decisions {
            let id = &decision.hardware_row_identity;
            if claims
                .insert(
                    (id.embedded_family.clone(), id.stored_key.clone()),
                    decision,
                )
                .is_some()
            {
                return Err(HardwareRefusal::DecisionMismatch(id.clone()));
            }
        }
        let mut resolved = Vec::new();
        for (id, row) in self.rows {
            let decision = claims
                .remove(&(id.embedded_family.clone(), id.stored_key.clone()))
                .ok_or_else(|| HardwareRefusal::MissingDecision(id.clone()))?;
            if decision.hardware_row_identity != id {
                return Err(HardwareRefusal::DecisionMismatch(id));
            }
            let source = match (row.need(), &decision.hardware_resolution) {
                (HardwareNeed::NoHorizon, HardwareResolution::WithoutHorizon) => continue,
                (HardwareNeed::LibraryRequired, HardwareResolution::WithLibrary(source)) => source,
                _ => return Err(HardwareRefusal::DecisionMismatch(id)),
            };
            let invalid = || HardwareRefusal::InvalidLibrary(id.clone());
            let evidence = LibraryReceipt {
                receipt: HardwareReceipt {
                    hardware_row_identity: id.clone(),
                    hardware_library_name: source.hardware_library_name.clone(),
                    library_sha256: source.library_sha256.clone(),
                },
                library_source: std::fs::read(&source.library_path.0).map_err(|_| invalid())?,
            };
            let library = evidence.decode()?;
            let rejected = |reason| match reason {
                previous::CarryRefusal::MissingLibrary => invalid(),
                previous::CarryRefusal::UnresolvableHorizon(detail) => {
                    HardwareRefusal::UnresolvableHorizon(HorizonResolutionFailure {
                        hardware_row_identity: id.clone(),
                        resolution_detail: ResolutionDetail(detail),
                    })
                }
            };
            let value = match row {
                FrozenRow::Job(old) => {
                    ResolvedRow::Job(Box::new(old.convert(Some(&library)).map_err(rejected)?))
                }
                FrozenRow::Configuration(old) => {
                    let configuration = old.convert(Some(&library)).map_err(rejected)?;
                    configuration
                        .state
                        .desired_configuration
                        .validate()
                        .map_err(|_| HardwareRefusal::InvalidArchive(id.clone()))?;
                    ResolvedRow::Configuration(Box::new(configuration))
                }
                FrozenRow::Job030(_) | FrozenRow::Configuration030(_) => {
                    return Err(HardwareRefusal::UnsupportedFamily);
                }
            };
            resolved.push(Resolved { evidence, value });
        }
        if let Some(unmatched) = decisions.iter().find(|claim| {
            let id = &claim.hardware_row_identity;
            claims.contains_key(&(id.embedded_family.clone(), id.stored_key.clone()))
        }) {
            return Err(HardwareRefusal::DecisionMismatch(
                unmatched.hardware_row_identity.clone(),
            ));
        }
        Ok(Exchange {
            layout: self.layout,
            resolved,
        })
    }
}
trait FinishingFamily {
    fn finished(self) -> Result<()>;
}
impl<T> FinishingFamily for UpgradeOutcome<T, previous::CarryRefusal> {
    fn finished(self) -> Result<()> {
        match self {
            Self::AlreadyCurrent(_) | Self::Upgraded(_) => Ok(()),
            Self::Refused(_) => Err(Error::HardwareInterpretation(
                HardwareRefusal::ColdInterpretationRequired,
            )),
            Self::Failed(fault) => Err(Error::HorizonFamilyUpgrade(fault)),
        }
    }
}
trait CompletingCopy {
    fn complete(self, db: &mut MatrixDatabase, private: &Path) -> Result<()>;
}
impl CompletingCopy for Exchange {
    fn complete(self, db: &mut MatrixDatabase, private: &Path) -> Result<()> {
        if self.layout == Layout::Released030 {
            db.upgrade_table::<previous::Configuration030, NexusConfigurationRecord>(
                NexusConfigurationRecord::descriptor()
                    .with_predecessor::<previous::Configuration030>(),
            )
            .finished()?;
            db.upgrade_table::<previous::Job030, DeployJob>(
                DeployJob::descriptor().with_predecessor::<previous::Job030>(),
            )
            .finished()?;
            return Ok(());
        }
        let receipts = LibraryReceipt::register(db, private)?;
        // Only the scratch copy changes. Every contextual successor already
        // exists in memory; the first commit records the exact decision with
        // each old-identity tombstone. Thus a versioned fold cannot restore
        // a predecessor archive under a current identity.
        let mut decided = db.begin_atomic_commit();
        for resolved in &self.resolved {
            let row = &resolved.evidence.receipt.hardware_row_identity;
            let key = RecordKey::new(row.stored_key.0.as_str());
            decided = match row.embedded_family {
                EmbeddedFamily::DeployJob => decided.retract(
                    TableReference::<previous::Job>::new(TableName::new(DeployJob::TABLE)),
                    key,
                ),
                EmbeddedFamily::NexusConfiguration => decided.retract(
                    TableReference::<previous::Configuration>::new(TableName::new(
                        NexusConfigurationRecord::TABLE,
                    )),
                    key,
                ),
            }
            .assert(receipts, resolved.evidence.clone());
        }
        if decided.operation_count() != 0 {
            db.commit_atomic(decided)?;
        }
        db.upgrade_table::<previous::Configuration, NexusConfigurationRecord>(
            NexusConfigurationRecord::descriptor().with_predecessor::<previous::Configuration>(),
        )
        .finished()?;
        db.upgrade_table::<previous::Job, DeployJob>(
            DeployJob::descriptor().with_predecessor::<previous::Job>(),
        )
        .finished()?;
        let mut successors = db.begin_atomic_commit();
        for resolved in self.resolved {
            successors = match resolved.value {
                ResolvedRow::Job(job) => {
                    successors.assert(TableReference::new(TableName::new(DeployJob::TABLE)), *job)
                }
                ResolvedRow::Configuration(config) => successors.assert(
                    TableReference::new(TableName::new(NexusConfigurationRecord::TABLE)),
                    *config,
                ),
            };
        }
        if successors.operation_count() != 0 {
            db.commit_atomic(successors)?;
        }
        Ok(())
    }
}

pub(crate) trait InterpretingHardware {
    fn interpret(&self) -> Result<HardwareOutcome>;
}
impl InterpretingHardware for InterpretHardware {
    fn interpret(&self) -> Result<HardwareOutcome> {
        let writer = match self.hardware_writer.identify() {
            Ok(writer) => writer,
            Err(reason) => return Ok(HardwareOutcome::Refused(reason)),
        };
        let mut source = match File::open(&self.store_path.0) {
            Ok(source) => source,
            Err(_) => return Ok(HardwareOutcome::Refused(HardwareRefusal::UnreadableStore)),
        };
        match source.try_lock_shared() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Ok(HardwareOutcome::Refused(HardwareRefusal::WriterHoldingFile));
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
        }
        let target = Path::new(&self.destination_path.0);
        let parent = target
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if target.try_exists()? {
            return Ok(HardwareOutcome::Refused(HardwareRefusal::DestinationExists));
        }
        let private = tempfile::Builder::new()
            .permissions(Permissions::from_mode(crate::PRIVATE_DIRECTORY_MODE))
            .tempdir_in(parent)?;
        let mut copy = tempfile::NamedTempFile::new_in(private.path())?;
        std::io::copy(&mut source, copy.as_file_mut())?;
        let exchange = match ColdInventory::read(copy.path())
            .and_then(|obs| obs.checked_writer(writer))
            .and_then(|obs| obs.reconcile(&self.hardware_row_decision_vector))
        {
            Ok(plan) => plan,
            Err(reason) => return Ok(HardwareOutcome::Refused(reason)),
        };
        if matches!(exchange.layout, Layout::Released028 | Layout::Released030) {
            let mut db = MatrixDatabase::open_lojix(copy.path())?;
            exchange.complete(&mut db, copy.path())?;
        }
        let finished = match ColdInventory::read(copy.path()) {
            Ok(inventory) if inventory.layout == Layout::Current => inventory.report(),
            Ok(_) => {
                return Ok(HardwareOutcome::Refused(
                    HardwareRefusal::ColdInterpretationRequired,
                ));
            }
            Err(reason) => return Ok(HardwareOutcome::Refused(reason)),
        };
        copy.as_file().sync_all()?;
        match copy.persist_noclobber(target) {
            Ok(_) => {}
            Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                return Ok(HardwareOutcome::Refused(HardwareRefusal::DestinationExists));
            }
            Err(e) => return Err(e.error.into()),
        }
        File::open(parent)?.sync_all()?;
        Ok(HardwareOutcome::Interpreted(finished))
    }
}

#[cfg(test)]
#[path = "../../tests/fixtures/whole024/exchange.rs"]
mod tests;
