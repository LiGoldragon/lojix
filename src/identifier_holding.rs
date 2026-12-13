//! Which identifiers a stored row holds, and the high water they make.
//!
//! The allocator hands out three namespaces: deployment identifiers,
//! generation identifiers and event-log positions. Its row is rebuilt on open
//! when it is absent, from every row of every family that holds an identifier
//! of any of the three. Each family says which it holds (`IdentifierHolding`);
//! a row set aside at open keeps only its source key, so a family also says
//! what its key encodes (`KeyIdentifying`), the inverse of its `record_key`,
//! and an identifier the key does not encode is reported as unrecovered, not
//! guessed. A row's physical key and its value's own key are both read; the
//! identifiers the physical key encodes are held too, and a disagreement
//! between the two is reported, not judged.

use std::fmt;

use crate::quarantine::RowQuarantine as _;
use crate::runtime_model::{
    CacheRetentionTransitionEvent, ContainerLifecycleRecord, DeployJob, DeploymentIdentifier,
    DeploymentOutboxRecord, DeploymentPhaseEvent, DeploymentRecord, EventLogEntry,
    EventLogPosition, GcRoot, GenerationIdentifier, IdentifierAllocation, LiveGeneration,
    LoggedEvent, PendingTransitionIntent, PhaseReceipt, UserEnvironmentRetirementJob,
};
use crate::{
    DeploymentHomesRecord, Error, IdentifierHolding, IdentifierSpace as _, LojixRecord,
    Payload as _, Result, Store,
};
use rkyv::Deserialize as RkyvDeserialize;
use rkyv::api::high::HighDeserializer;
use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::{self, Strategy};
use rkyv::validation::Validator;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;

/// One of the three identifier spaces the allocator hands out. Test-run
/// identifiers are a fourth space of their own and are not the allocator's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum IdentifierNamespace {
    Deployment,
    Generation,
    Position,
}

impl fmt::Display for IdentifierNamespace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Deployment => "deployment",
            Self::Generation => "generation",
            Self::Position => "position",
        })
    }
}

/// A stored row that held identifiers of some namespaces that could not be
/// recovered from what is left of it: the historical maximum of each of those
/// namespaces may be above the rebuilt counter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnrecoveredRow {
    /// The table the row was stored in, or the table that holds its remains.
    pub table: String,
    /// The row's key there.
    pub key: String,
    /// The namespaces whose identifiers in this row are unknown.
    pub namespaces: Vec<IdentifierNamespace>,
}

impl fmt::Display for UnrecoveredRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let namespaces: Vec<String> = self.namespaces.iter().map(ToString::to_string).collect();
        write!(
            formatter,
            "IdentifierMaximumUnknown.{{ {} {} [{}] }}",
            self.table,
            self.key,
            namespaces.join(" ")
        )
    }
}

/// A stored row whose physical key is not the key its value gives. The open
/// holds the identifiers of both and does not judge which is right.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyDisagreement {
    /// The table the row is stored in.
    pub table: String,
    /// The key the row is stored under.
    pub physical_key: String,
    /// The key the row's value gives (`record_key`).
    pub value_key: String,
}

impl fmt::Display for KeyDisagreement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "IdentifierKeyDisagrees.{{ {} {} {} }}",
            self.table, self.physical_key, self.value_key
        )
    }
}

/// What opening a store rebuilt of the allocator, and what it could not
/// recover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentifierRebuild {
    pub allocation: IdentifierAllocation,
    pub unrecovered_rows: Vec<UnrecoveredRow>,
    pub key_disagreements: Vec<KeyDisagreement>,
}

/// The highest identifier seen in each namespace, and the rows whose
/// identifiers could not be seen.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IdentifierHighWater {
    deployment: Option<u64>,
    generation: Option<u64>,
    position: Option<u64>,
    unrecovered_rows: Vec<UnrecoveredRow>,
    key_disagreements: Vec<KeyDisagreement>,
}

/// What an `IdentifierHighWater` is told and what it answers.
pub(crate) trait HighWaterRecording {
    fn hold_deployment(&mut self, identifier: &DeploymentIdentifier);
    fn hold_generation(&mut self, identifier: &GenerationIdentifier);
    fn hold_position(&mut self, identifier: &EventLogPosition);
    /// A row whose identifiers of some namespaces could not be recovered.
    fn leave_unrecovered(&mut self, row: UnrecoveredRow);
    /// A row whose physical key is not the key its value gives.
    fn note_disagreement(&mut self, disagreement: KeyDisagreement);
    /// The counters that stay above every identifier held: each is its
    /// namespace's maximum plus one, and an empty namespace starts where a
    /// fresh store does (1, 1, 0).
    fn allocation(&self) -> Result<IdentifierAllocation>;
    /// What the rebuild found: `None` when no row held an identifier and none
    /// was left unrecovered, as in a store created new, so that open is quiet.
    fn into_rebuild(self) -> Result<Option<IdentifierRebuild>>;
}

impl HighWaterRecording for IdentifierHighWater {
    fn hold_deployment(&mut self, identifier: &DeploymentIdentifier) {
        self.deployment = self.deployment.max(Some(*identifier.payload()));
    }

    fn hold_generation(&mut self, identifier: &GenerationIdentifier) {
        self.generation = self.generation.max(Some(*identifier.payload()));
    }

    fn hold_position(&mut self, identifier: &EventLogPosition) {
        self.position = self.position.max(Some(*identifier.payload()));
    }

    fn leave_unrecovered(&mut self, row: UnrecoveredRow) {
        self.unrecovered_rows.push(row);
    }

    fn note_disagreement(&mut self, disagreement: KeyDisagreement) {
        self.key_disagreements.push(disagreement);
    }

    fn allocation(&self) -> Result<IdentifierAllocation> {
        let next = |maximum: Option<u64>, first: u64| -> Result<u64> {
            maximum
                .map(u64::next_identifier)
                .transpose()
                .map(|next| next.unwrap_or(first))
        };
        Ok(IdentifierAllocation {
            next_deployment_identifier: next(self.deployment, 1)?,
            next_generation_identifier: next(self.generation, 1)?,
            next_event_log_position: next(self.position, 0)?,
        })
    }

    fn into_rebuild(self) -> Result<Option<IdentifierRebuild>> {
        if self == IdentifierHighWater::default() {
            return Ok(None);
        }
        Ok(Some(IdentifierRebuild {
            allocation: self.allocation()?,
            unrecovered_rows: self.unrecovered_rows,
            key_disagreements: self.key_disagreements,
        }))
    }
}

/// The identifiers a family's key encodes; a namespace the key does not
/// encode is `None`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct KeyIdentifiers {
    pub(crate) deployment: Option<DeploymentIdentifier>,
    pub(crate) generation: Option<GenerationIdentifier>,
    pub(crate) position: Option<EventLogPosition>,
}

/// A decimal identifier exactly as `to_string` writes it: no sign, no padding.
pub(crate) trait CanonicalIdentifier {
    fn canonical_identifier(&self) -> Option<u64>;
}

impl CanonicalIdentifier for str {
    fn canonical_identifier(&self) -> Option<u64> {
        let value: u64 = self.parse().ok()?;
        (value.to_string() == self).then_some(value)
    }
}

/// What a family's key says of its identifiers: the inverse of the family's
/// `record_key`, beside it. A row set aside at open keeps only its key.
pub(crate) trait KeyIdentifying {
    /// The namespaces a row of this family holds.
    const HELD: &'static [IdentifierNamespace];

    /// The identifiers `key` encodes, or `None` when `key` is not in this
    /// family's key format.
    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers>;

    /// Hold what `key` encodes and answer with it. A namespace the key does
    /// not encode is left alone and marked nothing.
    fn hold_encoded(key: &str, high_water: &mut IdentifierHighWater) -> KeyIdentifiers {
        let encoded = Self::identifiers_in_key(key).unwrap_or_default();
        if let Some(identifier) = &encoded.deployment {
            high_water.hold_deployment(identifier);
        }
        if let Some(identifier) = &encoded.generation {
            high_water.hold_generation(identifier);
        }
        if let Some(identifier) = &encoded.position {
            high_water.hold_position(identifier);
        }
        encoded
    }

    /// Hold what `key` encodes, and leave every other namespace this family
    /// holds as unrecovered for the row at `table` and `row_key`.
    fn hold_key(key: &str, table: &str, row_key: &str, high_water: &mut IdentifierHighWater) {
        let encoded = Self::hold_encoded(key, high_water);
        let missing: Vec<IdentifierNamespace> = Self::HELD
            .iter()
            .copied()
            .filter(|namespace| match namespace {
                IdentifierNamespace::Deployment => encoded.deployment.is_none(),
                IdentifierNamespace::Generation => encoded.generation.is_none(),
                IdentifierNamespace::Position => encoded.position.is_none(),
            })
            .collect();
        if !missing.is_empty() {
            high_water.leave_unrecovered(UnrecoveredRow {
                table: table.to_owned(),
                key: row_key.to_owned(),
                namespaces: missing,
            });
        }
    }
}

/// Every row of one family folded into a high water: what its value holds,
/// what its physical key encodes, and a report where the two keys differ.
pub(crate) trait FamilyHolding {
    fn hold_family<Record>(&self, high_water: &mut IdentifierHighWater) -> Result<()>
    where
        Record: LojixRecord + IdentifierHolding + KeyIdentifying,
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >;
}

impl FamilyHolding for Store {
    fn hold_family<Record>(&self, high_water: &mut IdentifierHighWater) -> Result<()>
    where
        Record: LojixRecord + IdentifierHolding + KeyIdentifying,
        Record::Archived: RkyvDeserialize<Record, HighDeserializer<rancor::Error>>
            + for<'validation> CheckBytes<
                Strategy<Validator<ArchiveValidator<'validation>, SharedValidator>, rancor::Error>,
            >,
    {
        for (physical_key, archive) in self.stored_archives(Record::TABLE)? {
            let row = rkyv::from_bytes::<Record, rancor::Error>(&archive).map_err(|error| {
                Error::StoreMaintenance(format!(
                    "{} row {physical_key} does not decode: {error}",
                    Record::TABLE
                ))
            })?;
            row.hold(high_water)?;
            Record::hold_encoded(&physical_key, high_water);
            let value_key = row.record_key().to_owned_string();
            if value_key != physical_key {
                high_water.note_disagreement(KeyDisagreement {
                    table: Record::TABLE.to_owned(),
                    physical_key,
                    value_key,
                });
            }
        }
        Ok(())
    }
}

impl IdentifierHolding for LiveGeneration {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        high_water.hold_generation(&self.generation_identifier);
        Ok(())
    }
}

impl IdentifierHolding for GcRoot {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_generation(&self.generation_identifier);
        Ok(())
    }
}

impl IdentifierHolding for EventLogEntry {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_position(&self.event_log_position);
        self.logged_event.hold(high_water)
    }
}

impl IdentifierHolding for LoggedEvent {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        match self {
            Self::Deployment(event) => event.hold(high_water),
            Self::CacheRetention(event) => event.hold(high_water),
            Self::Container(record) => record.hold(high_water),
        }
    }
}

impl IdentifierHolding for DeploymentPhaseEvent {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        high_water.hold_generation(&self.generation_identifier);
        high_water.hold_position(&self.event_log_position);
        Ok(())
    }
}

impl IdentifierHolding for CacheRetentionTransitionEvent {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_generation(&self.generation_identifier);
        high_water.hold_position(&self.event_log_position);
        Ok(())
    }
}

impl IdentifierHolding for ContainerLifecycleRecord {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_position(&self.event_log_position);
        Ok(())
    }
}

impl IdentifierHolding for PhaseReceipt {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_position(&self.event_log_position);
        Ok(())
    }
}

impl IdentifierHolding for DeployJob {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        high_water.hold_generation(&self.generation_identifier);
        self.optional_phase_receipt
            .as_ref()
            .map_or(Ok(()), |receipt| receipt.hold(high_water))
    }
}

impl IdentifierHolding for DeploymentRecord {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        high_water.hold_generation(&self.generation_identifier);
        Ok(())
    }
}

impl IdentifierHolding for DeploymentOutboxRecord {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        self.deployment_phase_event.hold(high_water)
    }
}

/// A transition intent in any state holds the position it reserved, which may
/// not be journalled yet.
impl IdentifierHolding for PendingTransitionIntent {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        high_water.hold_generation(&self.generation_identifier);
        high_water.hold_position(&self.event_log_position);
        Ok(())
    }
}

impl IdentifierHolding for UserEnvironmentRetirementJob {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        high_water.hold_deployment(&self.deployment_identifier);
        high_water.hold_generation(&self.generation_identifier);
        Ok(())
    }
}

/// A Homes report holds its owning deployment, and the generation identifier
/// of each Home it activated, reserved here before any live row records it.
/// The wire identifiers are signed; a negative one is a store fault.
impl IdentifierHolding for DeploymentHomesRecord {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        let owning = u64::try_from(self.homes.deployment_identifier.0).map_err(|_| {
            Error::Invariant("a Homes report's deployment identifier is negative".to_string())
        })?;
        high_water.hold_deployment(&owning.into());
        for report in &self.homes.home_report_vector {
            if let Some(signal_lojix::HomeOutcome::Activated(identifier)) =
                &report.home_outcome_option
            {
                let activated = u64::try_from(identifier.0).map_err(|_| {
                    Error::Invariant("an activated Home's identifier is negative".to_string())
                })?;
                high_water.hold_generation(&activated.into());
            }
        }
        Ok(())
    }
}

/// A set-aside row keeps its source table and key, so it holds what that
/// family's key encodes.
impl IdentifierHolding for crate::quarantine::QuarantinedRow {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        let (key, table) = (self.key.as_str(), self.table.as_str());
        match table {
            LiveGeneration::TABLE => LiveGeneration::hold_key(key, table, key, high_water),
            GcRoot::TABLE => GcRoot::hold_key(key, table, key, high_water),
            EventLogEntry::TABLE => EventLogEntry::hold_key(key, table, key, high_water),
            ContainerLifecycleRecord::TABLE => {
                ContainerLifecycleRecord::hold_key(key, table, key, high_water)
            }
            DeployJob::TABLE => DeployJob::hold_key(key, table, key, high_water),
            DeploymentRecord::TABLE => DeploymentRecord::hold_key(key, table, key, high_water),
            DeploymentOutboxRecord::TABLE => {
                DeploymentOutboxRecord::hold_key(key, table, key, high_water)
            }
            PendingTransitionIntent::TABLE => {
                PendingTransitionIntent::hold_key(key, table, key, high_water)
            }
            UserEnvironmentRetirementJob::TABLE => {
                UserEnvironmentRetirementJob::hold_key(key, table, key, high_water)
            }
            DeploymentHomesRecord::TABLE => {
                DeploymentHomesRecord::hold_key(key, table, key, high_water)
            }
            // The other families hold no identifier of the allocator's.
            _ => {}
        }
        Ok(())
    }
}

/// A set-aside row is stored under `{table}/{key}/{number}`, which encodes no
/// identifier of its own; what it holds comes from the source key it keeps.
impl KeyIdentifying for crate::quarantine::QuarantinedRow {
    const HELD: &'static [IdentifierNamespace] = &[];

    fn identifiers_in_key(_key: &str) -> Option<KeyIdentifiers> {
        None
    }
}
