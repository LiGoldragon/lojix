//! Rows that no longer decode under the current schema are moved aside when
//! the store opens, never served and never allowed to stop the Nexus.
//!
//! A schema change in a type a stored row carries — a `HorizonDefinition`
//! inside a deploy-job submission or the Nexus configuration's test defaults —
//! leaves rows archived in the earlier layout. Reading such a row as the
//! current type fails, and before this module one such row refused the whole
//! store at startup. Now each row of every family is read by itself; a row
//! that decodes stays where it is, and any other row is moved, in one atomic
//! commit with its retraction, into the `quarantined-row` family, which keeps
//! its table, its stored key, its original archive bytes and the decode error.
//! Nothing carries an earlier layout forward: a quarantined row is kept only
//! as evidence, and the Nexus serves what remains.

use matrix_engine::{EngineRecord, QueryPlan, RecordKey, TableName, TableReference};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use crate::identifier_holding::CanonicalIdentifier as _;
use crate::runtime_model::{
    ContainerLifecycleRecord, DeployJob, DeploymentOutboxRecord, DeploymentRecord, EventLogEntry,
    GcRoot, IdentifierAllocation, LiveGeneration, PendingTransitionIntent, StoredTestRun,
    UserEnvironmentRetirementJob,
};
use crate::{
    LojixDirectory, LojixRecord, NexusConfigurationRecord, Result, Store, TargetTools,
    TargetToolsRecord,
};

/// One stored row moved out of its family because it did not decode under the
/// current schema. It is evidence, not state: nothing reads it back as the
/// record it once was.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq, Eq)]
pub struct QuarantinedRow {
    /// The family table the row was found in, such as `deploy-job`.
    pub table: String,
    /// The row's stored key in that table.
    pub key: String,
    /// 1 for the first row of this table and key set aside, then 2, ...
    pub quarantine_number: u64,
    /// The row's original archive bytes, unchanged.
    pub archive: Vec<u8>,
    /// Why the current schema did not read it.
    pub decode_error: String,
}

impl EngineRecord for QuarantinedRow {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(format!(
            "{}/{}/{}",
            self.table, self.key, self.quarantine_number
        ))
    }
}

/// The row a set-aside row was: the family table it was found in and its
/// stored key there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuarantineSource<'row> {
    pub table: &'row str,
    pub key: &'row str,
}

/// The source a set-aside row's value names.
impl<'row> From<&'row QuarantinedRow> for QuarantineSource<'row> {
    fn from(row: &'row QuarantinedRow) -> Self {
        Self {
            table: &row.table,
            key: &row.key,
        }
    }
}

/// A set-aside row's physical key read back: the source it names and its
/// number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QuarantineKey<'row> {
    pub(crate) source: QuarantineSource<'row>,
    pub(crate) number: u64,
}

/// The inverse of `QuarantinedRow::record_key`, beside it.
pub(crate) trait QuarantineKeyReading<'row>: Sized {
    /// The source and number `{table}/{key}/{number}` names, or `None` when
    /// the key is not in that format. A table name holds no `/`; a source key
    /// may, as a hardware receipt's does.
    fn parse(physical_key: &'row str) -> Option<Self>;
}

impl<'row> QuarantineKeyReading<'row> for QuarantineKey<'row> {
    fn parse(physical_key: &'row str) -> Option<Self> {
        let (table, rest) = physical_key.split_once('/')?;
        let (key, number) = rest.rsplit_once('/')?;
        Some(Self {
            source: QuarantineSource { table, key },
            number: number.canonical_identifier()?,
        })
    }
}

impl LojixRecord for QuarantinedRow {
    const TABLE: &'static str = "quarantined-row";
    const FAMILY: &'static str = "QuarantinedRowFamily";
    const SCHEMA_HASH: [u8; 32] = [13; 32];
    const ROLE: &'static str = "rows set aside because they no longer decode";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.quarantined_rows
    }
}

/// The line the Nexus logs for each row it set aside while opening.
impl std::fmt::Display for QuarantinedRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "RowQuarantined.{{ {} {} «{}» }}",
            self.table, self.key, self.decode_error
        )
    }
}

/// A family row named to the engine only so that a row no schema reads can be
/// retracted. Its archive is empty, so it checks against any bytes; it is
/// never asserted and never read for content. An exception to typed rows,
/// taken only for moving such a row aside.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnreadRow;

/// What opening a store did beyond resuming it: the rows it set aside,
/// whether it had to rebuild the Nexus configuration row because the stored
/// one was among them, the allocator it rebuilt, and the target tools it
/// seeded a store from before 0.27 with.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StoreOpening {
    /// The `.memory` store this open upgraded into the Matrix file, if it did.
    pub suffix_upgrade: Option<matrix_engine::SuffixUpgrade>,
    pub quarantined_rows: Vec<QuarantinedRow>,
    pub configuration_rebuilt: bool,
    pub interpretation_cases: Vec<crate::horizon_upgrade::InterpretationCase>,
    /// The tools a store that existed before 0.27 was given at this open;
    /// `None` for a store that had them, and for a store this open created.
    pub target_tools_upgrade: Option<TargetTools>,
    /// Whether this open carried a 0.27 to 0.29 target-tools row to the
    /// six-tool row.
    pub target_tools_carrying: crate::target_tools_upgrade::TargetToolsCarrying,
    /// The allocator this open rebuilt, and the rows whose identifiers it
    /// could not recover; `None` when the allocator row was present.
    pub identifier_rebuild: Option<crate::identifier_holding::IdentifierRebuild>,
}

/// What the open that produced a store did beyond resuming it.
pub trait OpenedStore {
    fn opening(&self) -> &StoreOpening;
}

impl OpenedStore for Store {
    fn opening(&self) -> &StoreOpening {
        &self.opening
    }
}

/// The lines an opening says, one per event, in the order they happened.
pub trait OpeningReport {
    fn report_lines(&self) -> Vec<String>;
}

impl OpeningReport for StoreOpening {
    fn report_lines(&self) -> Vec<String> {
        let mut lines: Vec<String> = self
            .suffix_upgrade
            .iter()
            .map(|upgrade| {
                format!(
                    "StoreUpgraded.{{ {} {} {} }}",
                    upgrade.legacy_path().display(),
                    upgrade.matrix_path().display(),
                    upgrade.bytes()
                )
            })
            .collect();
        lines.extend(self.quarantined_rows.iter().map(ToString::to_string));
        lines.extend(
            self.interpretation_cases
                .iter()
                .map(|case| format!("InterpretationRequired {case:?}")),
        );
        if self.configuration_rebuilt {
            lines.push(format!(
                "NexusConfigurationRebuilt.{{ {} BuiltIn }}",
                NexusConfigurationRecord::TABLE
            ));
        }
        if let Some(rebuild) = &self.identifier_rebuild {
            lines.push(format!(
                "IdentifierAllocationRebuilt.{{ {} {} {} }}",
                rebuild.allocation.next_deployment_identifier,
                rebuild.allocation.next_generation_identifier,
                rebuild.allocation.next_event_log_position,
            ));
            lines.extend(rebuild.unrecovered_rows.iter().map(ToString::to_string));
            lines.extend(rebuild.key_disagreements.iter().map(ToString::to_string));
        }
        if matches!(
            self.target_tools_carrying,
            crate::target_tools_upgrade::TargetToolsCarrying::Carried
        ) {
            lines.push(format!(
                "TargetToolsCarried.{{ {} }}",
                crate::TargetToolsRecord::TABLE
            ));
        }
        if let Some(tools) = &self.target_tools_upgrade {
            let path = |path: Option<&String>| path.map_or("None", String::as_str).to_owned();
            lines.push(format!(
                "TargetToolsUpgraded.{{ {} {} {} {} {} {} }}",
                path(tools.loginctl_path_option.as_ref().map(|tool| &tool.0)),
                path(tools.systemd_run_path_option.as_ref().map(|tool| &tool.0)),
                path(tools.bash_path_option.as_ref().map(|tool| &tool.0)),
                path(tools.systemctl_path_option.as_ref().map(|tool| &tool.0)),
                path(tools.runuser_path_option.as_ref().map(|tool| &tool.0)),
                path(tools.nix_env_path_option.as_ref().map(|tool| &tool.0)),
            ));
        }
        lines
    }
}

/// Setting aside, at open, every stored row the current schema does not read.
pub trait RowQuarantine {
    /// Read every row of every family by itself and move each one that does
    /// not decode into the quarantine family. Answers with the rows this call
    /// moved; a store with none answers empty and writes nothing.
    fn quarantine_undecodable_rows(&self) -> Result<Vec<QuarantinedRow>>;

    /// The same, for one family.
    fn quarantine_undecodable<Record: LojixRecord>(&self) -> Result<Vec<QuarantinedRow>>
    where
        Record::Archived: RkyvDeserialize<Record, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>
            + for<'validation> rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'validation>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >;

    /// Every row of one table as its stored key and archive bytes, read
    /// through the engine's read-only storage reader. Reading the archive
    /// undecoded is an exception taken only here: it is how a row that no
    /// schema reads is found and kept whole.
    fn stored_archives(&self, table: &'static str) -> Result<Vec<(String, Vec<u8>)>>;

    /// Every row set aside so far, by this open and earlier ones.
    fn quarantined_rows(&self) -> Result<Vec<QuarantinedRow>>;

    /// The number the next row of `source` is set aside under: the smallest
    /// number from 1 that no set-aside row takes for that source, by its
    /// physical key or by its value. The key the row is stored under is then
    /// free, and no stored number, however large, leaves none.
    fn next_quarantine_number(&self, source: QuarantineSource<'_>) -> Result<u64>;
}

impl RowQuarantine for Store {
    fn quarantine_undecodable_rows(&self) -> Result<Vec<QuarantinedRow>> {
        let mut moved = Vec::new();
        moved.extend(self.quarantine_undecodable::<LiveGeneration>()?);
        moved.extend(self.quarantine_undecodable::<GcRoot>()?);
        moved.extend(self.quarantine_undecodable::<EventLogEntry>()?);
        moved.extend(self.quarantine_undecodable::<ContainerLifecycleRecord>()?);
        moved.extend(self.quarantine_undecodable::<DeployJob>()?);
        moved.extend(self.quarantine_undecodable::<StoredTestRun>()?);
        moved.extend(self.quarantine_undecodable::<DeploymentRecord>()?);
        moved.extend(self.quarantine_undecodable::<IdentifierAllocation>()?);
        moved.extend(self.quarantine_undecodable::<DeploymentOutboxRecord>()?);
        moved.extend(self.quarantine_undecodable::<PendingTransitionIntent>()?);
        moved.extend(self.quarantine_undecodable::<UserEnvironmentRetirementJob>()?);
        moved.extend(self.quarantine_undecodable::<NexusConfigurationRecord>()?);
        moved.extend(self.quarantine_undecodable::<TargetToolsRecord>()?);
        moved.extend(self.quarantine_undecodable::<crate::TargetLayoutRecord>()?);
        moved.extend(self.quarantine_undecodable::<crate::DeploymentHomesRecord>()?);
        moved.extend(self.quarantine_undecodable::<crate::hardware_upgrade::LibraryReceipt>()?);
        Ok(moved)
    }

    fn quarantine_undecodable<Record: LojixRecord>(&self) -> Result<Vec<QuarantinedRow>>
    where
        Record::Archived: RkyvDeserialize<Record, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>
            + for<'validation> rkyv::bytecheck::CheckBytes<
                rkyv::rancor::Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'validation>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let mut moved = Vec::new();
        for (key, archive) in self.stored_archives(Record::TABLE)? {
            let Err(decode_error) = rkyv::from_bytes::<Record, rkyv::rancor::Error>(&archive)
            else {
                continue;
            };
            let quarantine_number = self.next_quarantine_number(QuarantineSource {
                table: Record::TABLE,
                key: &key,
            })?;
            let row = QuarantinedRow {
                table: Record::TABLE.to_string(),
                key: key.clone(),
                quarantine_number,
                archive,
                decode_error: decode_error.to_string(),
            };
            let unread = TableReference::<UnreadRow>::new(TableName::new(Record::TABLE));
            self.database.commit_atomic(
                self.database
                    .begin_atomic_commit()
                    .retract(unread, RecordKey::new(key))
                    .assert(self.directory.quarantined_rows, row.clone()),
            )?;
            moved.push(row);
        }
        Ok(moved)
    }

    fn stored_archives(&self, table: &'static str) -> Result<Vec<(String, Vec<u8>)>> {
        let definition = redb::TableDefinition::<String, &[u8]>::new(table);
        Ok(self
            .database
            .storage_reader()
            .read(|transaction| {
                let table = match transaction.open_table(definition) {
                    Ok(table) => table,
                    Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
                    Err(error) => return Err(error.into()),
                };
                let mut rows = Vec::new();
                for entry in redb::ReadableTable::iter(&table)? {
                    let (key, archive) = entry?;
                    rows.push((key.value(), archive.value().to_vec()));
                }
                Ok(rows)
            })
            .map_err(matrix_engine::Error::from)?)
    }

    fn next_quarantine_number(&self, source: QuarantineSource<'_>) -> Result<u64> {
        let mut taken: std::collections::BTreeSet<u64> = self
            .stored_archives(QuarantinedRow::TABLE)?
            .iter()
            .filter_map(|(physical_key, _)| {
                QuarantineKey::parse(physical_key)
                    .filter(|parsed| parsed.source == source)
                    .map(|parsed| parsed.number)
            })
            .collect();
        taken.extend(
            self.quarantined_rows()?
                .iter()
                .filter(|row| QuarantineSource::from(*row) == source)
                .map(|row| row.quarantine_number),
        );
        // The taken numbers ascend; the first gap from 1 is free. A store
        // holds fewer rows than there are numbers, so a gap is always there.
        let mut free = 1;
        for number in taken {
            if number == free {
                free += 1;
            } else if number > free {
                break;
            }
        }
        Ok(free)
    }

    fn quarantined_rows(&self) -> Result<Vec<QuarantinedRow>> {
        Ok(self
            .database
            .match_records(QueryPlan::all(self.directory.quarantined_rows))?
            .records()
            .to_vec())
    }
}
