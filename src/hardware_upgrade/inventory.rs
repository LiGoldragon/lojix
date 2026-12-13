//! An inventory is an observation of the cold file, never a Matrix register
//! or a trial startup. Catalog identity is checked before choosing a decoder.
use super::{
    FAMILIES, Layout, LibraryReceipt, PhysicalRows,
    previous::{self, PredecessorRow as _},
};
use crate::horizon_upgrade::FamilyAddress as _;
use crate::ingress::*;
use crate::inspection::{META_TABLE, SCHEMA_VERSION_KEY};
use crate::{
    LOJIX_SCHEMA_VERSION, LojixRecord as _, NexusConfigurationRecord, Result,
    runtime_model::DeployJob,
};
use horizon_lib::{DatomDecoding as _, HardwareLibrary};
use matrix_engine::EngineRecord as _;
use redb::{ReadTransaction, ReadableDatabase as _, ReadableTable as _, TableDefinition};
use sha2::{Digest as _, Sha256};
use std::path::Path;

pub(super) type Observation<T> = std::result::Result<T, HardwareRefusal>;

pub(super) trait WholeArchive {
    fn sha256(&self) -> String;
}
impl WholeArchive for [u8] {
    fn sha256(&self) -> String {
        format!("{:x}", Sha256::digest(self))
    }
}

pub(super) trait IdentifiesWriter {
    fn identify(&self) -> Observation<Layout>;
}
impl IdentifiesWriter for HardwareWriter {
    fn identify(&self) -> Observation<Layout> {
        match self {
            Self::Released028 => Ok(Layout::Released028),
            Self::Released030 => Ok(Layout::Released030),
            Self::Preview025 => Err(HardwareRefusal::Preview025),
            Self::Preview026 => Err(HardwareRefusal::Preview026),
            Self::Unknown => Err(HardwareRefusal::UnknownWriter),
        }
    }
}

pub(super) enum FrozenRow {
    Job(Box<previous::Job>),
    Configuration(Box<previous::Configuration>),
    Job030(Box<previous::Job030>),
    Configuration030(Box<previous::Configuration030>),
}
pub(super) trait ReadingFrozenRow: Sized {
    fn decode(layout: Layout, id: &HardwareRowIdentity, bytes: &[u8]) -> Observation<Self>;
    fn need(&self) -> HardwareNeed;
}
impl ReadingFrozenRow for FrozenRow {
    fn decode(layout: Layout, id: &HardwareRowIdentity, bytes: &[u8]) -> Observation<Self> {
        let invalid = |_| HardwareRefusal::InvalidArchive(id.clone());
        let row = match (layout, &id.embedded_family) {
            (Layout::Released028, EmbeddedFamily::DeployJob) => Self::Job(Box::new(
                rkyv::from_bytes::<_, rkyv::rancor::Error>(bytes).map_err(invalid)?,
            )),
            (Layout::Released028, EmbeddedFamily::NexusConfiguration) => Self::Configuration(
                Box::new(rkyv::from_bytes::<_, rkyv::rancor::Error>(bytes).map_err(invalid)?),
            ),
            (Layout::Released030, EmbeddedFamily::DeployJob) => Self::Job030(Box::new(
                rkyv::from_bytes::<_, rkyv::rancor::Error>(bytes).map_err(invalid)?,
            )),
            (Layout::Released030, EmbeddedFamily::NexusConfiguration) => Self::Configuration030(
                Box::new(rkyv::from_bytes::<_, rkyv::rancor::Error>(bytes).map_err(invalid)?),
            ),
            _ => return Err(HardwareRefusal::UnsupportedFamily),
        };
        let key = match &row {
            Self::Job(j) => j.key(),
            Self::Configuration(c) => c.key(),
            Self::Job030(j) => j.key(),
            Self::Configuration030(c) => c.key(),
        };
        if key != id.stored_key.0 {
            return Err(HardwareRefusal::KeyMismatch(id.clone()));
        }
        Ok(row)
    }
    fn need(&self) -> HardwareNeed {
        match self {
            Self::Job(j) if j.has_horizon() => HardwareNeed::LibraryRequired,
            Self::Configuration(c) if c.has_horizon() => HardwareNeed::LibraryRequired,
            Self::Job030(j) if j.has_horizon() => HardwareNeed::EmbeddedLibrary,
            Self::Configuration030(c) if c.has_horizon() => HardwareNeed::EmbeddedLibrary,
            _ => HardwareNeed::NoHorizon,
        }
    }
}
pub(super) struct ColdInventory {
    pub(super) layout: Layout,
    pub(super) rows: Vec<(HardwareRowIdentity, FrozenRow)>,
    receipts: Vec<HardwareReceipt>,
}
pub(super) trait Inventorying: Sized {
    fn report(&self) -> HardwareInventory;
    fn read(path: &Path) -> Observation<Self>;
    fn checked_writer(self, writer: Layout) -> Observation<Self>;
}
impl Inventorying for ColdInventory {
    fn report(&self) -> HardwareInventory {
        HardwareInventory {
            hardware_row_observation_vector: self
                .rows
                .iter()
                .map(|(id, row)| HardwareRowObservation {
                    hardware_row_identity: id.clone(),
                    hardware_need: row.need(),
                })
                .collect(),
            hardware_receipt_vector: self.receipts.clone(),
        }
    }
    fn checked_writer(self, writer: Layout) -> Observation<Self> {
        if self.layout == writer || self.layout == Layout::Current {
            Ok(self)
        } else {
            Err(HardwareRefusal::UnsupportedFamily)
        }
    }
    fn read(path: &Path) -> Observation<Self> {
        let db = redb::ReadOnlyDatabase::open(path).map_err(|fault| match fault {
            redb::DatabaseError::DatabaseAlreadyOpen => HardwareRefusal::WriterHoldingFile,
            redb::DatabaseError::UpgradeRequired(_) => HardwareRefusal::UnsupportedSchema,
            redb::DatabaseError::Storage(redb::StorageError::Corrupted(_)) => {
                HardwareRefusal::InvalidStore
            }
            _ => HardwareRefusal::UnreadableStore,
        })?;
        let tx = db
            .begin_read()
            .map_err(|_| HardwareRefusal::UnreadableStore)?;
        let meta = tx
            .open_table(META_TABLE)
            .map_err(|_| HardwareRefusal::InvalidStore)?;
        let schema = meta
            .get(SCHEMA_VERSION_KEY)
            .map_err(|_| HardwareRefusal::UnreadableStore)?
            .ok_or(HardwareRefusal::InvalidStore)?;
        if schema.value() != u64::from(LOJIX_SCHEMA_VERSION.value()) {
            return Err(HardwareRefusal::UnsupportedSchema);
        }
        let layout = tx.hardware_layout()?;
        if layout == Layout::Fresh {
            return Err(HardwareRefusal::UnsupportedFamily);
        }
        let mut rows = Vec::new();
        for family in FAMILIES {
            tx.visit(family.table(), |key, bytes| {
                let id = HardwareRowIdentity {
                    embedded_family: family.clone(),
                    stored_key: StoredKey(key),
                    archive_sha256: ArchiveSha256(bytes.sha256()),
                };
                match layout {
                    Layout::Released028 | Layout::Released030 => {
                        let old = FrozenRow::decode(layout, &id, bytes)?;
                        rows.push((id, old));
                    }
                    Layout::Current => {
                        let invalid = |_| HardwareRefusal::InvalidArchive(id.clone());
                        let key = match family {
                            EmbeddedFamily::DeployJob => {
                                rkyv::from_bytes::<DeployJob, rkyv::rancor::Error>(bytes)
                                    .map_err(invalid)?
                                    .record_key()
                            }
                            EmbeddedFamily::NexusConfiguration => {
                                rkyv::from_bytes::<NexusConfigurationRecord, rkyv::rancor::Error>(
                                    bytes,
                                )
                                .map_err(invalid)?
                                .record_key()
                            }
                        };
                        if key.to_owned_string() != id.stored_key.0 {
                            return Err(HardwareRefusal::KeyMismatch(id));
                        }
                    }
                    Layout::Fresh => return Err(HardwareRefusal::UnsupportedFamily),
                }
                Ok(())
            })?;
        }
        let mut receipts = Vec::new();
        tx.visit(LibraryReceipt::TABLE, |key, bytes| {
            let evidence = rkyv::from_bytes::<LibraryReceipt, rkyv::rancor::Error>(bytes)
                .map_err(|_| HardwareRefusal::InvalidStore)?;
            if evidence.record_key().to_owned_string() != key {
                return Err(HardwareRefusal::KeyMismatch(
                    evidence.receipt.hardware_row_identity,
                ));
            }
            evidence.verify_receipt()?;
            receipts.push(evidence.receipt);
            Ok(())
        })?;
        Ok(Self {
            layout,
            rows,
            receipts,
        })
    }
}
pub(super) trait DecodingLibrary {
    fn decode(&self) -> Observation<HardwareLibrary>;
    fn verify_receipt(&self) -> Observation<()>;
    fn verified_text(&self) -> Observation<&str>;
    fn invalid_library(&self) -> HardwareRefusal;
}
impl DecodingLibrary for LibraryReceipt {
    fn invalid_library(&self) -> HardwareRefusal {
        HardwareRefusal::InvalidLibrary(self.receipt.hardware_row_identity.clone())
    }

    fn verified_text(&self) -> Observation<&str> {
        if self.receipt.hardware_library_name.0.trim().is_empty()
            || self.library_source.sha256() != self.receipt.library_sha256.0
        {
            return Err(self.invalid_library());
        }
        std::str::from_utf8(&self.library_source).map_err(|_| self.invalid_library())
    }

    fn decode(&self) -> Observation<HardwareLibrary> {
        let lib =
            HardwareLibrary::decode(self.verified_text()?).map_err(|_| self.invalid_library())?;
        if lib.model_identity_vector.is_empty() && lib.hardware_rule_vector.is_empty() {
            return Err(self.invalid_library());
        }
        Ok(lib)
    }

    fn verify_receipt(&self) -> Observation<()> {
        use horizon_lib_pre_throttling_removal::DatomDecoding as _;
        let source =
            horizon_lib_pre_throttling_removal::HardwareLibrary::decode(self.verified_text()?)
                .map_err(|_| self.invalid_library())?;
        if source.model_identity_vector.is_empty() && source.hardware_rule_vector.is_empty() {
            return Err(self.invalid_library());
        }
        Ok(())
    }
}

trait VisitingRows {
    fn visit(
        &self,
        name: &str,
        visit: impl FnMut(String, &[u8]) -> Observation<()>,
    ) -> Observation<()>;
}
impl VisitingRows for ReadTransaction {
    fn visit(
        &self,
        name: &str,
        mut visit: impl FnMut(String, &[u8]) -> Observation<()>,
    ) -> Observation<()> {
        let table = match self.open_table(TableDefinition::<String, &[u8]>::new(name)) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(()),
            Err(_) => return Err(HardwareRefusal::InvalidStore),
        };
        for row in table.iter().map_err(|_| HardwareRefusal::UnreadableStore)? {
            let (key, bytes) = row.map_err(|_| HardwareRefusal::UnreadableStore)?;
            visit(key.value(), bytes.value())?;
        }
        Ok(())
    }
}

pub(crate) trait InspectingHardware {
    fn inspect(&self) -> Result<HardwareOutcome>;
}
impl InspectingHardware for InspectHardware {
    fn inspect(&self) -> Result<HardwareOutcome> {
        Ok(
            match self.hardware_writer.identify().and_then(|writer| {
                ColdInventory::read(Path::new(&self.store_path.0))?.checked_writer(writer)
            }) {
                Ok(inventory) => HardwareOutcome::Inventoried(inventory.report()),
                Err(reason) => HardwareOutcome::Refused(reason),
            },
        )
    }
}
