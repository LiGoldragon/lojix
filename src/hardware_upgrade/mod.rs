//! Lojix 0.28 → 0.29. The old writer knows nothing about a hardware library.
//! Only the offline interpreter can attach one; startup never guesses it.
#[cfg(feature = "tools")]
mod interpretation;
#[cfg(feature = "tools")]
mod inventory;
#[cfg(feature = "tools")]
mod previous;
#[cfg(feature = "tools")]
pub(crate) use interpretation::InterpretingHardware;
#[cfg(feature = "tools")]
pub(crate) use inventory::InspectingHardware;

use crate::horizon_upgrade::{FamilyAddress as _, StoredFamily as _, UncarriedArchive};
use crate::identifier_holding::{
    IdentifierHighWater, IdentifierNamespace, KeyIdentifiers, KeyIdentifying,
};
use crate::ingress::{EmbeddedFamily, HardwareReceipt, HardwareRefusal};
use crate::runtime_model::DeployJob;
use crate::{Error, IdentifierHolding, LojixDirectory, LojixRecord, MatrixDatabase, Result};
use matrix_engine::{EngineRecord, RecordKey, TableReference};
use redb::{ReadTransaction, ReadableTableMetadata as _, TableDefinition};
use rkyv::{Archive, Deserialize, Serialize};

/// The file bytes are retained, not a path into a particular machine. Their
/// SHA-256 and the name chosen for this exact source row travel with them.
#[derive(Archive, Serialize, Deserialize, Clone, Debug, Eq, PartialEq)]
pub(crate) struct LibraryReceipt {
    pub(crate) receipt: HardwareReceipt,
    pub(crate) library_source: Vec<u8>,
}
impl EngineRecord for LibraryReceipt {
    fn record_key(&self) -> RecordKey {
        let id = &self.receipt.hardware_row_identity;
        RecordKey::new(format!(
            "{}/{}",
            id.embedded_family.table(),
            id.stored_key.0
        ))
    }
}
impl LojixRecord for LibraryReceipt {
    const TABLE: &'static str = "hardware-library-receipt";
    const FAMILY: &'static str = "HardwareLibraryReceiptFamily";
    const SCHEMA_HASH: [u8; 32] = [21; 32];
    const ROLE: &'static str = "named hardware libraries retained for interpreted whole rows";
    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.hardware_library_receipts
    }
}

/// A receipt for a deploy job holds the deployment identifier the job's key
/// encodes, through the deploy job's own key parse; a configuration receipt
/// holds none. Its interpreted row carries its own identifiers, so a receipt
/// marks nothing unrecovered.
impl IdentifierHolding for LibraryReceipt {
    fn hold(&self, high_water: &mut IdentifierHighWater) -> Result<()> {
        let identity = &self.receipt.hardware_row_identity;
        match identity.embedded_family {
            EmbeddedFamily::DeployJob => {
                DeployJob::hold_encoded(&identity.stored_key.0, high_water);
            }
            EmbeddedFamily::NexusConfiguration => {}
        }
        Ok(())
    }
}

/// The key is `{source table}/{source key}`; a deploy-job receipt's source key
/// is the deploy job's own key.
impl KeyIdentifying for LibraryReceipt {
    const HELD: &'static [IdentifierNamespace] = &[];

    fn identifiers_in_key(key: &str) -> Option<KeyIdentifiers> {
        let (table, source_key) = key.split_once('/')?;
        if table == EmbeddedFamily::DeployJob.table() {
            DeployJob::identifiers_in_key(source_key)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Fresh,
    Released028,
    Released030,
    Current,
}

const FAMILIES: [EmbeddedFamily; 2] = [
    EmbeddedFamily::DeployJob,
    EmbeddedFamily::NexusConfiguration,
];

trait PhysicalRows {
    fn has_rows(&self, table: &str) -> std::result::Result<bool, HardwareRefusal>;
    fn hardware_layout(&self) -> std::result::Result<Layout, HardwareRefusal>;
}
impl PhysicalRows for ReadTransaction {
    fn has_rows(&self, name: &str) -> std::result::Result<bool, HardwareRefusal> {
        match self.open_table(TableDefinition::<String, &[u8]>::new(name)) {
            Ok(rows) => Ok(!rows
                .is_empty()
                .map_err(|_| HardwareRefusal::UnreadableStore)?),
            Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
            Err(_) => Err(HardwareRefusal::InvalidStore),
        }
    }
    fn hardware_layout(&self) -> std::result::Result<Layout, HardwareRefusal> {
        if self.has_rows(UncarriedArchive::TABLE)? {
            return Err(HardwareRefusal::Requires028Interpreter);
        }
        for (name, identity) in [
            (
                UncarriedArchive::TABLE,
                UncarriedArchive::descriptor().family_identity(),
            ),
            (
                LibraryReceipt::TABLE,
                LibraryReceipt::descriptor().family_identity(),
            ),
        ] {
            match self
                .registration(name)
                .map_err(|_| HardwareRefusal::InvalidStore)?
            {
                Some(entry) if entry.identity() != &identity => {
                    return Err(HardwareRefusal::UnsupportedFamily);
                }
                None if self.has_rows(name)? => return Err(HardwareRefusal::UnsupportedFamily),
                _ => {}
            }
        }
        let mut layouts = [Layout::Fresh; 2];
        for (family, layout) in FAMILIES.iter().zip(&mut layouts) {
            *layout = match self
                .registration(family.table())
                .map_err(|_| HardwareRefusal::InvalidStore)?
            {
                Some(reg) if reg.identity() == &family.previous028_identity() => {
                    Layout::Released028
                }
                Some(reg) if reg.identity() == &family.previous030_identity() => {
                    Layout::Released030
                }
                Some(reg) if reg.identity() == &family.current_identity() => Layout::Current,
                Some(reg) if reg.identity() == &family.reused_identity() => {
                    return Err(HardwareRefusal::Requires028Interpreter);
                }
                Some(_) => return Err(HardwareRefusal::UnsupportedFamily),
                None if self.has_rows(family.table())? => {
                    return Err(HardwareRefusal::Requires028Interpreter);
                }
                None => Layout::Fresh,
            };
        }
        match layouts {
            [Layout::Released028, Layout::Released028]
                if !self.has_rows(LibraryReceipt::TABLE)? =>
            {
                Ok(Layout::Released028)
            }
            [Layout::Released028, _] | [_, Layout::Released028] => {
                Err(HardwareRefusal::UnsupportedFamily)
            }
            [Layout::Released030, Layout::Released030] => Ok(Layout::Released030),
            [Layout::Released030, _] | [_, Layout::Released030] => {
                Err(HardwareRefusal::UnsupportedFamily)
            }
            [Layout::Current, Layout::Current] => Ok(Layout::Current),
            // Registration of a fresh store may have stopped between families.
            _ => Ok(Layout::Fresh),
        }
    }
}

pub(crate) trait AdmittingHardwareStore {
    fn admit_hardware_store(&self) -> Result<()>;
}
impl AdmittingHardwareStore for MatrixDatabase {
    fn admit_hardware_store(&self) -> Result<()> {
        match self
            .storage_reader()
            .read(|tx| Ok(tx.hardware_layout()))
            .map_err(matrix_engine::Error::from)?
        {
            Ok(Layout::Fresh | Layout::Current) => Ok(()),
            Ok(Layout::Released028 | Layout::Released030) => Err(Error::HardwareInterpretation(
                HardwareRefusal::ColdInterpretationRequired,
            )),
            Err(reason) => Err(Error::HardwareInterpretation(reason)),
        }
    }
}
