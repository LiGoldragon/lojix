//! Catalog addresses shared by the inspector and the startup boundary.
//! The interpreter of the older, reused addresses is the released 0.28 binary.
pub use crate::ingress::{EmbeddedFamily, InterpretationCase};
use crate::{
    Error, LojixDirectory, LojixRecord, NexusConfigurationRecord, Result, runtime_model::DeployJob,
};
use matrix_engine::{
    EngineRecord, FamilyIdentity, FamilyName, RecordKey, SchemaHash, TableName, TableReference,
};
use redb::{ReadTransaction, TableDefinition};
use rkyv::{Archive, Deserialize, Serialize};

pub(crate) trait FamilyAddress {
    fn current_identity(&self) -> FamilyIdentity;
    fn table(&self) -> &'static str;
    fn reused_identity(&self) -> FamilyIdentity;
    fn previous028_identity(&self) -> FamilyIdentity;
    fn previous030_identity(&self) -> FamilyIdentity;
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
        let hash = match self {
            Self::DeployJob => 5,
            Self::NexusConfiguration => 12,
        };
        FamilyIdentity::new(
            FamilyName::new(self.current_identity().family().as_str()),
            SchemaHash::new([hash; 32]),
            TableName::new(self.table()),
        )
    }
    fn previous030_identity(&self) -> FamilyIdentity {
        let hash = match self {
            Self::DeployJob => 19,
            Self::NexusConfiguration => 20,
        };
        FamilyIdentity::new(
            FamilyName::new(self.current_identity().family().as_str()),
            SchemaHash::new([hash; 32]),
            TableName::new(self.table()),
        )
    }
    fn previous028_identity(&self) -> FamilyIdentity {
        let hash = match self {
            Self::DeployJob => 16,
            Self::NexusConfiguration => 17,
        };
        FamilyIdentity::new(
            FamilyName::new(self.current_identity().family().as_str()),
            SchemaHash::new([hash; 32]),
            TableName::new(self.table()),
        )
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

/// Matrix's catalog is read, never registered, by the offline enumerator.
pub(crate) const CATALOG: TableDefinition<&str, &[u8]> =
    TableDefinition::new("__memory_engine_catalog");
