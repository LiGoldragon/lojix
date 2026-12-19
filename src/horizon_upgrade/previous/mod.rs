//! The last pre-train archive. The family tags do not, by themselves,
//! identify this writer. Selection is separate from typed conversion.
mod canonicalizing;
mod configuration;
mod job;
mod writer_021;

use canonicalizing::Canonicalizing as _;
use rkyv::{Archive, Deserialize, Serialize};

pub(super) use configuration::ConfigurationRow;
pub(super) use job::DeployJob;

/// Carry a checked old value into the current type without serializing
/// through an intermediate text or reinterpreting old memory.
pub(super) trait Carry<Current> {
    fn carry(self) -> Current;
}
impl<T: Carry<U>, U> Carry<Option<U>> for Option<T> {
    fn carry(self) -> Option<U> {
        self.map(Carry::carry)
    }
}
impl<T: Carry<U>, U> Carry<Vec<U>> for Vec<T> {
    fn carry(self) -> Vec<U> {
        self.into_iter().map(Carry::carry).collect()
    }
}
impl Carry<String> for String {
    fn carry(self) -> String {
        self
    }
}
impl Carry<u64> for u64 {
    fn carry(self) -> u64 {
        self
    }
}
impl Carry<horizon_lib::HorizonDefinition> for writer_021::HorizonDefinition {
    fn carry(self) -> horizon_lib::HorizonDefinition {
        self.canonicalize()
    }
}

impl Carry<crate::runtime_model::DeploymentHorizon> for writer_021::HorizonDefinition {
    fn carry(self) -> crate::runtime_model::DeploymentHorizon {
        crate::runtime_model::DeploymentHorizon::Definition(self.canonicalize())
    }
}
