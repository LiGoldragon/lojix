//! The released Lojix 0.28.0 whole-row writer (ea66740a), with Horizon
//! 0.24 (df4e4f5d). Only the paths to changed archive types are frozen here;
//! leaves shared unchanged by both writers keep their own types.
mod configuration;
mod horizon;
mod job;
mod users;

#[cfg(test)]
#[path = "../../../tests/fixtures/whole024/whole_rows.rs"]
mod tests;

pub(super) type Configuration = configuration::Configuration<horizon::HorizonDefinition>;
pub(super) type Job = job::Job<horizon::HorizonDefinition>;
pub(super) type Configuration030 =
    configuration::Configuration<horizon_lib_pre_throttling_removal::HorizonDefinition>;
pub(super) type Job030 = job::Job<horizon_lib_pre_throttling_removal::HorizonDefinition>;

use horizon_lib::HardwareLibrary;

#[derive(Debug)]
pub(super) enum CarryRefusal {
    MissingLibrary,
    UnresolvableHorizon(String),
}

pub(super) trait PredecessorRow {
    type Current;
    fn key(&self) -> String;
    fn has_horizon(&self) -> bool;
    fn convert(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal>;
}

/// Attach the supplied context exactly where a predecessor carries a Horizon.
/// Absent submissions and absent definitions do not require a decision.
trait CarryWithLibrary {
    type Current;
    fn carry(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal>;
}

impl<T: CarryWithLibrary> CarryWithLibrary for Option<T> {
    type Current = Option<T::Current>;

    fn carry(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        self.map(|value| value.carry(library)).transpose()
    }
}

/// Only the frozen 0.30 writer's types can name the retired case. The typed
/// edit happens in that library before the canonical document crosses into
/// the new schema. The offline reader is the only caller.
impl CarryWithLibrary for horizon_lib_pre_throttling_removal::HorizonDefinition {
    type Current = horizon_lib::HorizonDefinition;

    fn carry(mut self, _: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        use datom_codec::Datomizable as _;
        use horizon_lib::DatomDecoding as _;
        use protos::{Compactable as _, Protosizable as _};

        for rule in &mut self.hardware_library.hardware_rule_vector {
            rule.hardware_fix_vector.retain(|fix| {
                *fix != horizon_lib_pre_throttling_removal::HardwareFix::NeedsIntelThrottlingFix
            });
        }
        Self::Current::decode(&self.datomize(vec![]).protosize().compact())
            .map_err(|fault| CarryRefusal::UnresolvableHorizon(fault.to_string()))
    }
}
