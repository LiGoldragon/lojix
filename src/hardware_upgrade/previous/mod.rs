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

pub(super) use configuration::Configuration;
pub(super) use job::Job;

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
