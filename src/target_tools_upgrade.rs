//! Lojix 0.29 → 0.30: the target-tools row gains systemctl, runuser and
//! nix-env. The three-tool row 0.27 to 0.29 wrote is carried on open, each of
//! the three it carries as it was and each new tool unset; nothing decides
//! anything, so the edge is the engine's pure one.
use crate::{Error, LojixRecord, MatrixDatabase, Result, TargetTools, TargetToolsRecord};
use matrix_engine::{
    Decision, MatrixDefinition, MatrixUpgrades as _, MatrixVersion, SchemaHash, UpgradeFrom,
    UpgradeOutcome,
};
use meta_signal_lojix::{BashPath, LoginctlPath, SystemdRunPath};
use rkyv::{Archive, Deserialize, Serialize};

/// The target-tools row as 0.27 to 0.29 wrote it, in its released field order,
/// under the family identity [15].
#[derive(Archive, Serialize, Deserialize, Clone)]
pub(crate) struct PreviousTargetToolsRecord {
    tools: PreviousTargetTools,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct PreviousTargetTools {
    loginctl_path_option: Option<LoginctlPath>,
    systemd_run_path_option: Option<SystemdRunPath>,
    bash_path_option: Option<BashPath>,
}

impl MatrixDefinition for PreviousTargetToolsRecord {
    fn matrix_version() -> MatrixVersion {
        MatrixVersion::new(29)
    }
    fn schema_hash() -> SchemaHash {
        SchemaHash::new([15; 32])
    }
}

impl MatrixDefinition for TargetToolsRecord {
    fn matrix_version() -> MatrixVersion {
        MatrixVersion::new(30)
    }
    fn schema_hash() -> SchemaHash {
        SchemaHash::new(<Self as LojixRecord>::SCHEMA_HASH)
    }
}

impl UpgradeFrom<PreviousTargetToolsRecord> for TargetToolsRecord {
    type Refusal = std::convert::Infallible;
    fn upgrade_from(previous: PreviousTargetToolsRecord) -> Decision<Self, Self::Refusal> {
        let PreviousTargetTools {
            loginctl_path_option,
            systemd_run_path_option,
            bash_path_option,
        } = previous.tools;
        Decision::Ready(Self {
            tools: TargetTools {
                loginctl_path_option,
                systemd_run_path_option,
                bash_path_option,
                systemctl_path_option: None,
                runuser_path_option: None,
                nix_env_path_option: None,
            },
        })
    }
}

/// What carrying the target-tools family did to the store being opened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TargetToolsCarrying {
    /// The family was already current, or absent and now registered.
    #[default]
    Current,
    /// The three-tool row was rewritten as the six-tool row.
    Carried,
}

/// Carrying the target-tools family to its current layout, before the store's
/// families are registered.
pub(crate) trait TargetToolsUpgrading {
    fn carry_target_tools(&mut self) -> Result<TargetToolsCarrying>;
}

impl TargetToolsUpgrading for MatrixDatabase {
    fn carry_target_tools(&mut self) -> Result<TargetToolsCarrying> {
        match self.upgrade_table::<PreviousTargetToolsRecord, TargetToolsRecord>(
            TargetToolsRecord::descriptor().with_predecessor::<PreviousTargetToolsRecord>(),
        ) {
            UpgradeOutcome::AlreadyCurrent(_) => Ok(TargetToolsCarrying::Current),
            UpgradeOutcome::Upgraded(_) => Ok(TargetToolsCarrying::Carried),
            UpgradeOutcome::Refused(refusal) => match *refusal.reason() {},
            UpgradeOutcome::Failed(failure) => Err(Error::TargetToolsUpgrade(failure)),
        }
    }
}

#[cfg(test)]
#[path = "../tests/fixtures/target_tools_029/carry.rs"]
mod tests;
