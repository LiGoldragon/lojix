//! Owner configuration and the durable progress of an embedded Home roster.

use std::collections::BTreeSet;

use crate::adapters::Raisable as _;
use crate::runtime_model as memory;
use crate::{
    ActivationWitness, DurableStore as _, Error, IdentifierAllocating as _,
    LiveGenerationCommitting as _, LiveGenerationEntry, LojixDirectory, LojixRecord, Payload as _,
    Result, Store, StoreIntegrity as _, TargetToolsFault,
};
use matrix_engine::{Assertion, EngineRecord, Mutation, RecordKey, TableReference};
use meta_signal_lojix::{
    HomeActivationsPath, NixEnvPath, RunuserPath, SystemctlPath, TargetLayout,
};
use rkyv::{Archive, Deserialize, Serialize};
use signal_lojix as ordinary;

#[derive(Archive, Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct HomeTargetConfiguration {
    pub(crate) roster_path: Option<HomeActivationsPath>,
    pub(crate) systemctl: Option<SystemctlPath>,
    pub(crate) runuser: Option<RunuserPath>,
    pub(crate) nix_env: Option<NixEnvPath>,
}

impl LojixRecord for HomeTargetConfiguration {
    const TABLE: &'static str = "home-target-configuration";
    const FAMILY: &'static str = "HomeTargetConfigurationFamily";
    const SCHEMA_HASH: [u8; 32] = [30; 32];
    const ROLE: &'static str = "owner selection for embedded Home activation";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.home_target_configuration
    }
}

impl EngineRecord for HomeTargetConfiguration {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(Self::TABLE)
    }
}

impl From<&HomeTargetConfiguration> for TargetLayout {
    fn from(configuration: &HomeTargetConfiguration) -> Self {
        Self {
            home_activations_path_option: configuration.roster_path.clone(),
        }
    }
}

pub(crate) trait HomeTargetStoring {
    fn home_target_configuration(&self) -> Result<HomeTargetConfiguration>;
    fn set_target_layout(
        &self,
        layout: TargetLayout,
    ) -> std::result::Result<TargetLayout, TargetToolsFault>;

    /// With the store's write guard held, store this complete selection.
    fn write_home_target(&self, configuration: HomeTargetConfiguration) -> Result<()>;
}

impl HomeTargetStoring for Store {
    fn home_target_configuration(&self) -> Result<HomeTargetConfiguration> {
        let mut rows = self.records::<HomeTargetConfiguration>()?;
        match rows.len() {
            0 => Ok(HomeTargetConfiguration::default()),
            1 => Ok(rows.remove(0)),
            _ => Err(Error::StoreMaintenance(
                "home target configuration has more than one row".into(),
            )),
        }
    }

    fn set_target_layout(
        &self,
        layout: TargetLayout,
    ) -> std::result::Result<TargetLayout, TargetToolsFault> {
        let _write = self.lock_write().map_err(TargetToolsFault::Unwritable)?;
        let mut selected = self
            .home_target_configuration()
            .map_err(TargetToolsFault::Unreadable)?;
        selected.roster_path = layout.home_activations_path_option.clone();
        self.write_home_target(selected)
            .map_err(TargetToolsFault::Unwritable)?;
        Ok(layout)
    }

    fn write_home_target(&self, configuration: HomeTargetConfiguration) -> Result<()> {
        let table = self.directory.home_target_configuration;
        if self.records::<HomeTargetConfiguration>()?.is_empty() {
            self.database.assert(Assertion::new(table, configuration))?;
        } else {
            self.database.mutate(Mutation::new(table, configuration))?;
        }
        Ok(())
    }
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DeploymentHomes {
    pub(crate) deployment_identifier: memory::DeploymentIdentifier,
    pub(crate) closure_path: memory::ClosurePath,
    pub(crate) entries: Vec<EmbeddedHome>,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub(crate) struct EmbeddedHome {
    pub(crate) declaration: ordinary::HomeActivation,
    pub(crate) comparison: ordinary::HomeComparison,
    pub(crate) step: HomeStep,
}

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub(crate) enum HomeStep {
    Ready,
    StartingUnit,
    UnitStarted,
    SettingProfile,
    Activated(memory::GenerationIdentifier),
    Failed {
        stage: ordinary::HomeActivationStage,
        evidence: memory::FailureEvidence,
    },
}

impl LojixRecord for DeploymentHomes {
    const TABLE: &'static str = "deployment-homes";
    const FAMILY: &'static str = "DeploymentHomesFamily";
    const SCHEMA_HASH: [u8; 32] = [31; 32];
    const ROLE: &'static str = "ordered embedded Home reports and outcomes";

    fn table(directory: &LojixDirectory) -> TableReference<Self> {
        directory.deployment_homes
    }
}

impl EngineRecord for DeploymentHomes {
    fn record_key(&self) -> RecordKey {
        RecordKey::new(self.deployment_identifier.payload().to_string())
    }
}

pub(crate) trait ReportingHomes {
    fn report(
        &self,
    ) -> std::result::Result<ordinary::DeploymentHomes, crate::adapters::WireShapeError>;
}

impl ReportingHomes for DeploymentHomes {
    fn report(
        &self,
    ) -> std::result::Result<ordinary::DeploymentHomes, crate::adapters::WireShapeError> {
        let mut home_report_vector = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            let home_outcome_option = match &entry.step {
                HomeStep::Activated(generation) => Some(ordinary::HomeOutcome::Activated(
                    generation.clone().raise()?,
                )),
                HomeStep::Failed { stage, evidence } => {
                    Some(ordinary::HomeOutcome::Failed(ordinary::HomeFailure {
                        home_activation_stage: stage.clone(),
                        failure_evidence: evidence.clone().raise()?,
                    }))
                }
                _ => None,
            };
            home_report_vector.push(ordinary::HomeReport {
                home_activation: entry.declaration.clone(),
                home_comparison: entry.comparison.clone(),
                home_outcome_option,
            });
        }
        Ok(ordinary::DeploymentHomes {
            deployment_identifier: self.deployment_identifier.clone().raise()?,
            home_report_vector,
        })
    }
}

pub(crate) trait HomeRootMembership {
    fn home_generation_identifiers(
        &self,
        cluster: &memory::ClusterName,
        node: &memory::NodeName,
        user: &memory::UserName,
    ) -> Result<BTreeSet<u64>>;
}

impl HomeRootMembership for Store {
    fn home_generation_identifiers(
        &self,
        cluster: &memory::ClusterName,
        node: &memory::NodeName,
        user: &memory::UserName,
    ) -> Result<BTreeSet<u64>> {
        let records = self.records::<memory::DeploymentRecord>()?;
        let mut generations = BTreeSet::new();
        let mut deployments = BTreeSet::new();
        for record in records {
            let identity = &record.deployment_request_identity;
            if &identity.cluster_name != cluster || &identity.node_name != node {
                continue;
            }
            match &identity.requested_deployment_action {
                memory::RequestedDeploymentAction::HistoricalUserEnvironment(_)
                    if identity.deployment_environment
                        == memory::DeploymentEnvironment::UserEnvironment(user.clone())
                        && identity.generation_artifact
                            == memory::GenerationArtifact::UserEnvironment =>
                {
                    generations.insert(*record.generation_identifier.payload());
                }
                memory::RequestedDeploymentAction::Host(memory::HostDeployAction::ActivateNow) => {
                    deployments.insert(*record.deployment_identifier.payload());
                }
                _ => {}
            }
        }
        for homes in self.records::<DeploymentHomes>()? {
            if deployments.contains(homes.deployment_identifier.payload()) {
                for home in homes.entries {
                    if home.declaration.user_name.0 == *user.payload()
                        && let HomeStep::Activated(generation) = home.step
                    {
                        generations.insert(*generation.payload());
                    }
                }
            }
        }
        Ok(generations)
    }
}

pub(crate) trait StoringHomes {
    fn deployment_homes(
        &self,
        deployment_identifier: &memory::DeploymentIdentifier,
    ) -> Result<Option<DeploymentHomes>>;
    fn remember_homes(&self, homes: DeploymentHomes) -> Result<()>;
    fn reserve_activated_home(
        &self,
        homes: &mut DeploymentHomes,
        index: usize,
        host: &memory::LiveGeneration,
    ) -> Result<()>;
}

impl StoringHomes for Store {
    fn deployment_homes(
        &self,
        deployment_identifier: &memory::DeploymentIdentifier,
    ) -> Result<Option<DeploymentHomes>> {
        Ok(self
            .records::<DeploymentHomes>()?
            .into_iter()
            .find(|row| &row.deployment_identifier == deployment_identifier))
    }

    fn remember_homes(&self, homes: DeploymentHomes) -> Result<()> {
        let _write = self.lock_write()?;
        let table = self.directory.deployment_homes;
        if self
            .deployment_homes(&homes.deployment_identifier)?
            .is_some()
        {
            self.database.mutate(Mutation::new(table, homes))?;
        } else {
            self.database.assert(Assertion::new(table, homes))?;
        }
        Ok(())
    }

    fn reserve_activated_home(
        &self,
        homes: &mut DeploymentHomes,
        index: usize,
        host: &memory::LiveGeneration,
    ) -> Result<()> {
        let _write = self.lock_write()?;
        let entry = &mut homes.entries[index];
        let user = memory::UserName::from(entry.declaration.user_name.0.clone());
        let closure_path = memory::ClosurePath::from(entry.declaration.closure_path.0.clone());
        let generation_identifier =
            memory::GenerationIdentifier::new(self.next_generation_identifier()?);
        let generation = memory::LiveGeneration {
            deployment_identifier: host.deployment_identifier.clone(),
            generation_identifier: generation_identifier.clone(),
            cluster_name: host.cluster_name.clone(),
            node_name: host.node_name.clone(),
            deployment_environment: memory::DeploymentEnvironment::UserEnvironment(user),
            generation_artifact: memory::GenerationArtifact::UserEnvironment,
            activation_effect: memory::ActivationEffect::LiveActivation,
            generation_slot: memory::GenerationSlot::Current,
            closure_path: closure_path.clone(),
            source_revision_record: host.source_revision_record.clone(),
        };
        let root = memory::GcRoot {
            generation_identifier: generation_identifier.clone(),
            cluster_name: host.cluster_name.clone(),
            node_name: host.node_name.clone(),
            generation_slot: memory::GenerationSlot::Current,
            closure_path,
            optional_pin_label: None,
        };
        // The profile has returned success. Reserve the number, record the
        // ledger Current and its root, and witness the outcome in one commit.
        entry.step = HomeStep::Activated(generation_identifier);
        self.commit_live_generation(
            LiveGenerationEntry::EmbeddedHome(generation, root, homes.clone()),
            ActivationWitness::Seen,
        )?;
        Ok(())
    }
}
