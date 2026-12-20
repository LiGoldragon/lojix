//! The two effects of an embedded Home: read the built roster and, after the
//! host switch is witnessed, start each unit and set its profile.

use super::*;
use crate::home_activation::{EmbeddedHome, HomeStep, StoringHomes as _};

pub(super) struct HomesReading {
    command: nexus::ReadHomesCommand,
    relative_path: PathBuf,
}

pub(super) trait ReadingHomes: Sized {
    fn from_command(
        command: nexus::ReadHomesCommand,
        layout: meta_signal_lojix::HomeActivationsPath,
    ) -> std::result::Result<Self, StageFailure>;
    async fn read(
        &self,
        store: &Store,
        execution: &EffectExecution,
    ) -> std::result::Result<DeploymentHomes, StageFailure>;
}

trait HomeRosterInvocation {
    fn invocation(&self, operation: HomeRosterOperation) -> NixCommand;
    fn regular_entry(&self, listing: &str) -> std::result::Result<bool, StageFailure>;
    fn decode(text: String) -> std::result::Result<signal_lojix::HomeActivations, StageFailure>;
}

enum HomeRosterOperation {
    List,
    Read,
}

impl ReadingHomes for HomesReading {
    fn from_command(
        command: nexus::ReadHomesCommand,
        layout: meta_signal_lojix::HomeActivationsPath,
    ) -> std::result::Result<Self, StageFailure> {
        let relative_path = PathBuf::from(layout.0);
        if relative_path.as_os_str().is_empty()
            || relative_path
                .components()
                .any(|component| !matches!(component, std::path::Component::Normal(_)))
        {
            return Err(StageFailure::from(
                "the configured Home roster path must be relative to the closure",
            ));
        }
        Ok(Self {
            command,
            relative_path,
        })
    }

    async fn read(
        &self,
        store: &Store,
        execution: &EffectExecution,
    ) -> std::result::Result<DeploymentHomes, StageFailure> {
        let listing = self
            .invocation(HomeRosterOperation::List)
            .run(execution)
            .await?;
        let mut entries = Vec::new();
        if self.regular_entry(&listing)? {
            let text = self
                .invocation(HomeRosterOperation::Read)
                .run(execution)
                .await?;
            let homes = Self::decode(text)?;
            let current = store
                .matching_live_generations(|live| {
                    live.cluster_name == self.command.cluster_name
                        && live.node_name == self.command.node_name
                        && live.generation_slot == memory::GenerationSlot::Current
                        && live.generation_artifact == memory::GenerationArtifact::UserEnvironment
                })
                .map_err(|error| StageFailure::from(error.to_string()))?;
            for declaration in homes.0 {
                let user = memory::UserName::from(declaration.user_name.0.clone());
                let closure_path_option = current
                    .iter()
                    .find(|live| {
                        live.deployment_environment
                            == memory::DeploymentEnvironment::UserEnvironment(user.clone())
                    })
                    .map(|live| signal_lojix::ClosurePath(live.closure_path.payload().clone()));
                let comparison = if closure_path_option.as_ref() == Some(&declaration.closure_path)
                {
                    signal_lojix::HomeComparison::Same
                } else {
                    signal_lojix::HomeComparison::Differs(signal_lojix::CurrentHome {
                        closure_path_option,
                    })
                };
                entries.push(EmbeddedHome {
                    declaration,
                    comparison,
                    step: HomeStep::Ready,
                });
            }
        }
        Ok(DeploymentHomes {
            deployment_identifier: self.command.deployment_identifier.clone(),
            closure_path: self.command.closure_path.clone(),
            entries,
        })
    }
}

impl HomeRosterInvocation for HomesReading {
    fn invocation(&self, operation: HomeRosterOperation) -> NixCommand {
        let mut arguments = vec!["store".into()];
        match operation {
            HomeRosterOperation::List => {
                arguments.extend(["ls".into(), "--recursive".into(), "--json".into()])
            }
            HomeRosterOperation::Read => arguments.push("cat".into()),
        }
        if self.command.closure_origin == nexus::ClosureOrigin::TargetStore {
            arguments.extend([
                "--store".into(),
                self.command
                    .deployment_transport
                    .nix_store_uri
                    .payload()
                    .clone(),
            ]);
        }
        let closure = self.command.closure_path.payload();
        let path = match operation {
            HomeRosterOperation::List => closure.clone(),
            HomeRosterOperation::Read => Path::new(closure)
                .join(&self.relative_path)
                .display()
                .to_string(),
        };
        arguments.push(path);
        NixCommand::new("nix", arguments).killed_on_drop()
    }

    fn regular_entry(&self, listing: &str) -> std::result::Result<bool, StageFailure> {
        let listing: serde_json::Value = serde_json::from_str(listing)
            .map_err(|error| StageFailure::from(format!("invalid closure listing: {error}")))?;
        let mut node = &listing;
        for name in self.relative_path.components() {
            let entries = node
                .get("entries")
                .and_then(serde_json::Value::as_object)
                .ok_or_else(|| StageFailure::from("the Home roster parent is not a directory"))?;
            let Some(entry) = entries.get(name.as_os_str().to_string_lossy().as_ref()) else {
                return Ok(false);
            };
            node = entry;
        }
        match node.get("type").and_then(serde_json::Value::as_str) {
            Some("regular") => Ok(true),
            _ => Err(StageFailure::from(
                "the Home roster in the closure is not a regular file",
            )),
        }
    }

    fn decode(text: String) -> std::result::Result<signal_lojix::HomeActivations, StageFailure> {
        use datom_codec::{Actualizing as _, Potential};
        let bound = text.len();
        let nodes = datom_codec::Integer::try_from(bound)
            .map_err(|error| StageFailure::from(error.to_string()))?;
        let reader = protos::ReaderBudget::try_from(bound)
            .map_err(|error| StageFailure::from(format!("{error:?}")))?;
        let homes = Potential::<signal_lojix::HomeActivations>::from(text)
            .actualize(&mut datom_codec::Budget {
                remaining: nodes,
                reader,
                depth: 0,
                maximum_depth: nodes,
            })
            .map_err(|error| StageFailure::from(format!("cannot decode Home roster: {error:?}")))?;
        let mut users = std::collections::BTreeSet::new();
        for home in &homes.0 {
            RetirementUserName::try_from(home.user_name.0.clone()).map_err(StageFailure::from)?;
            if !users.insert(&home.user_name.0) {
                return Err(StageFailure::from(format!(
                    "Home roster repeats user {:?}",
                    home.user_name.0
                )));
            }
            if !NixStorePath::from(home.closure_path.0.as_str()).is_canonical_item_root() {
                return Err(StageFailure::from(format!(
                    "Home for {:?} is not a canonical store path",
                    home.user_name.0
                )));
            }
        }
        Ok(homes)
    }
}

pub(super) struct HomesActivation<'a> {
    pub(super) store: &'a Store,
    pub(super) execution: &'a EffectExecution,
    pub(super) host: &'a memory::LiveGeneration,
    pub(super) route: &'a nexus::DeploymentTransport,
}

pub(super) trait ActivatingHomes {
    async fn complete(&self) -> Result<()>;
}

trait HomeInvocations {
    fn target(&self) -> std::result::Result<SshTarget, StageFailure>;
    async fn start_unit(
        &self,
        home: &signal_lojix::HomeActivation,
        tools: &crate::TargetTools,
    ) -> std::result::Result<(), StageFailure>;
    async fn set_profile(
        &self,
        home: &signal_lojix::HomeActivation,
        tools: &crate::TargetTools,
    ) -> std::result::Result<(), StageFailure>;
}

impl ActivatingHomes for HomesActivation<'_> {
    async fn complete(&self) -> Result<()> {
        let mut homes = self
            .store
            .require_home_roster(&self.host.deployment_identifier, &self.host.closure_path)?;
        if homes.entries.is_empty() {
            return Ok(());
        }
        let tools = self.store.target_tools()?;
        for index in 0..homes.entries.len() {
            use signal_lojix::HomeActivationStage::{ProfileSet, UnitStart};
            let home = homes.entries[index].declaration.clone();
            match homes.entries[index].step {
                HomeStep::Activated(_) | HomeStep::Failed { .. } => continue,
                HomeStep::StartingUnit | HomeStep::SettingProfile => {
                    let stage = if matches!(homes.entries[index].step, HomeStep::StartingUnit) {
                        UnitStart
                    } else {
                        ProfileSet
                    };
                    let evidence =
                        StageFailure::from("Home step was interrupted without a recorded result")
                            .for_home(&home, &stage);
                    homes.entries[index].step = HomeStep::Failed { stage, evidence };
                    self.store.remember_homes(homes.clone())?;
                    continue;
                }
                HomeStep::UnitStarted => {}
                HomeStep::Ready => {
                    homes.entries[index].step = HomeStep::StartingUnit;
                    self.store.remember_homes(homes.clone())?;
                    if let Err(failure) = self.start_unit(&home, &tools).await {
                        homes.entries[index].step = HomeStep::Failed {
                            stage: UnitStart,
                            evidence: failure.for_home(&home, &UnitStart),
                        };
                        self.store.remember_homes(homes.clone())?;
                        continue;
                    }
                    homes.entries[index].step = HomeStep::UnitStarted;
                    self.store.remember_homes(homes.clone())?;
                }
            }
            homes.entries[index].step = HomeStep::SettingProfile;
            self.store.remember_homes(homes.clone())?;
            match self.set_profile(&home, &tools).await {
                Ok(()) => self
                    .store
                    .reserve_activated_home(&mut homes, index, self.host)?,
                Err(failure) => {
                    homes.entries[index].step = HomeStep::Failed {
                        stage: ProfileSet,
                        evidence: failure.for_home(&home, &ProfileSet),
                    };
                    self.store.remember_homes(homes.clone())?;
                }
            }
        }
        Ok(())
    }
}

impl HomeInvocations for HomesActivation<'_> {
    fn target(&self) -> std::result::Result<SshTarget, StageFailure> {
        let target = SshTarget::from_transport(self.route).map_err(StageFailure::from)?;
        if !target.ssh_destination.starts_with("root@") {
            return Err(StageFailure::from(
                "embedded Homes need the deployment's root transport",
            ));
        }
        Ok(target)
    }

    async fn start_unit(
        &self,
        home: &signal_lojix::HomeActivation,
        tools: &crate::TargetTools,
    ) -> std::result::Result<(), StageFailure> {
        let target = self.target()?;
        let systemctl = tools
            .path(nexus::TargetTool::Systemctl)
            .ok_or_else(|| StageFailure::from(nexus::TargetTool::Systemctl))?;
        let unit = &home.systemd_unit_name.0;
        let command = target.remote_invocation(ShellCommand::from_raw(format!(
            "{} start -- {}",
            ShellArgument::new(systemctl).to_command_text(),
            ShellArgument::new(unit.clone()).to_command_text(),
        )));
        match command.run(self.execution).await {
            Ok(_) => Ok(()),
            Err(failure) => Err(failure.with_output(
                UnitJournal::new(unit.clone(), target)
                    .tail(self.execution)
                    .await,
            )),
        }
    }

    async fn set_profile(
        &self,
        home: &signal_lojix::HomeActivation,
        tools: &crate::TargetTools,
    ) -> std::result::Result<(), StageFailure> {
        let target = self.target()?;
        let path = |tool| tools.path(tool).ok_or_else(|| StageFailure::from(tool));
        let shell = ShellArgument::new(path(nexus::TargetTool::Bash)?);
        let script = ShellArgument::new(include_str!("../../data/set-embedded-home-profile.sh"));
        let runuser = ShellArgument::new(path(nexus::TargetTool::Runuser)?);
        let user = ShellArgument::new(home.user_name.0.clone());
        let nix_env = ShellArgument::new(path(nexus::TargetTool::NixEnv)?);
        let store_path = ShellArgument::new(home.closure_path.0.clone());
        let profile = ShellArgument::new(include_str!("../../data/home-profile-path").trim());
        let lock = ShellArgument::new(include_str!("../../data/home-profile-lock").trim());
        let command = ShellCommand::from_raw(format!(
            "{} -u {} -- {} -c {} -- {} {} {} {}",
            runuser.to_command_text(),
            user.to_command_text(),
            shell.to_command_text(),
            script.to_command_text(),
            nix_env.to_command_text(),
            store_path.to_command_text(),
            profile.to_command_text(),
            lock.to_command_text(),
        ));
        target
            .remote_invocation(command)
            .run(self.execution)
            .await
            .map(|_| ())
    }
}

trait HomeFailureWitness {
    fn for_home(
        self,
        home: &signal_lojix::HomeActivation,
        stage: &signal_lojix::HomeActivationStage,
    ) -> memory::FailureEvidence;
}

impl HomeFailureWitness for StageFailure {
    fn for_home(
        mut self,
        home: &signal_lojix::HomeActivation,
        stage: &signal_lojix::HomeActivationStage,
    ) -> memory::FailureEvidence {
        self.detail = format!(
            "Home for {:?}, {stage:?}: {}",
            home.user_name.0, self.detail
        );
        self.witness()
    }
}

pub(super) trait SettlingHomes {
    fn require_home_roster(
        &self,
        deployment: &memory::DeploymentIdentifier,
        closure: &memory::ClosurePath,
    ) -> Result<DeploymentHomes>;
    async fn complete_homes(
        &self,
        job: &memory::DeployJob,
        host: &memory::LiveGeneration,
        execution: &EffectExecution,
    ) -> Result<()>;
    fn home_terminal(
        &self,
        deployment: &memory::DeploymentIdentifier,
    ) -> Result<memory::DeploymentTerminal>;
}

impl SettlingHomes for Store {
    fn require_home_roster(
        &self,
        deployment: &memory::DeploymentIdentifier,
        closure: &memory::ClosurePath,
    ) -> Result<DeploymentHomes> {
        match self.deployment_homes(deployment)? {
            Some(homes) if &homes.closure_path == closure => Ok(homes),
            Some(_) => Err(Error::Invariant(
                "the retained Home roster belongs to another closure".into(),
            )),
            None => Err(Error::Invariant(
                "the deployment's required Home roster is missing".into(),
            )),
        }
    }

    async fn complete_homes(
        &self,
        job: &memory::DeployJob,
        host: &memory::LiveGeneration,
        execution: &EffectExecution,
    ) -> Result<()> {
        // Matrix 29 had no such cursor. Absence on an older Activating
        // request says nothing about its closure, and is not reinterpreted.
        if job.deploy_resume_stage != memory::DeployResumeStage::ActivateWithHomes {
            return Ok(());
        }
        let route = nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::new(
                job.deployment_transport.nix_store_uri.payload().clone(),
            ),
            ssh_destination: nexus::SshDestination::new(
                job.deployment_transport.ssh_destination.payload().clone(),
            ),
        };
        HomesActivation {
            store: self,
            execution,
            host,
            route: &route,
        }
        .complete()
        .await
    }

    fn home_terminal(
        &self,
        deployment: &memory::DeploymentIdentifier,
    ) -> Result<memory::DeploymentTerminal> {
        let homes = self.deployment_homes(deployment)?;
        let failure = homes.iter().flat_map(|row| &row.entries).find_map(|entry| {
            if let HomeStep::Failed { evidence, .. } = &entry.step {
                Some(evidence.clone())
            } else {
                None
            }
        });
        Ok(match failure {
            Some(evidence) => memory::DeploymentTerminal::Failed(memory::DeploymentFailure {
                deployment_failure_stage: memory::DeploymentFailureStage::Activate,
                deployment_terminal_reason: memory::DeploymentTerminalReason::HomeActivationFailed,
                optional_failure_evidence: Some(evidence),
            }),
            None => memory::DeploymentTerminal::Succeeded,
        })
    }
}
