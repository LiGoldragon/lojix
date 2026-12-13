//! Released desired-configuration row. Authority is part of the source state,
//! not a default to seed or a decision to make during carrying.
use super::{CarryRefusal, CarryWithLibrary, PredecessorRow};
use horizon_lib::HardwareLibrary;
use rkyv::{Archive, Deserialize, Serialize};
use signal_lojix as s;

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(in super::super) struct Configuration<H> {
    state: ConfigurationState<H>,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct ConfigurationState<H> {
    desired_configuration: DesiredConfiguration<H>,
    meta_configure_occurred: bool,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct DesiredConfiguration<H> {
    ordinary_socket_path: s::OrdinarySocketPath,
    ordinary_socket_mode: s::OrdinarySocketMode,
    owner_socket_path: s::OwnerSocketPath,
    owner_socket_mode: s::OwnerSocketMode,
    state_directory_path: s::StateDirectoryPath,
    daemon_host: s::DaemonHost,
    test_defaults_choice: TestDefaultsChoice<H>,
}

#[derive(Archive, Serialize, Deserialize, Clone)]
enum TestDefaultsChoice<H> {
    NoTestDefaults,
    TestDefaults(TestDefaults<H>),
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct TestDefaults<H> {
    cluster_name: s::ClusterName,
    node_name: s::NodeName,
    test_mode: s::TestMode,
    flake_reference: s::FlakeReference,
    nix_system: s::NixSystem,
    deployment_output_selector: s::DeploymentOutputSelector,
    horizon_definition_option: Option<H>,
}

impl<H> PredecessorRow for Configuration<H>
where
    H: CarryWithLibrary<Current = horizon_lib::HorizonDefinition>,
{
    type Current = crate::NexusConfigurationRecord;

    fn key(&self) -> String {
        crate::NEXUS_CONFIGURATION_KEY.to_owned()
    }

    fn has_horizon(&self) -> bool {
        match &self.state.desired_configuration.test_defaults_choice {
            TestDefaultsChoice::NoTestDefaults => false,
            TestDefaultsChoice::TestDefaults(defaults) => {
                defaults.horizon_definition_option.is_some()
            }
        }
    }

    fn convert(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        let old = self.state.desired_configuration;
        Ok(crate::NexusConfigurationRecord {
            state: crate::NexusConfigurationState {
                desired_configuration: crate::NexusConfiguration {
                    ordinary_socket_path: old.ordinary_socket_path,
                    ordinary_socket_mode: old.ordinary_socket_mode,
                    owner_socket_path: old.owner_socket_path,
                    owner_socket_mode: old.owner_socket_mode,
                    state_directory_path: old.state_directory_path,
                    daemon_host: old.daemon_host,
                    test_defaults_choice: old.test_defaults_choice.carry(library)?,
                },
                meta_configure_occurred: self.state.meta_configure_occurred,
            },
        })
    }
}

impl<H> CarryWithLibrary for TestDefaultsChoice<H>
where
    H: CarryWithLibrary<Current = horizon_lib::HorizonDefinition>,
{
    type Current = s::TestDefaultsChoice;

    fn carry(self, library: Option<&HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        Ok(match self {
            Self::NoTestDefaults => s::TestDefaultsChoice::NoTestDefaults,
            Self::TestDefaults(old) => s::TestDefaultsChoice::TestDefaults(s::TestDefaults {
                cluster_name: old.cluster_name,
                node_name: old.node_name,
                test_mode: old.test_mode,
                flake_reference: old.flake_reference,
                nix_system: old.nix_system,
                deployment_output_selector: old.deployment_output_selector,
                horizon_definition_option: old.horizon_definition_option.carry(library)?,
            }),
        })
    }
}
