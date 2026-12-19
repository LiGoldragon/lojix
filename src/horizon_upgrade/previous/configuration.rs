//! The whole desired-configuration row from the preceding Signal and Nexus.
//! In particular the authority bit is outside the Signal configuration.
use super::{Archive, Carry, Deserialize, Serialize, writer_021};
use signal_lojix as current;

#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
pub(in super::super) struct ConfigurationRow {
    state: ConfigurationState,
}
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct ConfigurationState {
    desired_configuration: Configuration,
    meta_configure_occurred: bool,
}
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Configuration {
    ordinary_socket_path: String,
    ordinary_socket_mode: i64,
    owner_socket_path: String,
    owner_socket_mode: i64,
    state_directory_path: String,
    daemon_host: String,
    test_defaults_choice: DefaultsChoice,
}
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
enum DefaultsChoice {
    NoTestDefaults,
    TestDefaults(Defaults),
}
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Defaults {
    cluster_name: String,
    node_name: String,
    test_mode: TestMode,
    flake_reference: String,
    nix_system: String,
    deployment_output_selector: OutputSelector,
    horizon_definition_option: Option<writer_021::HorizonDefinition>,
}
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
struct OutputSelector {
    flake_attribute: String,
}
#[derive(Archive, Serialize, Deserialize, Clone, Debug, PartialEq)]
enum TestMode {
    Hermetic,
    Live,
}

impl Carry<crate::NexusConfigurationRecord> for ConfigurationRow {
    fn carry(self) -> crate::NexusConfigurationRecord {
        let old = self.state.desired_configuration;
        crate::NexusConfigurationRecord {
            state: crate::NexusConfigurationState {
                meta_configure_occurred: self.state.meta_configure_occurred,
                desired_configuration: current::LojixNexusConfiguration {
                    ordinary_socket_path: current::OrdinarySocketPath(old.ordinary_socket_path),
                    ordinary_socket_mode: current::OrdinarySocketMode(old.ordinary_socket_mode),
                    owner_socket_path: current::OwnerSocketPath(old.owner_socket_path),
                    owner_socket_mode: current::OwnerSocketMode(old.owner_socket_mode),
                    state_directory_path: current::StateDirectoryPath(old.state_directory_path),
                    daemon_host: current::DaemonHost(old.daemon_host),
                    test_defaults_choice: match old.test_defaults_choice {
                        DefaultsChoice::NoTestDefaults => {
                            current::TestDefaultsChoice::NoTestDefaults
                        }
                        DefaultsChoice::TestDefaults(v) => {
                            current::TestDefaultsChoice::TestDefaults(current::TestDefaults {
                                cluster_name: current::ClusterName(v.cluster_name),
                                node_name: current::NodeName(v.node_name),
                                test_mode: match v.test_mode {
                                    TestMode::Hermetic => current::TestMode::Hermetic,
                                    TestMode::Live => current::TestMode::Live,
                                },
                                flake_reference: current::FlakeReference(v.flake_reference),
                                nix_system: current::NixSystem(v.nix_system),
                                deployment_output_selector: current::DeploymentOutputSelector {
                                    flake_attribute: current::FlakeAttribute(
                                        v.deployment_output_selector.flake_attribute,
                                    ),
                                },
                                horizon_definition_option: v.horizon_definition_option.carry(),
                            })
                        }
                    },
                },
            },
        }
    }
}
