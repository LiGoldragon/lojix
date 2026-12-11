//! What the Lojix crates' tests share: Horizon definitions written as
//! fixtures, and a store written by an earlier Lojix.

use std::path::Path;

use datom_codec::Datomizable;
use horizon_lib::*;
use protos::{Protosizable, Textualizable};

pub fn read_horizon(path: &std::path::Path) -> horizon_lib::HorizonDefinition {
    HorizonDefinition::decode(&std::fs::read_to_string(path).expect("read Horizon fixture"))
        .expect("actualize Horizon fixture")
}

fn hardware() -> Hardware {
    Hardware {
        integer: 4,
        model_name_option: None,
        first_integer_option: None,
        second_integer_option: None,
        location_option: None,
        hardware_part_vector: vec![],
        processor_family_option: None,
    }
}

fn node(name: &str, machine_definition: MachineDefinition) -> NodeDefinition {
    NodeDefinition {
        node_name: NodeName(name.to_owned()),
        node_variant: NodeVariant::Live(LiveDefinition {}),
        first_magnitude: Magnitude::Max,
        second_magnitude: Magnitude::Max,
        machine_definition,
        node_environment: NodeEnvironment {
            keyboard: Keyboard::Qwerty,
            compressed_swap_option: None,
        },
        node_network: NodeNetwork {
            link_local_ip_vector: vec![],
            node_ip_option: None,
            wireguard_pub_key_option: None,
            wireguard_proxy_vector: vec![],
            router_interfaces_option: None,
        },
        node_keys: NodeKeys {
            ssh_pub_key: SshPubKey("ssh-ed25519 AAAAfixture".to_owned()),
            nix_pub_key_option: None,
            yggdrasil_key_option: None,
        },
        boolean_option: Some(true),
        capabilities: Capabilities(vec![]),
        fixed_location_option: None,
    }
}

fn definition(nodes: Vec<NodeDefinition>) -> HorizonDefinition {
    HorizonDefinition {
        hardware_library: HardwareLibrary {
            model_identity_vector: vec![],
            hardware_rule_vector: vec![],
        },
        horizon_configuration: HorizonConfiguration {
            generic_nodes: GenericNodes(vec![]),
            domain_configuration: DomainConfiguration {
                string: "criome".to_owned(),
                domain_name_vector: vec![],
            },
        },
        cluster_definition: ClusterDefinition {
            cluster_name: ClusterName("alpha".to_owned()),
            cluster_nodes: ClusterNodes(nodes),
            generic_node_names: GenericNodeNames(vec![]),
            users: Users(vec![]),
            domains: Domains(vec![]),
            cluster_trust: ClusterTrust {
                magnitude: Magnitude::Max,
                cluster_trust_entry_vector: vec![],
                node_trust_entry_vector: vec![],
                user_trust_entry_vector: vec![],
            },
        },
    }
}

fn write(path: &Path, value: HorizonDefinition) {
    std::fs::write(path, value.datomize(vec![]).protosize().textualize())
        .expect("write HorizonDefinition");
}

pub fn write_single_node(path: &Path) {
    write(
        path,
        definition(vec![node(
            "node-1",
            MachineDefinition::Metal(Metal_Data {
                architecture: Architecture::X86_64,
                hardware: hardware(),
            }),
        )]),
    );
}

pub fn write_hosted_pair(path: &Path) {
    let atlas = node(
        "atlas",
        MachineDefinition::Metal(Metal_Data {
            architecture: Architecture::X86_64,
            hardware: hardware(),
        }),
    );
    let beacon = node(
        "beacon",
        MachineDefinition::VirtualMachine(VirtualMachine_Data {
            virtual_machine_host: VirtualMachineHost::Cluster(Cluster_Data {
                node_name: NodeName("atlas".to_owned()),
                node_name_vector: vec![],
                user_name_option: Some(UserName("operator".to_owned())),
                architecture_option: None,
            }),
            hardware: hardware(),
            integer_option: Some(20),
        }),
    );
    write(path, definition(vec![atlas, beacon]));
}

/// A v5 store written before the Nexus configuration existed (Lojix
/// cf231859), as a pre-release memory engine converted it: its
/// `__sema_meta` sits beside `__memory_engine_catalog`.
pub const PRE_NEXUS_STORE: &[u8] = include_bytes!("../stores/lojix-v5-pre-nexus-cf231859.memory");

/// Frozen v5 store with one deploy job from the Horizon 0.12 writer.
pub const HORIZON_0_12_STORE: &[u8] =
    include_bytes!("../stores/lojix-v5-horizon-0.12-deploy-job.memory");

/// Frozen v5 store with one deploy job from the Horizon 0.18 writer.
pub const HORIZON_0_18_STORE: &[u8] =
    include_bytes!("../stores/lojix-v5-horizon-0.18-deploy-job.memory");
