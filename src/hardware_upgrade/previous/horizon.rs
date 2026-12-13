//! Changed Horizon 0.24 aggregates, in their released field and variant order.
//! A library comes from the decision, never from a global catalogue. The
//! source said nothing about parts, processor family or resume target.
use super::{CarryRefusal, CarryWithLibrary, users::Users};
use horizon_lib::{self as h, Composing as _};
use rkyv::{Archive, Deserialize, Serialize};

#[derive(Archive, Serialize, Deserialize, Clone)]
struct ClusterDefinition {
    cluster_name: h::ClusterName,
    cluster_nodes: ClusterNodes,
    generic_node_names: h::GenericNodeNames,
    users: Users,
    domains: h::Domains,
    cluster_trust: h::ClusterTrust,
}
impl From<ClusterDefinition> for h::ClusterDefinition {
    fn from(old: ClusterDefinition) -> Self {
        h::ClusterDefinition {
            cluster_name: old.cluster_name,
            cluster_nodes: old.cluster_nodes.into(),
            generic_node_names: old.generic_node_names,
            users: old.users.into(),
            domains: old.domains,
            cluster_trust: old.cluster_trust,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct ClusterNodes(Vec<NodeDefinition>);
impl From<ClusterNodes> for h::ClusterNodes {
    fn from(old: ClusterNodes) -> Self {
        Self(old.0.into_iter().map(Into::into).collect())
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct GenericNodes(Vec<NodeDefinition>);
impl From<GenericNodes> for h::GenericNodes {
    fn from(old: GenericNodes) -> Self {
        Self(old.0.into_iter().map(Into::into).collect())
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct Hardware {
    integer: i64,
    model_name_option: Option<h::ModelName>,
    first_integer_option: Option<i64>,
    second_integer_option: Option<i64>,
    location_option: Option<h::Location>,
}
impl From<Hardware> for h::Hardware {
    fn from(old: Hardware) -> Self {
        h::Hardware {
            integer: old.integer,
            model_name_option: old.model_name_option,
            first_integer_option: old.first_integer_option,
            second_integer_option: old.second_integer_option,
            location_option: old.location_option,
            hardware_part_vector: Vec::new(),
            processor_family_option: None,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct HorizonConfiguration {
    generic_nodes: GenericNodes,
    domain_configuration: h::DomainConfiguration,
}
impl From<HorizonConfiguration> for h::HorizonConfiguration {
    fn from(old: HorizonConfiguration) -> Self {
        h::HorizonConfiguration {
            generic_nodes: old.generic_nodes.into(),
            domain_configuration: old.domain_configuration,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(in super::super) struct HorizonDefinition {
    horizon_configuration: HorizonConfiguration,
    cluster_definition: ClusterDefinition,
}
impl CarryWithLibrary for HorizonDefinition {
    type Current = h::HorizonDefinition;

    fn carry(self, library: Option<&h::HardwareLibrary>) -> Result<Self::Current, CarryRefusal> {
        let library = library.ok_or(CarryRefusal::MissingLibrary)?;
        h::HorizonConfiguration::from(self.horizon_configuration)
            .compose(self.cluster_definition.into(), library.clone())
            .map_err(|fault| CarryRefusal::UnresolvableHorizon(fault.to_string()))
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct Installation {
    bootloader: h::Bootloader,
    disk_layout_vector: Vec<h::DiskLayout>,
    swap_device_vector: Vec<h::SwapDevice>,
}
impl From<Installation> for h::Installation {
    fn from(old: Installation) -> Self {
        h::Installation {
            bootloader: old.bootloader,
            disk_layout_vector: old.disk_layout_vector,
            swap_device_vector: old.swap_device_vector,
            resume_target_option: None,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
enum MachineDefinition {
    Metal(MetalData),
    VirtualMachine(VirtualMachineData),
}
impl From<MachineDefinition> for h::MachineDefinition {
    fn from(old: MachineDefinition) -> Self {
        match old {
            MachineDefinition::Metal(v) => Self::Metal(v.into()),
            MachineDefinition::VirtualMachine(v) => Self::VirtualMachine(v.into()),
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct MetalData {
    architecture: h::Architecture,
    hardware: Hardware,
}
impl From<MetalData> for h::Metal_Data {
    fn from(old: MetalData) -> Self {
        h::Metal_Data {
            architecture: old.architecture,
            hardware: old.hardware.into(),
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct NodeDefinition {
    node_name: h::NodeName,
    node_variant: NodeVariant,
    first_magnitude: h::Magnitude,
    second_magnitude: h::Magnitude,
    machine_definition: MachineDefinition,
    node_environment: h::NodeEnvironment,
    node_network: h::NodeNetwork,
    node_keys: h::NodeKeys,
    boolean_option: Option<bool>,
    capabilities: h::Capabilities,
    fixed_location_option: Option<h::FixedLocation>,
}
impl From<NodeDefinition> for h::NodeDefinition {
    fn from(old: NodeDefinition) -> Self {
        h::NodeDefinition {
            node_name: old.node_name,
            node_variant: old.node_variant.into(),
            first_magnitude: old.first_magnitude,
            second_magnitude: old.second_magnitude,
            machine_definition: old.machine_definition.into(),
            node_environment: old.node_environment,
            node_network: old.node_network,
            node_keys: old.node_keys,
            boolean_option: old.boolean_option,
            capabilities: old.capabilities,
            fixed_location_option: old.fixed_location_option,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
enum NodeVariant {
    Live(h::LiveDefinition),
    Installation(Installation),
}
impl From<NodeVariant> for h::NodeVariant {
    fn from(old: NodeVariant) -> Self {
        match old {
            NodeVariant::Live(v) => Self::Live(v),
            NodeVariant::Installation(v) => Self::Installation(v.into()),
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct VirtualMachineData {
    virtual_machine_host: h::VirtualMachineHost,
    hardware: Hardware,
    integer_option: Option<i64>,
}
impl From<VirtualMachineData> for h::VirtualMachine_Data {
    fn from(old: VirtualMachineData) -> Self {
        h::VirtualMachine_Data {
            virtual_machine_host: old.virtual_machine_host,
            hardware: old.hardware.into(),
            integer_option: old.integer_option,
        }
    }
}
