//! Configured defaults of the 0.28.3 writer. Its unchanged component
//! archives are shared by Horizon 0.24 and 0.25. Carry media and users
//! explicitly, leaving the other fields in their original representation.
use super::{CarryFailure, Carrying};
use horizon_lib as current;
use horizon_lib_024 as previous;

unchanged_user_fields!(previous::UserDefinition);

impl Carrying for previous::MediaCenter {
    type Current = current::MediaCenter;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        Ok(match self.media_center_startup {
            previous::MediaCenterStartup::AtBoot => current::MediaCenter::Resident,
            previous::MediaCenterStartup::ByHand => current::MediaCenter::Auxiliary,
        })
    }
}

impl Carrying for previous::NodeCapability {
    type Current = current::NodeCapability;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        Ok(match self {
            Self::MediaCenter(media) => Self::Current::MediaCenter(media.carry()?),
            unchanged => unchanged_archive!(unchanged),
        })
    }
}

impl Carrying for previous::NodeDefinition {
    type Current = current::NodeDefinition;

    fn carry(mut self) -> Result<Self::Current, CarryFailure> {
        let capabilities = std::mem::take(&mut self.capabilities.0);
        let mut current: Self::Current = unchanged_archive!(self);
        current.capabilities.0 = capabilities
            .into_iter()
            .map(Carrying::carry)
            .collect::<Result<_, _>>()?;
        Ok(current)
    }
}

impl Carrying for previous::HorizonDefinition {
    type Current = current::HorizonDefinition;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        let configuration = self.horizon_configuration;
        let mut cluster = self.cluster_definition;
        let nodes = std::mem::take(&mut cluster.cluster_nodes.0);
        let users = std::mem::take(&mut cluster.users.0);
        let mut cluster_definition: current::ClusterDefinition = unchanged_archive!(cluster);
        cluster_definition.cluster_nodes.0 = nodes
            .into_iter()
            .map(Carrying::carry)
            .collect::<Result<_, _>>()?;
        cluster_definition.users.0 = users
            .into_iter()
            .map(Carrying::carry)
            .collect::<Result<_, _>>()?;
        Ok(current::HorizonDefinition {
            horizon_configuration: current::HorizonConfiguration {
                generic_nodes: current::GenericNodes(
                    configuration
                        .generic_nodes
                        .0
                        .into_iter()
                        .map(Carrying::carry)
                        .collect::<Result<_, _>>()?,
                ),
                domain_configuration: unchanged_archive!(configuration.domain_configuration),
                media_center_configuration_option: None,
                home_root_option: None,
            },
            cluster_definition,
        })
    }
}
