//! Configured Horizon of 0.30.1. The catalog root and each user's authored
//! microphone setters are already present. Only the new cluster root and
//! local mounts have no values in this writer.

use super::{CarryFailure, Carrying};
use horizon_lib_026 as previous;
use horizon_lib_027 as current;

user_without_mounts!(previous::UserDefinition, |user| {
    unchanged_archive!(user.microphone_volume_setters)
});
cluster_without_home!(previous::ClusterDefinition, |nodes| unchanged_archive!(
    nodes
));

impl Carrying for previous::HorizonDefinition {
    type Current = current::HorizonDefinition;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        Ok(current::HorizonDefinition {
            horizon_configuration: unchanged_archive!(self.horizon_configuration),
            cluster_definition: self.cluster_definition.carry()?,
        })
    }
}
