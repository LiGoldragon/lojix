//! Configured Horizon of published main's Matrix 29. No old configuration
//! granted a microphone setter or declared a local mount or cluster HomeRoot.
use super::{CarryFailure, Carrying};
use horizon_lib_025 as previous;
use horizon_lib_027 as current;

user_without_mounts!(previous::UserDefinition, |user| {
    current::MicrophoneVolumeSetters(Vec::new())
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
