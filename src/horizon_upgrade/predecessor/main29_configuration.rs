//! Configured Horizon of published main's Matrix 29. Only the user record
//! changed. No old configuration grants any program microphone authority.
use super::{CarryFailure, Carrying};
use horizon_lib as current;
use horizon_lib_025 as previous;

unchanged_user_fields!(previous::UserDefinition);

impl Carrying for previous::HorizonDefinition {
    type Current = current::HorizonDefinition;

    fn carry(self) -> Result<Self::Current, CarryFailure> {
        let mut cluster = self.cluster_definition;
        let users = std::mem::take(&mut cluster.users.0);
        let mut cluster_definition: current::ClusterDefinition = unchanged_archive!(cluster);
        cluster_definition.users.0 = users
            .into_iter()
            .map(Carrying::carry)
            .collect::<Result<_, _>>()?;
        Ok(current::HorizonDefinition {
            horizon_configuration: unchanged_archive!(self.horizon_configuration),
            cluster_definition,
        })
    }
}
