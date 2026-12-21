//! Stable deploy rows name a content snapshot; they never embed the evolving
//! authored Horizon shape or re-read a caller's mutable proposal after admission.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use horizon_mounts::{DatomDecoding, HorizonDefinition, Projecting};
use sha2::{Digest, Sha256};

use crate::runtime_model::ProposalSource;
use crate::{Error, Payload, Result};

const SCHEME: &str = "horizon-snapshot:sha256:";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProposalSnapshotId(String);

pub(crate) trait SnapshotAddressing {
    fn from_source(source: &ProposalSource) -> Option<Self>
    where
        Self: Sized;
    fn source(&self) -> ProposalSource;
}

impl SnapshotAddressing for ProposalSnapshotId {
    fn from_source(source: &ProposalSource) -> Option<Self> {
        let digest = source.payload().strip_prefix(SCHEME)?;
        (digest.len() == 64
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
        .then(|| Self(digest.to_owned()))
    }

    fn source(&self) -> ProposalSource {
        ProposalSource::from(format!("{SCHEME}{}", self.0))
    }
}

pub(crate) struct ProposalSnapshots(PathBuf);

pub(crate) trait Snapshotting {
    fn at(generated_inputs: &Path) -> Self
    where
        Self: Sized;
    fn capture(&self, text: &str, node: &str) -> Result<ProposalSnapshotId>;
    fn project(&self, id: &ProposalSnapshotId, node: &str) -> Result<horizon_mounts::Horizon>;
    fn read(&self, id: &ProposalSnapshotId) -> Result<String>;
}

impl Snapshotting for ProposalSnapshots {
    fn at(generated_inputs: &Path) -> Self {
        Self(generated_inputs.join("proposals"))
    }

    fn capture(&self, text: &str, node: &str) -> Result<ProposalSnapshotId> {
        HorizonDefinition::decode(text)
            .and_then(|definition| definition.project(node))
            .map_err(|error| Error::DatomRequestText(error.to_string()))?;
        let id = ProposalSnapshotId(format!("{:x}", Sha256::digest(text.as_bytes())));
        fs::create_dir_all(&self.0)?;
        let mut temporary = tempfile::NamedTempFile::new_in(&self.0)?;
        temporary.write_all(text.as_bytes())?;
        temporary.as_file().sync_all()?;
        match temporary.persist_noclobber(self.0.join(&id.0)) {
            Ok(_) => (),
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
                self.read(&id)?;
            }
            Err(error) => return Err(error.error.into()),
        }
        File::open(&self.0)?.sync_all()?;
        if let Some(parent) = self.0.parent() {
            File::open(parent)?.sync_all()?;
            if let Some(state) = parent.parent() {
                File::open(state)?.sync_all()?;
            }
        }
        Ok(id)
    }

    fn project(&self, id: &ProposalSnapshotId, node: &str) -> Result<horizon_mounts::Horizon> {
        HorizonDefinition::decode(&self.read(id)?)
            .and_then(|definition| definition.project(node))
            .map_err(|error| Error::DatomRequestText(error.to_string()))
    }

    fn read(&self, id: &ProposalSnapshotId) -> Result<String> {
        let text = fs::read_to_string(self.0.join(&id.0))?;
        if format!("{:x}", Sha256::digest(text.as_bytes())) == id.0 {
            Ok(text)
        } else {
            Err(Error::Invariant(
                "Horizon proposal snapshot digest disagrees".into(),
            ))
        }
    }
}

#[cfg(all(test, feature = "datom"))]
mod tests {
    use super::*;

    use datom_codec::Datomizable;
    use horizon_mounts::*;
    use protos::{Compactable, Protosizable};

    #[test]
    fn retained_mount_proposal_is_revalidated_from_its_content_address() {
        let directory = tempfile::tempdir().expect("state scratch");
        let snapshots = ProposalSnapshots::at(directory.path());
        let mut cluster =
            ClusterDefinition::decode(include_str!("../checks/horizon/cluster-definition.datom"))
                .expect("cluster data");
        cluster.home_root_option = Some("/people".into());
        cluster
            .cluster_trust
            .user_trust_entry_vector
            .push(UserTrustEntry {
                user_name: "ada".into(),
                magnitude: Magnitude::Max,
            });
        cluster.users.push(UserDefinition {
            user_name: "ada".into(),
            user_role: UserRole::Code,
            magnitude: Magnitude::Min,
            keyboard: Keyboard::Qwerty,
            style: Style::Vim,
            github_id_option: None,
            boolean_option: None,
            user_pub_key_vector: vec![UserPubKey {
                node_name: "atlas".into(),
                ssh_pub_key: "AAAAfixture".into(),
                keygrip: "fixture".into(),
                user_capability_vector: vec![],
            }],
            editor_option: None,
            text_size_option: None,
            synchronization_vector: vec![],
            local_mounts: vec![LocalMount {
                source: "Code".into(),
                destination: "workspace/Code".into(),
                access: Access::ReadWrite,
            }],
        });
        let proposal = HorizonConfiguration::decode(include_str!(
            "../checks/horizon/horizon-configuration.datom"
        ))
        .expect("base configuration")
        .compose(cluster)
        .expect("typed proposal")
        .datomize(vec![])
        .protosize()
        .compact();
        let id = snapshots
            .capture(&proposal, "atlas")
            .expect("captured proposal");
        assert_eq!(
            ProposalSnapshotId::from_source(&id.source()),
            Some(id.clone())
        );
        let reopened = ProposalSnapshots::at(directory.path());
        assert_eq!(reopened.capture(&proposal, "atlas").unwrap(), id);
        let projected = reopened.project(&id, "atlas").expect("recover projection");
        let mount = &projected.users[0].local_mounts[0];
        assert_eq!(mount.source, "/people/ada/Code");
        assert_eq!(mount.destination, "/people/ada/workspace/Code");
        assert!(mount.writable);
        fs::write(reopened.0.join(&id.0), "damaged").expect("damage scratch snapshot");
        assert!(reopened.project(&id, "atlas").is_err());
    }
}
