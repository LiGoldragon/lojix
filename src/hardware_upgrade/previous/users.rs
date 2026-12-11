//! The four closed 0.24 user capabilities. A discriminant introduced by a
//! later writer is not a user capability that this predecessor could write.
use horizon_lib as h;
use rkyv::{Archive, Deserialize, Serialize};

#[derive(Archive, Serialize, Deserialize, Clone)]
enum UserCapability {
    AgentStack,
    CodexCandidate,
    StableCodex,
    NexusDevelopment,
}

impl From<UserCapability> for h::UserCapability {
    fn from(old: UserCapability) -> Self {
        match old {
            UserCapability::AgentStack => Self::AgentStack,
            UserCapability::CodexCandidate => Self::CodexCandidate,
            UserCapability::StableCodex => Self::StableCodex,
            UserCapability::NexusDevelopment => Self::NexusDevelopment,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct UserPubKey {
    node_name: h::NodeName,
    ssh_pub_key: h::SshPubKey,
    keygrip: h::Keygrip,
    user_capability_vector: Vec<UserCapability>,
}

impl From<UserPubKey> for h::UserPubKey {
    fn from(old: UserPubKey) -> Self {
        Self {
            node_name: old.node_name,
            ssh_pub_key: old.ssh_pub_key,
            keygrip: old.keygrip,
            user_capability_vector: old
                .user_capability_vector
                .into_iter()
                .map(Into::into)
                .collect(),
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
struct UserDefinition {
    user_name: h::UserName,
    user_role: h::UserRole,
    magnitude: h::Magnitude,
    keyboard: h::Keyboard,
    style: h::Style,
    github_id_option: Option<h::GithubId>,
    boolean_option: Option<bool>,
    user_pub_key_vector: Vec<UserPubKey>,
    editor_option: Option<h::Editor>,
    text_size_option: Option<h::TextSize>,
    synchronization_vector: Vec<h::Synchronization>,
}

impl From<UserDefinition> for h::UserDefinition {
    fn from(old: UserDefinition) -> Self {
        Self {
            user_name: old.user_name,
            user_role: old.user_role,
            magnitude: old.magnitude,
            keyboard: old.keyboard,
            style: old.style,
            github_id_option: old.github_id_option,
            boolean_option: old.boolean_option,
            user_pub_key_vector: old
                .user_pub_key_vector
                .into_iter()
                .map(Into::into)
                .collect(),
            editor_option: old.editor_option,
            text_size_option: old.text_size_option,
            synchronization_vector: old.synchronization_vector,
        }
    }
}

#[derive(Archive, Serialize, Deserialize, Clone)]
pub(super) struct Users(Vec<UserDefinition>);

impl From<Users> for h::Users {
    fn from(old: Users) -> Self {
        Self(old.0.into_iter().map(Into::into).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Configuration, Job};
    use rkyv::rancor::Error;

    #[test]
    fn whole_rows_reject_a_user_capability_the_predecessor_could_not_write() {
        // The four released capabilities occur together exactly once in each
        // captured row. Change only the final discriminant to the later fifth.
        let with_fifth_capability = |archive: &[u8]| {
            let mut starts = archive
                .windows(4)
                .enumerate()
                .filter_map(|(index, bytes)| (bytes == [0, 1, 2, 3]).then_some(index));
            let start = starts.next().unwrap();
            assert!(starts.next().is_none());
            let mut changed = archive.to_vec();
            changed[start + 3] = 4;
            changed
        };
        let job = include_bytes!("../../../tests/fixtures/whole024/deploy-host.rkyv");
        let configuration =
            include_bytes!("../../../tests/fixtures/whole024/configuration-open-horizon.rkyv");
        assert!(rkyv::from_bytes::<Job, Error>(job).is_ok());
        assert!(rkyv::from_bytes::<Job, Error>(&with_fifth_capability(job)).is_err());
        assert!(rkyv::from_bytes::<Configuration, Error>(configuration).is_ok());
        assert!(
            rkyv::from_bytes::<Configuration, Error>(&with_fifth_capability(configuration))
                .is_err()
        );
    }
}
