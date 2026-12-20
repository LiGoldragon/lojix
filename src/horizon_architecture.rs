use rkyv::rancor::{Fallible, Source};
use rkyv::string::{ArchivedString, StringResolver};
use rkyv::{Archive, Deserialize, Place, Serialize, SerializeUnsized};

/// The hardware architectures that Horizon can supply to Lojix. An older
/// projected row can carry an unrecognised spelling; retain it as evidence
/// without letting it select a Nix platform.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HorizonArchitecture {
    X86_64,
    Arm64,
    Unsupported(String),
}

impl From<String> for HorizonArchitecture {
    fn from(name: String) -> Self {
        Self::from(name.as_str())
    }
}

impl From<&str> for HorizonArchitecture {
    fn from(name: &str) -> Self {
        match name {
            "x86_64" => Self::X86_64,
            "aarch64" => Self::Arm64,
            _ => Self::Unsupported(name.to_owned()),
        }
    }
}

pub(crate) trait NixPlatform {
    fn nix_system(&self) -> Option<&'static str>;
}

impl NixPlatform for HorizonArchitecture {
    fn nix_system(&self) -> Option<&'static str> {
        match self {
            Self::X86_64 => Some("x86_64-linux"),
            Self::Arm64 => Some("aarch64-linux"),
            Self::Unsupported(_) => None,
        }
    }
}

impl crate::Named for HorizonArchitecture {
    fn as_str(&self) -> &str {
        match self {
            Self::X86_64 => "x86_64",
            Self::Arm64 => "aarch64",
            Self::Unsupported(name) => name,
        }
    }
}

// Matrix 29 stores the original one-string archive. Keep that representation
// in both current rows and the predecessor types that carry whole projections.
impl Archive for HorizonArchitecture {
    type Archived = ArchivedString;
    type Resolver = StringResolver;

    fn resolve(&self, resolver: Self::Resolver, out: Place<Self::Archived>) {
        use crate::Named as _;
        ArchivedString::resolve_from_str(self.as_str(), resolver, out);
    }
}

impl<S: Fallible + ?Sized> Serialize<S> for HorizonArchitecture
where
    S::Error: Source,
    str: SerializeUnsized<S>,
{
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        use crate::Named as _;
        ArchivedString::serialize_from_str(self.as_str(), serializer)
    }
}

impl<D: Fallible + ?Sized> Deserialize<HorizonArchitecture, D> for ArchivedString {
    fn deserialize(&self, _: &mut D) -> Result<HorizonArchitecture, D::Error> {
        Ok(self.as_str().to_owned().into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Archive, Deserialize, Serialize, Debug, PartialEq, Eq)]
    struct Matrix29Architecture(String);

    #[test]
    fn the_new_architecture_reads_and_writes_matrix_29_bytes() {
        for name in [
            "x86_64",
            "aarch64",
            "an-unsupported-historical-architecture",
        ] {
            let old = Matrix29Architecture(name.to_owned());
            let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&old).unwrap();
            let current =
                rkyv::from_bytes::<HorizonArchitecture, rkyv::rancor::Error>(&archived).unwrap();
            assert_eq!(current, name.to_owned().into());
            let written = rkyv::to_bytes::<rkyv::rancor::Error>(&current).unwrap();
            assert_eq!(&*archived, &*written);
        }
    }
}
