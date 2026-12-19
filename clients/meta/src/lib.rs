use horizon_lib::DatomDecoding;
use lojix::InlineDatomArguments as _;
use std::{
    ffi::OsString,
    io::Write,
    path::{Path, PathBuf},
};

use datom_codec::{Actualizing, Budget, Datomizable, Potential};
use lojix::client::{NexusSocket, SocketExchange};
use protos::{Compactable, Protosizable, ReaderBudget};
use signal::{ByteViewable, Restorable, Signal, Signalizable};

const SOCKET_ENV: &str = "LOJIX_OWNER_SOCKET";

#[derive(Debug)]
pub struct Client {
    input: meta_signal_lojix::Input,
}

pub trait Invocable {
    /// The decode budget this client actualizes its one inline Datom argument
    /// under. It belongs to the client, which is the thing that has a budget.
    fn budget() -> Budget
    where
        Self: Sized;
    /// Read the one inline Datom argument, send it to the socket the
    /// environment names, and hand on each reply until the Nexus closes.
    fn run_from_environment(
        each: &mut dyn FnMut(meta_signal_lojix::Output) -> lojix::Result<()>,
    ) -> lojix::Result<()>
    where
        Self: Sized;
    fn from_arguments(arguments: impl IntoIterator<Item = OsString>) -> lojix::Result<Self>
    where
        Self: Sized;
    fn input(&self) -> &meta_signal_lojix::Input;
    /// Send the input on `socket` and hand on each reply until the Nexus
    /// closes the connection.
    fn run(
        self,
        socket: &SocketExchange,
        each: &mut dyn FnMut(meta_signal_lojix::Output) -> lojix::Result<()>,
    ) -> lojix::Result<()>
    where
        Self: Sized;
}

/// A reply as the client prints it: one compact Datom line.
pub trait ReplyLine {
    fn line(&self) -> String;

    /// Write the line and flush it.
    fn write_line(&self, output: &mut dyn Write) -> lojix::Result<()> {
        writeln!(output, "{}", self.line())?;
        output.flush()?;
        Ok(())
    }
}

impl ReplyLine for meta_signal_lojix::Output {
    fn line(&self) -> String {
        self.datomize(vec![]).protosize().compact()
    }
}

impl Invocable for Client {
    fn budget() -> Budget {
        Budget {
            remaining: 16_384,
            reader: ReaderBudget::try_from(16_384).expect("bounded reader budget"),
            depth: 0,
            maximum_depth: 16_384,
        }
    }
    fn run_from_environment(
        each: &mut dyn FnMut(meta_signal_lojix::Output) -> lojix::Result<()>,
    ) -> lojix::Result<()> {
        let client = Self::from_arguments(std::env::args_os().skip(1))?;
        client.run(&SocketExchange::for_environment(SOCKET_ENV)?, each)
    }
    fn from_arguments(arguments: impl IntoIterator<Item = OsString>) -> lojix::Result<Self> {
        let source = (arguments).single_inline_datom()?;
        let input = Potential::<meta_signal_lojix::ClientQuery>::from(source)
            .actualize(&mut <Self as Invocable>::budget())
            .map_err(|fault| lojix::Error::DatomRequestText(format!("{fault:?}")))?;
        Ok(Self {
            input: input.actualized()?,
        })
    }
    fn input(&self) -> &meta_signal_lojix::Input {
        &self.input
    }
    fn run(
        self,
        socket: &SocketExchange,
        each: &mut dyn FnMut(meta_signal_lojix::Output) -> lojix::Result<()>,
    ) -> lojix::Result<()> {
        let request = self
            .input
            .signalize()
            .map_err(|fault| lojix::Error::Wire(format!("{fault:?}")))?;
        socket.exchange(request.bytes().to_vec(), &mut |reply| {
            each(
                Signal::<meta_signal_lojix::Output>::from(reply)
                    .restore()
                    .map_err(|fault| lojix::Error::Wire(format!("{fault:?}")))?,
            )
        })
    }
}

/// A `ClientQuery` carries the *reference* to a Horizon proposal; the Nexus is
/// sent the actualized definition. Raising one to a wire `Input` is the client's
/// own verb, so it is homed on the query it raises.
trait ClientQueryActualizing {
    fn actualized(self) -> lojix::Result<meta_signal_lojix::Input>;
}

impl ClientQueryActualizing for meta_signal_lojix::ClientQuery {
    fn actualized(self) -> lojix::Result<meta_signal_lojix::Input> {
        use meta_signal_lojix::{ClientQuery, Input};
        Ok(match self {
            ClientQuery::Configure(value) => Input::Configure(value),
            ClientQuery::ReverseConfiguration => Input::ReverseConfiguration,
            ClientQuery::Retire(value) => Input::Retire(value),
            ClientQuery::Pin(value) => Input::Pin(value),
            ClientQuery::Test(value) => Input::Test(value),
            ClientQuery::Unpin(value) => Input::Unpin(value),
            ClientQuery::SetTargetTool(value) => Input::SetTargetTool(value),
            ClientQuery::ReadTargetTools => Input::ReadTargetTools,
            ClientQuery::Archive(value) => Input::Archive(value),
            ClientQuery::Reconcile(value) => Input::Reconcile(value),
            ClientQuery::Deploy(value) => {
                let horizon_definition_option = match &value {
                    meta_signal_lojix::DeploySubmission::Host(deployment)
                        if deployment.activation_backend
                            == signal_lojix::ActivationBackend::NixosSystemdBootV1 =>
                    {
                        HorizonProposal {
                            mode: &deployment.deployment_input_mode,
                            source: &deployment.proposal_source,
                        }
                        .definition()?
                    }
                    meta_signal_lojix::DeploySubmission::Host(_)
                    | meta_signal_lojix::DeploySubmission::ReservedDeploy(_) => {
                        return Err(lojix::Error::DatomRequestText(
                            "unsupported deployment submission or activation backend".into(),
                        ));
                    }
                };
                Input::Deploy(meta_signal_lojix::ActualizedDeploySubmission {
                    deploy_submission: value,
                    horizon_definition_option,
                })
            }
        })
    }
}

/// A deployment's claim about where its Horizon definition comes from: the
/// input mode paired with the source it names. The pair is the noun — neither
/// half decides on its own whether a definition is to be read, or from where.
struct HorizonProposal<'submission> {
    mode: &'submission signal_lojix::DeploymentInputMode,
    source: &'submission signal_lojix::ProposalSource,
}

/// Reading a proposal's definition off disk, and the path check that must
/// precede the read.
trait HorizonProposing {
    /// `None` for a direct deployment, which names no Horizon artifact.
    fn definition(&self) -> lojix::Result<Option<horizon_lib::HorizonDefinition>>;

    /// The artifact path, accepted only as an absolute, traversal-free,
    /// symlink-free regular file named `horizon-definition.datom`.
    fn checked_path(&self) -> lojix::Result<PathBuf>;
}

impl HorizonProposing for HorizonProposal<'_> {
    fn definition(&self) -> lojix::Result<Option<horizon_lib::HorizonDefinition>> {
        match self.mode {
            signal_lojix::DeploymentInputMode::Direct => Ok(None),
            signal_lojix::DeploymentInputMode::Horizon => {
                let authored = std::fs::read_to_string(self.checked_path()?)?;
                let definition =
                    horizon_lib::HorizonDefinition::decode(&authored).map_err(|_| {
                        lojix::Error::DatomRequestText(
                            "proposal source is not a Horizon definition".into(),
                        )
                    })?;
                Ok(Some(definition))
            }
        }
    }

    fn checked_path(&self) -> lojix::Result<PathBuf> {
        const ARTIFACT: &str = "horizon-definition.datom";
        let source: &str = &self.source.0;
        if source.is_empty() || source.chars().any(char::is_control) {
            return Err(lojix::Error::DatomRequestText(
                "proposal source is not a safe canonical Horizon artifact".into(),
            ));
        }
        let path = PathBuf::from(source);
        if !path.is_absolute()
            || path.file_name().and_then(|name| name.to_str()) != Some(ARTIFACT)
            || path.components().any(|component| {
                !matches!(
                    component,
                    std::path::Component::RootDir | std::path::Component::Normal(_)
                )
            })
        {
            return Err(lojix::Error::DatomRequestText(
                "proposal source is not a safe canonical Horizon artifact".into(),
            ));
        }
        let mut prefix = PathBuf::from(Path::new("/"));
        for component in path.components() {
            let std::path::Component::Normal(part) = component else {
                continue;
            };
            prefix.push(part);
            if std::fs::symlink_metadata(&prefix)?.file_type().is_symlink() {
                return Err(lojix::Error::DatomRequestText(
                    "proposal source traverses a symbolic link".into(),
                ));
            }
        }
        if !std::fs::symlink_metadata(&path)?.file_type().is_file() {
            return Err(lojix::Error::DatomRequestText(
                "proposal source is not a regular file".into(),
            ));
        }
        Ok(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protos::Textualizable;
    #[test]
    fn decodes_canonical_inline_query() {
        let input = meta_signal_lojix::ClientQuery::Unpin(meta_signal_lojix::UnpinRequest {
            cluster_name: signal_lojix::ClusterName("cluster".into()),
            node_name: signal_lojix::NodeName("node".into()),
            pin_label: signal_lojix::PinLabel("keep".into()),
        });
        let text = input.datomize(vec![]).protosize().textualize();
        assert_eq!(
            Client::from_arguments([OsString::from(text)])
                .unwrap()
                .input(),
            &meta_signal_lojix::Input::Unpin(meta_signal_lojix::UnpinRequest {
                cluster_name: signal_lojix::ClusterName("cluster".into()),
                node_name: signal_lojix::NodeName("node".into()),
                pin_label: signal_lojix::PinLabel("keep".into()),
            })
        );
    }
    /// The two target-tool requests pass to the Nexus as they were written.
    #[test]
    fn target_tool_requests_reach_the_wire_unchanged() {
        for (text, query) in [
            (
                "SetTargetTool.Bash./run/current-system/sw/bin/bash",
                meta_signal_lojix::Input::SetTargetTool(
                    meta_signal_lojix::TargetToolSetting::Bash(meta_signal_lojix::BashPath(
                        "/run/current-system/sw/bin/bash".into(),
                    )),
                ),
            ),
            ("ReadTargetTools", meta_signal_lojix::Input::ReadTargetTools),
        ] {
            assert_eq!(
                Client::from_arguments([OsString::from(text)])
                    .unwrap()
                    .input(),
                &query
            );
        }
    }

    #[test]
    fn decodes_the_archive_request_form() {
        assert_eq!(
            Client::from_arguments([OsString::from("Archive.{ goldragon ouranos 779 }")])
                .unwrap()
                .input(),
            &meta_signal_lojix::Input::Archive(meta_signal_lojix::ArchiveRequest {
                cluster_name: signal_lojix::ClusterName("goldragon".into()),
                node_name: signal_lojix::NodeName("ouranos".into()),
                deployment_identifier: signal_lojix::DeploymentIdentifier(779),
            })
        );
    }
    #[test]
    fn actualizes_both_retirement_clientquery_variants_without_generation_alias() {
        use meta_signal_lojix::{
            ClientQuery, GenerationRetirement, RetirementRequest, UserEnvironmentRetirement,
        };

        let generation = ClientQuery::Retire(RetirementRequest::Generation(GenerationRetirement {
            cluster_name: signal_lojix::ClusterName("fixture-cluster".into()),
            node_name: signal_lojix::NodeName("fixture-node".into()),
            generation_identifier: signal_lojix::GenerationIdentifier(37),
        }));
        let generation_text = generation.datomize(vec![]).protosize().textualize();
        let generation_client = Client::from_arguments([OsString::from(generation_text)])
            .expect("actualize Retire.Generation client query");
        assert!(matches!(
            generation_client.input(),
            meta_signal_lojix::Input::Retire(RetirementRequest::Generation(
                GenerationRetirement { generation_identifier, .. }
            )) if *generation_identifier == signal_lojix::GenerationIdentifier(37)
        ));

        let user_environment = ClientQuery::Retire(RetirementRequest::UserEnvironment(
            UserEnvironmentRetirement {
                cluster_name: signal_lojix::ClusterName("fixture-cluster".into()),
                node_name: signal_lojix::NodeName("fixture-node".into()),
                user_name: signal_lojix::UserName("fixture-user".into()),
                deployment_transport: signal_lojix::DeploymentTransport {
                    nix_store_uri: signal_lojix::NixStoreUri("ssh-ng://store.invalid".into()),
                    ssh_destination: signal_lojix::SshDestination(
                        "fixture-user@node.invalid".into(),
                    ),
                },
            },
        ));
        let user_environment_text = user_environment.datomize(vec![]).protosize().textualize();
        let user_environment_client =
            Client::from_arguments([OsString::from(user_environment_text)])
                .expect("actualize Retire.UserEnvironment client query");
        assert!(matches!(
            user_environment_client.input(),
            meta_signal_lojix::Input::Retire(
                RetirementRequest::UserEnvironment(UserEnvironmentRetirement {
                    user_name,
                    ..
                })
            ) if user_name.0 == "fixture-user"
        ));
    }

    #[test]
    fn parses_literal_retirement_cli_datoms_and_refuses_the_old_shape() {
        use meta_signal_lojix::{
            GenerationRetirement, Input, RetirementRequest, UserEnvironmentRetirement,
        };

        let generation = Client::from_arguments([OsString::from(
            "Retire.Generation.{ fixture-cluster fixture-node 37 }",
        )])
        .expect("parse the public Retire.Generation CLI Datom");
        assert_eq!(
            generation.input(),
            &Input::Retire(RetirementRequest::Generation(GenerationRetirement {
                cluster_name: signal_lojix::ClusterName("fixture-cluster".into()),
                node_name: signal_lojix::NodeName("fixture-node".into()),
                generation_identifier: signal_lojix::GenerationIdentifier(37),
            }))
        );

        let user_environment = Client::from_arguments([OsString::from(
            "Retire.UserEnvironment.{ fixture-cluster fixture-node fixture-user { ssh-ng://store.invalid fixture-user@node.invalid } }",
        )])
        .expect("parse the public Retire.UserEnvironment CLI Datom");
        assert_eq!(
            user_environment.input(),
            &Input::Retire(RetirementRequest::UserEnvironment(
                UserEnvironmentRetirement {
                    cluster_name: signal_lojix::ClusterName("fixture-cluster".into()),
                    node_name: signal_lojix::NodeName("fixture-node".into()),
                    user_name: signal_lojix::UserName("fixture-user".into()),
                    deployment_transport: signal_lojix::DeploymentTransport {
                        nix_store_uri: signal_lojix::NixStoreUri("ssh-ng://store.invalid".into()),
                        ssh_destination: signal_lojix::SshDestination(
                            "fixture-user@node.invalid".into()
                        ),
                    },
                }
            ))
        );

        assert!(
            Client::from_arguments([OsString::from("Retire.{ fixture-cluster fixture-node 37 }",)])
                .is_err()
        );
    }
    #[test]
    fn rejects_non_single_inline_arguments() {
        assert!(Client::from_arguments(Vec::<OsString>::new()).is_err());
        assert!(Client::from_arguments([OsString::from("--pretty")]).is_err());
    }

    #[test]
    fn refuses_removed_deploy_datoms_before_reading_the_proposal() {
        let directory = tempfile::tempdir().expect("temporary proposal directory");
        let proposal = directory.path().join("horizon-definition.datom");
        // An accepted Horizon request causes a filesystem error for this
        // absent proposal. The obsolete and reserved forms must fail as text.
        let transport = "{ ssh-ng://fixture.invalid root@fixture.invalid }";
        let host_deploy = format!(
            "Deploy.Host.{{ fixture-cluster fixture-node BaseHost {} NoSecrets github:fixture/system?ref=main {transport} Horizon {{ checks.fixture }} NixosSystemdBootV1 ActivateNow ResolveAndRecord None [] }}",
            proposal.display()
        );
        assert!(matches!(
            Client::from_arguments([OsString::from(host_deploy.as_str())]),
            Err(lojix::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound
        ));
        for deployment in [
            format!(
                "Deploy.UserEnvironment.{{ fixture-cluster fixture-node fixture-user {} NoSecrets github:fixture/system?ref=main {transport} Horizon {{ checks.fixture }} HomeManagerNixProfileV1 ActivateNow ResolveAndRecord None [] }}",
                proposal.display()
            ),
            host_deploy.replace("NixosSystemdBootV1", "HomeManagerNixProfileV1"),
            host_deploy.replace("NixosSystemdBootV1", "ReservedActivationBackend"),
            "Deploy.ReservedDeploy.{}".into(),
        ] {
            assert!(matches!(
                Client::from_arguments([OsString::from(deployment)]),
                Err(lojix::Error::DatomRequestText(_))
            ));
        }
    }

    fn horizon_definition() -> horizon_lib::HorizonDefinition {
        horizon_lib::HorizonDefinition {
            horizon_configuration: horizon_lib::HorizonConfiguration {
                generic_nodes: horizon_lib::GenericNodes(vec![]),
                domain_configuration: horizon_lib::DomainConfiguration {
                    string: "internal.invalid".into(),
                    domain_name_vector: vec![],
                },
                media_center_configuration_option: None,
                home_root_option: None,
            },
            cluster_definition: horizon_lib::ClusterDefinition {
                cluster_name: horizon_lib::ClusterName("fixture-cluster".into()),
                cluster_nodes: horizon_lib::ClusterNodes(vec![]),
                generic_node_names: horizon_lib::GenericNodeNames(vec![]),
                users: horizon_lib::Users(vec![]),
                domains: horizon_lib::Domains(vec![]),
                cluster_trust: horizon_lib::ClusterTrust {
                    magnitude: horizon_lib::Magnitude::Zero,
                    cluster_trust_entry_vector: vec![],
                    node_trust_entry_vector: vec![],
                    user_trust_entry_vector: vec![],
                },
            },
        }
    }

    #[test]
    fn actualizes_horizon_file_before_constructing_wire_query() {
        let directory = tempfile::tempdir().expect("temporary authored input");
        let path = directory.path().join("horizon-definition.datom");
        let definition = horizon_definition();
        std::fs::write(
            &path,
            definition.clone().datomize(vec![]).protosize().textualize(),
        )
        .expect("write authored Horizon fixture");
        let client_query = meta_signal_lojix::ClientQuery::Deploy(
            meta_signal_lojix::DeploySubmission::Host(meta_signal_lojix::HostDeployment {
                cluster_name: signal_lojix::ClusterName("fixture-cluster".into()),
                node_name: signal_lojix::NodeName("fixture-node".into()),
                host_composition: signal_lojix::HostComposition::BaseHost,
                proposal_source: signal_lojix::ProposalSource(path.display().to_string()),
                secrets_input: signal_lojix::SecretsInput::SecretsDirectory(
                    signal_lojix::SecretsDirectory("fixture-secret-reference".into()),
                ),
                flake_reference: signal_lojix::FlakeReference("github:fixture/system".into()),
                deployment_transport: signal_lojix::DeploymentTransport {
                    nix_store_uri: signal_lojix::NixStoreUri("ssh-ng://builder.invalid".into()),
                    ssh_destination: signal_lojix::SshDestination("root@node.invalid".into()),
                },
                deployment_input_mode: signal_lojix::DeploymentInputMode::Horizon,
                deployment_output_selector: signal_lojix::DeploymentOutputSelector {
                    flake_attribute: signal_lojix::FlakeAttribute("checks.fixture".into()),
                },
                activation_backend: signal_lojix::ActivationBackend::NixosSystemdBootV1,
                host_deploy_action: signal_lojix::HostDeployAction::Realize,
                source_revision_policy: signal_lojix::SourceRevisionPolicy::ResolveAndRecord,
                nix_builder_spec_option: None,
                extra_substituter_vector: vec![],
            }),
        );
        let rendered = client_query.datomize(vec![]).protosize().textualize();
        let client = Client::from_arguments([OsString::from(rendered)]).expect("actualize client");
        let meta_signal_lojix::Input::Deploy(actualized) = client.input() else {
            panic!("expected actualized deployment")
        };
        assert_eq!(
            actualized.horizon_definition_option.as_ref(),
            Some(&definition)
        );
        assert!(matches!(
            &actualized.deploy_submission,
            meta_signal_lojix::DeploySubmission::Host(host)
                if matches!(host.secrets_input, signal_lojix::SecretsInput::SecretsDirectory(_))
        ));
    }
}
