//! Focused deploy-transport witnesses using hermetic fake Nix and SSH programs.
//!
//! These tests execute the same submit/drive pipeline as the daemon-owned job
//! actor. They prove the production order without opening a network connection.
//!
//! When the deployed node is the daemon host: local immutable evaluation and
//! build, closure copy, then setting the target boot profile and reconciling
//! EFI boot variables.
//!
//! When the deployed node is any other node: local evaluation, the derivation
//! closure copied to the transport store, the build in that store, a GC root
//! on the target, a copy stage that only checks the output is there, then
//! the same activation.

use lojix::Payload as _;
use lojix::schema_runtime::DaemonRuntime as _;
use lojix::schema_runtime::{DeployDriving as _, RuntimeCore as _};
use lojix::{
    DeploymentLedger as _, DurableStore as _, GenerationLedger as _, TargetToolSetting,
    TargetToolStoring as _,
};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use lojix::Store;
use lojix::runtime_model as ordinary;
use lojix::runtime_model as meta;
use lojix::schema_runtime::{DeploySubmissionOutcome, RuntimeConfiguration, SchemaRuntime};

const REVISION: &str = "0123456789abcdef0123456789abcdef01234567";
const FLAKE: &str =
    "github:fixture-owner/fixture-flake?rev=0123456789abcdef0123456789abcdef01234567";
const OUTPUT: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-nixos-system-beacon";
const DERIVATION: &str = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-nixos-system-beacon.drv";
/// The node every fixture request deploys. A runtime on this node is the
/// daemon host case; the default test runtime runs on `daemon-host`.
const TARGET_NODE: &str = "beacon";

use lojix_fixtures as common;

fn write_executable(path: &Path, text: &str) {
    fs::write(path, text).expect("write fake command");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("make fake executable");
}

fn fake_programs(directory: &Path, fail_copy: bool, fail_activation: bool) {
    fake_programs_with(
        directory,
        FakeFailures {
            copy: fail_copy,
            activation: fail_activation,
            ..FakeFailures::default()
        },
    );
}

/// Which fake effect exits nonzero. `copy` fails every `nix copy`;
/// `derivation_copy` only `nix copy --derivation` (a `.drv` that is not in
/// the daemon host's store); `presence` fails `nix path-info` (an output the
/// target does not hold).
#[derive(Default, Clone, Copy)]
struct FakeFailures {
    copy: bool,
    derivation_copy: bool,
    presence: bool,
    activation: bool,
}

fn fake_programs_with(directory: &Path, failures: FakeFailures) {
    fs::create_dir_all(directory).expect("create fake command directory");
    let copy_failure = if failures.copy {
        "copy) exit 41 ;;"
    } else if failures.derivation_copy {
        "copy) [ \"$2\" = --derivation ] && exit 43 ;;"
    } else {
        ""
    };
    let presence_failure = if failures.presence {
        "path-info) exit 44 ;;"
    } else {
        ""
    };
    write_executable(
        &directory.join("nix"),
        &format!(
            "#!/bin/sh\nset -eu\ndir=$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\nrecord=$(mktemp \"$dir/command.XXXXXX\")\nprintf '%s\\000' nix \"$@\" > \"$record\"\nprintf '%s\\n' \"$record\" >> \"$dir/commands\"\ncase \"$1\" in\n  flake) printf '%s\\n' '{{\"url\":\"{FLAKE}\",\"locked\":{{\"rev\":\"{REVISION}\"}}}}' ;;\n  hash) printf '%s\\n' 'sha256-transport-test=' ;;\n  eval) printf '%s\\n' '{DERIVATION}' ;;\n  build) printf '%s\\n' '{OUTPUT}' ;;\n  {copy_failure}\n  {presence_failure}\nesac\n"
        ),
    );
    let fail_activation = failures.activation;
    let activation_failure = if fail_activation {
        "case \"$*\" in */bin/switch-to-configuration*boot*) exit 42 ;; esac\n"
    } else {
        ""
    };
    write_executable(
        &directory.join("ssh"),
        &format!(
            "#!/bin/sh\nset -eu\ndir=$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\nrecord=$(mktemp \"$dir/command.XXXXXX\")\nprintf '%s\\000' ssh \"$@\" > \"$record\"\nprintf '%s\\n' \"$record\" >> \"$dir/commands\"\n{activation_failure}exit 0\n"
        ),
    );
}

fn host_request(
    source: &Path,
    nix_store_uri: &str,
    ssh_destination: &str,
) -> meta::DeploySubmission {
    host_request_with_secrets(
        source,
        nix_store_uri,
        ssh_destination,
        ordinary::SecretsInput::NoSecrets,
    )
}

fn host_request_with_secrets(
    source: &Path,
    nix_store_uri: &str,
    ssh_destination: &str,
    secrets_input: ordinary::SecretsInput,
) -> meta::DeploySubmission {
    meta::DeploySubmission::Host(host_deployment(
        source,
        nix_store_uri,
        ssh_destination,
        secrets_input,
    ))
}

fn host_deployment(
    source: &Path,
    nix_store_uri: &str,
    ssh_destination: &str,
    secrets_input: ordinary::SecretsInput,
) -> meta::HostDeployment {
    meta::HostDeployment {
        cluster_name: ordinary::ClusterName::from("alpha"),
        node_name: ordinary::NodeName::from(TARGET_NODE),
        host_composition: ordinary::HostComposition::BaseHost,
        proposal_source: ordinary::ProposalSource::new(source.display().to_string()),
        secrets_input,
        flake_reference: ordinary::FlakeReference::from(FLAKE),
        deployment_transport: transport(nix_store_uri, ssh_destination),
        deployment_input_mode: ordinary::DeploymentInputMode::Horizon,
        horizon_input: Some(lojix::runtime_model::DeploymentHorizon::Definition(
            common::read_horizon(source),
        )),
        deployment_output_selector: selector(
            "nixosConfigurations.beacon.config.system.build.toplevel",
        ),
        activation_backend: ordinary::ActivationBackend::NixosSystemdBootV1,
        host_deploy_action: meta::HostDeployAction::SetBootProfile,
        source_revision_policy: meta::SourceRevisionPolicy::RequireImmutable,
        optional_nix_builder_spec: None,
        extra_substituter_vector: Vec::new(),
    }
}

fn transport(nix_store_uri: &str, ssh_destination: &str) -> ordinary::DeploymentTransport {
    ordinary::DeploymentTransport {
        nix_store_uri: ordinary::NixStoreUri::from(nix_store_uri),
        ssh_destination: ordinary::SshDestination::from(ssh_destination),
    }
}

fn selector(value: &str) -> ordinary::DeploymentOutputSelector {
    ordinary::DeploymentOutputSelector::new(ordinary::FlakeAttribute::from(value))
}

/// A daemon running on the deployed node itself: the daemon-host path.
fn runtime(directory: &Path, programs: &Path) -> SchemaRuntime {
    runtime_on(directory, programs, TARGET_NODE)
}

/// A daemon running on another node: the target-store path.
fn remote_runtime(directory: &Path, programs: &Path) -> SchemaRuntime {
    runtime_on(directory, programs, "daemon-host")
}

/// The tools the fixture target has. The fake SSH only records the command,
/// so the paths are the configured strings the command must carry.
const TARGET_TOOLS: [fn() -> TargetToolSetting; 2] = [
    || {
        TargetToolSetting::SystemdRun(meta_signal_lojix::generated::signal::SystemdRunPath(
            "/fixture/tools/bin/systemd-run".to_string(),
        ))
    },
    || {
        TargetToolSetting::Bash(meta_signal_lojix::generated::signal::BashPath(
            "/fixture/tools/bin/bash".to_string(),
        ))
    },
];

fn runtime_on(directory: &Path, programs: &Path, daemon_host: &str) -> SchemaRuntime {
    let store = Store::open(directory.join("lojix.matrix")).expect("open test store");
    for setting in TARGET_TOOLS {
        store.set_target_tool(setting()).expect("set target tool");
    }
    runtime_over(store, directory, programs, daemon_host)
}

fn runtime_over(
    store: Store,
    directory: &Path,
    programs: &Path,
    daemon_host: &str,
) -> SchemaRuntime {
    let store = Arc::new(store);
    let configuration = Arc::new(
        RuntimeConfiguration::test_with_effect_program_directory(
            directory.join("generated-inputs"),
            programs.to_path_buf(),
        )
        .with_daemon_host(ordinary::NodeName::from(daemon_host)),
    );
    SchemaRuntime::with_store_and_configuration(store, configuration)
}

async fn submit_and_drive(
    engine: &mut SchemaRuntime,
    request: meta::DeploySubmission,
) -> meta::MetaEgress {
    match engine.submit_deploy(request) {
        lojix::schema_runtime::DeploySubmissionOutcome::Accepted(_) => {}
        other => panic!("fixture request was not accepted: {other:?}"),
    }
    engine.drive_submitted_deploy().await
}

/// Each invocation owns one NUL-separated argv file. The ordered index holds
/// only its path, so embedded newlines and empty arguments remain data.
fn command_arguments(programs: &Path) -> Vec<Vec<String>> {
    fs::read_to_string(programs.join("commands"))
        .expect("read fake command index")
        .lines()
        .map(|record| {
            fs::read_to_string(record)
                .expect("read fake argv record")
                .split_terminator('\0')
                .map(str::to_owned)
                .collect()
        })
        .collect()
}

fn command_lines(programs: &Path) -> Vec<String> {
    command_arguments(programs)
        .into_iter()
        .map(|arguments| {
            let mut arguments = arguments.into_iter();
            let mut command = arguments.next().expect("program");
            for argument in arguments {
                command.push_str(&format!(" <{argument}>"));
            }
            command
        })
        .collect()
}

#[test]
fn fake_transport_preserves_multiline_and_empty_argument_boundaries() {
    let directory = tempfile::tempdir().expect("argv fixture");
    fake_programs(directory.path(), false, false);
    let arguments = [
        "-o",
        "BatchMode=yes",
        "bird@fixture.invalid",
        "echo first\necho second",
        "",
        "a <b>\\c",
    ];
    let output = std::process::Command::new(directory.path().join("ssh"))
        .args(arguments)
        .output()
        .expect("record fake SSH invocation");
    assert!(output.status.success());
    let expected: Vec<String> = std::iter::once("ssh")
        .chain(arguments)
        .map(str::to_owned)
        .collect();
    assert_eq!(command_arguments(directory.path()), vec![expected]);
}

/// Boot once needs the configured systemd-run: with it unset, activation
/// fails at its own stage naming that tool, before it runs a
/// command on the target, and keeps no evidence since nothing ran.
#[tokio::test]
async fn boot_once_with_systemd_run_unset_fails_before_the_target_command() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let store = Store::open(directory.path().join("lojix.matrix")).expect("open test store");
    let mut engine = runtime_over(store, directory.path(), &programs, TARGET_NODE);
    let mut request = host_deployment(
        &source,
        "ssh-ng://fixture-copy-a.invalid",
        "root@fixture-activate-a.invalid",
        ordinary::SecretsInput::NoSecrets,
    );
    request.host_deploy_action = ordinary::HostDeployAction::ScheduleBootOnce;
    let record = match submit_and_drive(&mut engine, meta::DeploySubmission::Host(request)).await {
        meta::MetaEgress::DeployTerminal(record) => record,
        other => panic!("expected a terminal record, got {other:?}"),
    };
    assert_eq!(
        record.optional_deployment_terminal,
        Some(meta::DeploymentTerminal::Failed(meta::DeploymentFailure {
            deployment_failure_stage: meta::DeploymentFailureStage::Activate,
            deployment_terminal_reason: meta::DeploymentTerminalReason::SystemdRunUnset,
            optional_failure_evidence: None,
        }))
    );
    let commands = command_lines(&programs);
    assert!(
        commands.iter().any(|line| line.starts_with("nix <copy>")),
        "the stages before activation ran: {commands:?}"
    );
    assert!(
        commands.iter().all(|line| !line.starts_with("ssh ")),
        "activation ran nothing on the target: {commands:?}"
    );
    assert!(
        engine
            .store()
            .matching_live_generations(|_| true)
            .expect("read generations")
            .is_empty()
    );
}

#[tokio::test]
async fn daemon_host_build_copies_before_setting_the_target_boot_profile() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = runtime(directory.path(), &programs);

    assert!(matches!(
        submit_and_drive(
            &mut engine,
            host_request(
                &source,
                "ssh-ng://fixture-copy-a.invalid",
                "root@fixture-activate-a.invalid",
            ),
        )
        .await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));

    let commands = command_lines(&programs);
    let eval = commands
        .iter()
        .position(|line| line.starts_with("nix <eval>"))
        .expect("local eval");
    let build = commands
        .iter()
        .position(|line| line.starts_with("nix <build>"))
        .expect("local build");
    let copy = commands
        .iter()
        .position(|line| line.starts_with("nix <copy>"))
        .expect("closure copy");
    let profile = commands
        .iter()
        .position(|line| {
            line.starts_with("ssh ") && line.contains("nix-env -p /nix/var/nix/profiles/system")
        })
        .expect("system profile set");
    let activate = commands
        .iter()
        .position(|line| {
            line.starts_with("ssh ") && line.contains("/bin/switch-to-configuration boot")
        })
        .expect("boot activation");
    assert!(eval < build && build < copy && copy < profile);
    assert_eq!(
        profile, activate,
        "the profile and boot activation share an SSH command"
    );
    assert!(
        !commands[eval].contains("--store"),
        "eval must stay local: {}",
        commands[eval]
    );
    assert!(commands[eval].contains("narHash="), "{}", commands[eval]);
    assert!(commands[copy].contains(OUTPUT), "{}", commands[copy]);
    assert!(commands[copy].contains("ssh-ng://fixture-copy-a.invalid"));
    assert!(commands[profile].contains("root@fixture-activate-a.invalid"));
    assert!(commands[activate].contains("root@fixture-activate-a.invalid"));
    assert!(commands[profile].contains(OUTPUT));
    assert!(commands[activate].contains(OUTPUT));
    let efi = commands
        .iter()
        .position(|line| line.starts_with("ssh ") && line.contains("bootctl set-oneshot"))
        .expect("EFI reconciliation");
    assert!(activate < efi);
    // The ordinary boot path needs no configurable target tool; only
    // detached host activation uses systemd-run, and retirement uses bash.
    assert!(
        !commands[activate].contains("/fixture/tools/")
            && !commands[efi].contains("/fixture/tools/"),
        "foreground boot must not depend on the detached launcher"
    );

    assert!(
        commands.iter().all(|line| !line.contains("--derivation")
            && !line.contains("--store")
            && !line.starts_with("nix <path-info>")
            && !line.contains("gcroots")),
        "the daemon-host path must not realize in a target store: {commands:?}"
    );
    assert!(
        commands[copy].starts_with("nix <copy> <--substitute-on-destination>"),
        "{}",
        commands[copy]
    );

    let generations = engine
        .store()
        .matching_live_generations(|_| true)
        .expect("read current generation");
    assert_eq!(generations.len(), 1);
    let generation = &generations[0];
    assert_eq!(generation.closure_path.payload(), OUTPUT);
    assert_eq!(
        generation.source_revision_record.source_revision_policy,
        ordinary::SourceRevisionPolicy::RequireImmutable
    );
    assert_eq!(
        generation.source_revision_record.requested_ref.payload(),
        FLAKE
    );
    assert_eq!(
        generation.source_revision_record.resolved_ref.payload(),
        FLAKE
    );
    assert_eq!(generation.source_revision_record.string, REVISION);
    assert_eq!(
        generation.generation_slot,
        ordinary::GenerationSlot::BootPending
    );
    let secrets_flake = directory
        .path()
        .join("generated-inputs/alpha/beacon/base-host/secrets/flake.nix");
    let secrets_text =
        fs::read_to_string(secrets_flake).expect("read generated empty secrets input");
    assert!(secrets_text.contains("sopsFiles = {"), "{secrets_text}");
    assert!(
        !secrets_text.contains(&source.display().to_string()),
        "public generated input must not retain the Horizon path or a private-input path"
    );
}

#[tokio::test]
async fn explicit_empty_secrets_directory_is_accepted_without_public_path_leakage() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let secrets = directory.path().join("caller-owned-secrets");
    fs::create_dir_all(&secrets).expect("create explicit empty secrets directory");
    let mut engine = runtime(directory.path(), &programs);

    assert!(matches!(
        submit_and_drive(
            &mut engine,
            host_request_with_secrets(
                &source,
                "ssh-ng://fixture-copy-secrets.invalid",
                "root@fixture-activate-secrets.invalid",
                ordinary::SecretsInput::SecretsDirectory(ordinary::SecretsDirectory::new(
                    secrets.display().to_string(),
                )),
            ),
        )
        .await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));
    let generated = directory
        .path()
        .join("generated-inputs/alpha/beacon/base-host/secrets/flake.nix");
    let generated = fs::read_to_string(generated).expect("read generated secrets flake");
    assert!(generated.contains("sopsFiles = {"), "{generated}");
    assert!(
        !generated.contains(&secrets.display().to_string()),
        "the public generated input names no caller-owned private path"
    );
}

#[tokio::test]
async fn invalid_explicit_secrets_inputs_fail_before_effects() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().expect("tempdir");
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let existing_file = directory.path().join("not-a-directory");
    fs::write(&existing_file, "fixture").expect("write non-directory");
    let existing_directory = directory.path().join("real-directory");
    fs::create_dir_all(&existing_directory).expect("create real directory");
    let link = directory.path().join("directory-link");
    symlink(&existing_directory, &link).expect("make symlink witness");

    let inputs = [
        ordinary::SecretsInput::SecretsDirectory(ordinary::SecretsDirectory::from("relative")),
        ordinary::SecretsInput::SecretsDirectory(ordinary::SecretsDirectory::new(
            directory.path().join("missing").display().to_string(),
        )),
        ordinary::SecretsInput::SecretsDirectory(ordinary::SecretsDirectory::new(
            existing_file.display().to_string(),
        )),
        ordinary::SecretsInput::SecretsDirectory(ordinary::SecretsDirectory::new(
            link.display().to_string(),
        )),
    ];
    for input in inputs {
        let programs = tempfile::tempdir().expect("program directory");
        fake_programs(programs.path(), false, false);
        let state = tempfile::tempdir().expect("independent store for this invalid input");
        let mut engine = runtime(state.path(), programs.path());
        let outcome = submit_and_drive(
            &mut engine,
            host_request_with_secrets(
                &source,
                "ssh-ng://fixture-copy-invalid-secrets.invalid",
                "root@fixture-activate-invalid-secrets.invalid",
                input,
            ),
        )
        .await;
        assert!(matches!(
            outcome,
            meta::MetaEgress::DeployTerminal(record)
                if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Failed(_)))
        ));
    }
}

#[tokio::test]
async fn second_arbitrary_transport_flow_preserves_both_request_values() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = runtime(directory.path(), &programs);
    let nix_store_uri = "ssh-ng://fixture-copy-b.invalid:2244?compress=true";
    let ssh_destination = "root@fixture-activate-b.invalid";

    assert!(matches!(
        submit_and_drive(
            &mut engine,
            host_request(&source, nix_store_uri, ssh_destination),
        )
        .await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));

    let commands = command_lines(&programs);
    let copy = commands
        .iter()
        .find(|line| line.starts_with("nix <copy>"))
        .expect("closure copy");
    let ssh: Vec<_> = commands
        .iter()
        .filter(|line| line.starts_with("ssh "))
        .collect();
    assert!(copy.contains(nix_store_uri), "{copy}");
    assert_eq!(ssh.len(), 2, "{ssh:?}");
    assert!(
        ssh.iter().all(|line| line.contains(ssh_destination)),
        "{ssh:?}"
    );
}

#[test]
fn invalid_ssh_destination_is_rejected_before_effects() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = runtime(directory.path(), &programs);

    let outcome = engine.submit_deploy(host_request(
        &source,
        "ssh-ng://fixture-copy-mismatch.invalid",
        "root@invalid ssh destination",
    ));
    let DeploySubmissionOutcome::Rejected(rejected) = outcome else {
        panic!("invalid SSH destination must be rejected at admission");
    };
    assert!(matches!(
        rejected.into_payload().optional_deployment_terminal,
        Some(meta::DeploymentTerminal::Rejected(
            meta::DeploymentTerminalReason::InvalidDeploymentRouting
        ))
    ));
    assert!(engine.store().deploy_jobs().expect("job rows").is_empty());
    assert!(
        !programs.join("commands").exists(),
        "routing rejection must run no Nix, copy, profile, or activation command"
    );
}

#[tokio::test]
async fn copy_and_activation_failures_leave_no_durable_job() {
    for (fail_copy, fail_activation, expected_stage) in [
        (true, false, ordinary::DeploymentFailureStage::CopyClosure),
        (false, true, ordinary::DeploymentFailureStage::Activate),
    ] {
        let directory = tempfile::tempdir().expect("tempdir");
        let programs = directory.path().join("programs");
        fake_programs(&programs, fail_copy, fail_activation);
        let source = directory.path().join("horizon-definition.datom");
        common::write_hosted_pair(&source);
        let mut engine = runtime(directory.path(), &programs);

        let failure = terminal_failure(
            submit_and_drive(
                &mut engine,
                host_request(
                    &source,
                    "ssh-ng://fixture-copy-a.invalid",
                    "root@fixture-activate-a.invalid",
                ),
            )
            .await,
        );
        assert_eq!(failure.deployment_failure_stage, expected_stage);
        assert!(
            engine
                .store()
                .deploy_jobs()
                .expect("read durable job rows")
                .is_empty()
        );
    }
}

// ---- a node other than the daemon host realizes in its own store ----

fn position(commands: &[String], what: &str, predicate: impl Fn(&str) -> bool) -> usize {
    commands
        .iter()
        .position(|line| predicate(line))
        .unwrap_or_else(|| panic!("no {what} in {commands:?}"))
}

fn terminal_failure(outcome: meta::MetaEgress) -> meta::DeploymentFailure {
    let meta::MetaEgress::DeployTerminal(record) = outcome else {
        panic!("expected a terminal deployment, got {outcome:?}");
    };
    let Some(meta::DeploymentTerminal::Failed(failure)) = record.optional_deployment_terminal
    else {
        panic!("expected a failed deployment, got {record:?}");
    };
    failure
}

#[tokio::test]
async fn remote_node_builds_in_its_own_store_roots_the_output_and_skips_the_transfer() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);
    let store_uri = "ssh-ng://root@fixture-target.invalid";
    let destination = "root@fixture-target.invalid";

    assert!(matches!(
        submit_and_drive(
            &mut engine,
            host_request(&source, store_uri, destination),
        )
        .await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));

    let commands = command_lines(&programs);
    let eval = position(&commands, "local eval", |line| {
        line.starts_with("nix <eval>")
    });
    let derivation_copy = position(&commands, "derivation copy", |line| {
        line.starts_with("nix <copy> <--derivation>")
    });
    let build = position(&commands, "target-store build", |line| {
        line.starts_with("nix <build>")
    });
    let root = position(&commands, "target GC root", |line| {
        line.starts_with("ssh ") && line.contains("nix-store --add-root")
    });
    let presence = position(&commands, "presence check", |line| {
        line.starts_with("nix <path-info>")
    });
    let profile = position(&commands, "profile set", |line| {
        line.starts_with("ssh ") && line.contains("nix-env -p /nix/var/nix/profiles/system")
    });
    let activate = position(&commands, "activation", |line| {
        line.starts_with("ssh ") && line.contains("/bin/switch-to-configuration boot")
    });
    assert!(
        eval < derivation_copy
            && derivation_copy < build
            && build < root
            && root < presence
            && presence < activate
            && activate == profile,
        "{commands:?}"
    );

    assert!(
        !commands[eval].contains("--store") && !commands[eval].contains("ssh-ng"),
        "eval must stay in the daemon host's store: {}",
        commands[eval]
    );
    assert_eq!(
        commands[derivation_copy],
        format!("nix <copy> <--derivation> <--to> <{store_uri}> <{DERIVATION}>")
    );
    assert_eq!(
        commands[build],
        format!(
            "nix <build> <--no-link> <--print-out-paths> <--store> <{store_uri}> <{DERIVATION}^*>"
        )
    );
    assert!(commands[root].contains(destination), "{}", commands[root]);
    assert!(
        commands[root].contains(&format!(
            "nix-store --add-root /nix/var/nix/gcroots/lojix/daemon-host/generation-1 --realise {OUTPUT}"
        )),
        "{}",
        commands[root]
    );
    assert_eq!(
        commands[presence],
        format!("nix <path-info> <--store> <{store_uri}> <{OUTPUT}>")
    );
    assert!(
        commands
            .iter()
            .all(|line| !line.contains("--substitute-on-destination")),
        "the output is already on the target; nothing is transferred: {commands:?}"
    );
    assert!(
        commands
            .iter()
            .all(|line| !line.contains("--builders") && !line.contains("max-jobs")),
        "{commands:?}"
    );

    let generations = engine
        .store()
        .matching_live_generations(|_| true)
        .expect("read current generation");
    assert_eq!(generations.len(), 1);
    assert_eq!(generations[0].closure_path.payload(), OUTPUT);
}

#[tokio::test]
async fn remote_realize_leaves_the_rooted_closure_on_the_target_and_nothing_more() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);
    let mut deployment = host_deployment(
        &source,
        "ssh-ng://root@fixture-target.invalid",
        "root@fixture-target.invalid",
        ordinary::SecretsInput::NoSecrets,
    );
    deployment.host_deploy_action = meta::HostDeployAction::Realize;

    assert!(matches!(
        submit_and_drive(&mut engine, meta::DeploySubmission::Host(deployment)).await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));
    let commands = command_lines(&programs);
    let effects: Vec<_> = commands
        .iter()
        .filter(|line| !line.starts_with("nix <flake>") && !line.starts_with("nix <hash>"))
        .collect();
    assert_eq!(effects.len(), 4, "{effects:?}");
    assert!(effects[0].starts_with("nix <eval>"), "{effects:?}");
    assert!(
        effects[1].starts_with("nix <copy> <--derivation>"),
        "{effects:?}"
    );
    assert!(effects[2].starts_with("nix <build>") && effects[2].contains("<--store>"));
    assert!(effects[3].starts_with("ssh ") && effects[3].contains("nix-store --add-root"));
}

#[tokio::test]
async fn remote_node_ignores_the_request_builder() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);
    let mut deployment = host_deployment(
        &source,
        "ssh-ng://root@fixture-target.invalid",
        "root@fixture-target.invalid",
        ordinary::SecretsInput::NoSecrets,
    );
    deployment.optional_nix_builder_spec =
        Some(ordinary::NixBuilderSpec::from("@/etc/nix/machines"));

    assert!(matches!(
        submit_and_drive(&mut engine, meta::DeploySubmission::Host(deployment)).await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));
    let commands = command_lines(&programs);
    assert!(
        commands
            .iter()
            .all(|line| !line.contains("/etc/nix/machines")
                && !line.contains("--builders")
                && !line.contains("max-jobs")),
        "{commands:?}"
    );
    assert!(
        commands
            .iter()
            .any(|line| line.starts_with("nix <build>") && line.contains("<--store>")),
        "{commands:?}"
    );
}

#[tokio::test]
async fn daemon_host_builder_still_offloads_through_the_local_client() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs(&programs, false, false);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = runtime(directory.path(), &programs);
    let mut deployment = host_deployment(
        &source,
        "ssh-ng://fixture-copy-a.invalid",
        "root@fixture-activate-a.invalid",
        ordinary::SecretsInput::NoSecrets,
    );
    deployment.optional_nix_builder_spec =
        Some(ordinary::NixBuilderSpec::from("@/etc/nix/machines"));

    assert!(matches!(
        submit_and_drive(&mut engine, meta::DeploySubmission::Host(deployment)).await,
        meta::MetaEgress::DeployTerminal(record)
            if matches!(record.optional_deployment_terminal, Some(meta::DeploymentTerminal::Succeeded))
    ));
    let commands = command_lines(&programs);
    let build = position(&commands, "local build", |line| {
        line.starts_with("nix <build>")
    });
    assert!(
        commands[build].contains("<--builders> <@/etc/nix/machines>")
            && !commands[build].contains("<--store>"),
        "{}",
        commands[build]
    );
}

#[tokio::test]
async fn missing_local_derivation_fails_the_build_stage_before_any_remote_build() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs_with(
        &programs,
        FakeFailures {
            derivation_copy: true,
            ..FakeFailures::default()
        },
    );
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);

    let failure = terminal_failure(
        submit_and_drive(
            &mut engine,
            host_request(
                &source,
                "ssh-ng://root@fixture-target.invalid",
                "root@fixture-target.invalid",
            ),
        )
        .await,
    );
    assert_eq!(
        failure.deployment_failure_stage,
        ordinary::DeploymentFailureStage::Build
    );
    let command = failure
        .optional_failure_evidence
        .and_then(|evidence| evidence.optional_failed_command)
        .expect("the failing command is recorded");
    let argv: Vec<_> = command
        .command_argument_vector
        .iter()
        .map(|argument| argument.payload().clone())
        .collect();
    assert_eq!(argv[..2], ["copy".to_string(), "--derivation".to_string()]);
    let commands = command_lines(&programs);
    assert!(
        commands
            .iter()
            .all(|line| !line.starts_with("nix <build>") && !line.starts_with("ssh ")),
        "{commands:?}"
    );
}

#[tokio::test]
async fn output_missing_on_the_target_fails_the_copy_stage_before_activation() {
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_programs_with(
        &programs,
        FakeFailures {
            presence: true,
            ..FakeFailures::default()
        },
    );
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);

    let failure = terminal_failure(
        submit_and_drive(
            &mut engine,
            host_request(
                &source,
                "ssh-ng://root@fixture-target.invalid",
                "root@fixture-target.invalid",
            ),
        )
        .await,
    );
    assert_eq!(
        failure.deployment_failure_stage,
        ordinary::DeploymentFailureStage::CopyClosure
    );
    let commands = command_lines(&programs);
    assert!(
        commands.iter().all(
            |line| !line.contains("nix-env -p /nix/var/nix/profiles/system")
                && !line.contains("/bin/switch-to-configuration boot")
        ),
        "{commands:?}"
    );
}

const HOME_ROSTER: &str = r#"[ { alice alice-home.service /nix/store/11111111111111111111111111111111-alice-home } { bob bob-home.service /nix/store/22222222222222222222222222222222-bob-home } { carol carol-home.service /nix/store/33333333333333333333333333333333-carol-home } ]"#;

async fn set_home_roster_layout(engine: &mut SchemaRuntime) {
    use lojix::runtime_flow::{
        NexusAction, NexusEngine as _, NexusWork, OriginRoute, Routable as _, Routed as _,
        SignalInput, SignalOutput,
    };
    let work = NexusWork::SignalArrived(SignalInput::MetaInput(
        meta::MetaIngress::SetTargetLayout(meta_signal_lojix::TargetLayout {
            home_activations_path_option: Some(meta_signal_lojix::HomeActivationsPath(
                "home-activations.datom".into(),
            )),
        }),
    ))
    .with_origin_route(OriginRoute::new(0));
    assert!(matches!(
        engine.execute(work).await.into_root(),
        NexusAction::ReplyToSignal(SignalOutput::MetaOutput(meta::MetaEgress::TargetLayoutSet(
            _
        )))
    ));
}

fn fake_embedded_homes(programs: &Path) {
    fake_programs(programs, false, false);
    let nix = programs.join("nix");
    let old = fs::read_to_string(&nix).expect("read fake Nix");
    write_executable(&nix, &old.replace("case \"$1\" in", &format!(
        "case \"$1 $2\" in\n 'store ls') cat \"$dir/listing\"; exit;;\n 'store cat') printf '%s\\n' '{HOME_ROSTER}'; exit;;\nesac\ncase \"$1\" in",
    )));
    let ssh = programs.join("ssh");
    let old = fs::read_to_string(&ssh).expect("read fake SSH");
    write_executable(
        &ssh,
        &old.replace(
            "exit 0",
            r#"
case "$*" in
  *'bob-home.service'*'start'*) exit 91;;
  *'start'*'bob-home.service'*) echo 'unit failed' >&2; exit 91;;
  *'runuser'*'carol'*) echo 'profile failed' >&2; exit 92;;
  *'journalctl'*'bob-home.service'*) echo 'bob fixture journal';;
esac
exit 0"#,
        ),
    );
}

#[tokio::test]
async fn complete_host_reports_then_switches_and_runs_ordered_homes_even_when_they_differ() {
    use lojix::runtime_flow::{
        NexusAction, NexusEngine as _, NexusWork, OriginRoute, Routable as _, Routed as _,
        SignalInput, SignalOutput,
    };
    use signal_lojix::{HomeActivationStage, HomeComparison, HomeOutcome};
    let directory = tempfile::tempdir().expect("tempdir");
    let programs = directory.path().join("programs");
    fake_embedded_homes(&programs);
    fs::write(programs.join("listing"), r#"{"type":"directory","entries":{"home-activations.datom":{"type":"regular","size":348}}}"#).unwrap();
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);
    set_home_roster_layout(&mut engine).await;
    for tool in [
        TargetToolSetting::Systemctl(meta_signal_lojix::SystemctlPath(
            "/fixture/bin/systemctl".into(),
        )),
        TargetToolSetting::Runuser(meta_signal_lojix::RunuserPath(
            "/fixture/bin/runuser".into(),
        )),
        TargetToolSetting::NixEnv(meta_signal_lojix::NixEnvPath("/fixture/bin/nix-env".into())),
    ] {
        engine.store().set_target_tool(tool).unwrap();
    }
    let route = "ssh-ng://root@fixture-target.invalid";
    let mut host = host_deployment(
        &source,
        route,
        "root@fixture-target.invalid",
        meta::SecretsInput::NoSecrets,
    );
    host.host_composition = ordinary::HostComposition::CompleteHost;
    for action in [
        meta::HostDeployAction::Realize,
        meta::HostDeployAction::ActivateNow,
        meta::HostDeployAction::Realize,
    ] {
        fs::write(programs.join("commands"), "").unwrap();
        host.host_deploy_action = action;
        let meta::MetaEgress::DeployTerminal(record) =
            submit_and_drive(&mut engine, meta::DeploySubmission::Host(host.clone())).await
        else {
            panic!("expected deployment terminal");
        };
        let work = NexusWork::SignalArrived(SignalInput::OrdinaryInput(
            ordinary::OrdinaryIngress::QueryGenerations(
                ordinary::GenerationSelection::ByDeployment(ordinary::DeploymentLookup::new(
                    record.deployment_identifier.clone(),
                )),
            ),
        ))
        .with_origin_route(OriginRoute::new(0));
        let NexusAction::ReplyToSignal(SignalOutput::OrdinaryOutput(
            ordinary::OrdinaryEgress::GenerationsQueried(listing),
        )) = engine.execute(work).await.into_root()
        else {
            panic!("expected generation listing");
        };
        let reports = &listing.deployment_homes_vector[0].home_report_vector;
        assert_eq!(
            reports
                .iter()
                .map(|report| report.home_activation.user_name.0.as_str())
                .collect::<Vec<_>>(),
            ["alice", "bob", "carol"]
        );
        let commands = command_lines(&programs);
        let read = position(&commands, "remote roster read", |line| {
            line == format!(
                "nix <store> <cat> <--store> <{route}> <{OUTPUT}/home-activations.datom>"
            )
        });
        if action == meta::HostDeployAction::Realize {
            assert_eq!(
                record.optional_deployment_terminal,
                Some(meta::DeploymentTerminal::Succeeded)
            );
            assert!(
                reports
                    .iter()
                    .all(|report| report.home_outcome_option.is_none())
            );
            let already_activated = *record.deployment_identifier.payload() > 1;
            assert_eq!(
                matches!(reports[0].home_comparison, HomeComparison::Same),
                already_activated
            );
            assert!(
                reports[1..]
                    .iter()
                    .all(|report| matches!(report.home_comparison, HomeComparison::Differs(_)))
            );
            assert!(
                commands
                    .iter()
                    .all(|line| !line.contains("/switch-to-configuration")
                        && !line.contains("/fixture/bin/systemctl"))
            );
        } else {
            let Some(meta::DeploymentTerminal::Failed(failure)) =
                record.optional_deployment_terminal
            else {
                panic!("expected partial failure");
            };
            assert_eq!(
                failure.deployment_terminal_reason,
                meta::DeploymentTerminalReason::HomeActivationFailed
            );
            let detail = failure
                .optional_failure_evidence
                .expect("failure evidence")
                .failure_detail;
            assert!(detail.payload().contains("bob") && detail.payload().contains("UnitStart"));
            let switched = position(&commands, "system switched", |line| {
                line.contains("/switch-to-configuration switch")
            });
            let alice = position(&commands, "alice start", |line| {
                line.contains(" start -- ") && line.contains("alice-home.service")
            });
            let profile = position(&commands, "alice profile", |line| {
                line.contains("/fixture/bin/runuser") && line.contains(" -u alice ")
            });
            let bob = position(&commands, "bob start", |line| {
                line.contains(" start -- ") && line.contains("bob-home.service")
            });
            let carol = position(&commands, "carol profile", |line| {
                line.contains("/fixture/bin/runuser") && line.contains(" -u carol ")
            });
            assert!(
                read < switched
                    && switched < alice
                    && alice < profile
                    && profile < bob
                    && bob < carol
            );
            assert!(
                !commands
                    .iter()
                    .any(|line| line.contains("/fixture/bin/runuser") && line.contains(" -u bob "))
            );
            assert!(matches!(
                reports[0].home_outcome_option,
                Some(HomeOutcome::Activated(_))
            ));
            assert!(
                matches!(&reports[1].home_outcome_option, Some(HomeOutcome::Failed(failure)) if failure.home_activation_stage == HomeActivationStage::UnitStart)
            );
            assert!(
                matches!(&reports[2].home_outcome_option, Some(HomeOutcome::Failed(failure)) if failure.home_activation_stage == HomeActivationStage::ProfileSet)
            );
            assert_eq!(
                listing.generation_vector.len(),
                2,
                "only host and successful Home"
            );
            assert!(
                listing
                    .generation_vector
                    .iter()
                    .all(|generation| generation.generation_slot
                        == ordinary::GenerationSlot::Current)
            );
            assert!(
                listing
                    .generation_vector
                    .iter()
                    .any(|generation| generation.deployment_environment
                        == ordinary::DeploymentEnvironment::UserEnvironment("alice".into()))
            );
        }
    }
}

#[tokio::test]
async fn complete_host_only_reads_homes_for_realize_and_switch_and_never_follows_a_roster_symlink()
{
    let directory = tempfile::tempdir().unwrap();
    let programs = directory.path().join("programs");
    fake_embedded_homes(&programs);
    let source = directory.path().join("horizon-definition.datom");
    common::write_hosted_pair(&source);
    let mut engine = remote_runtime(directory.path(), &programs);
    set_home_roster_layout(&mut engine).await;
    let mut host = host_deployment(
        &source,
        "ssh-ng://root@fixture-target.invalid",
        "root@fixture-target.invalid",
        meta::SecretsInput::NoSecrets,
    );
    host.host_composition = ordinary::HostComposition::CompleteHost;
    for action in [
        meta::HostDeployAction::Evaluate,
        meta::HostDeployAction::SetBootProfile,
        meta::HostDeployAction::ScheduleBootOnce,
        meta::HostDeployAction::TestActivation,
    ] {
        fs::write(programs.join("commands"), "").unwrap();
        host.host_deploy_action = action;
        assert!(
            matches!(submit_and_drive(&mut engine, meta::DeploySubmission::Host(host.clone())).await,
                meta::MetaEgress::DeployTerminal(record) if record.optional_deployment_terminal == Some(meta::DeploymentTerminal::Succeeded)
            ),
            "{action:?}"
        );
        assert!(
            command_lines(&programs)
                .iter()
                .all(|line| !line.contains("nix <store>")
                    && !line.contains("home-activations.datom")),
            "{action:?}"
        );
    }

    host.host_deploy_action = meta::HostDeployAction::ActivateNow;
    fs::write(programs.join("commands"), "").unwrap();
    fs::write(programs.join("listing"), r#"{"type":"directory","entries":{"home-activations.datom":{"type":"symlink","target":"/some/path"}}}"#).unwrap();
    assert!(
        matches!(submit_and_drive(&mut engine, meta::DeploySubmission::Host(host.clone())).await,
            meta::MetaEgress::DeployTerminal(record) if matches!(record.optional_deployment_terminal,
                Some(meta::DeploymentTerminal::Failed(ref failure))
                    if failure.deployment_failure_stage == meta::DeploymentFailureStage::ReadHomes
            )
        )
    );
    assert!(!command_lines(&programs).iter().any(
        |line| line.contains("nix <store> <cat>") || line.contains("/switch-to-configuration")
    ));

    fs::write(programs.join("commands"), "").unwrap();
    fs::write(
        programs.join("listing"),
        r#"{"type":"directory","entries":{}}"#,
    )
    .unwrap();
    assert!(
        matches!(submit_and_drive(&mut engine, meta::DeploySubmission::Host(host)).await,
            meta::MetaEgress::DeployTerminal(record) if record.optional_deployment_terminal == Some(meta::DeploymentTerminal::Succeeded)
        )
    );
    let commands = command_lines(&programs);
    assert!(
        commands
            .iter()
            .any(|line| line.contains("/switch-to-configuration switch"))
    );
    assert!(
        !commands
            .iter()
            .any(|line| line.contains("nix <store> <cat>")
                || line.contains("/fixture/bin/systemctl"))
    );
}
