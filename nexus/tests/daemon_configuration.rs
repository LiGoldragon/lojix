//! Isolated process witnesses for the Lojix Nexus launch datum.

#[path = "support/exchange.rs"]
mod exchange_fixture;

use std::fs;
use std::io::{BufRead, BufReader};
use std::os::unix::net::{UnixDatagram, UnixStream};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Barrier, mpsc};
use std::thread;
use std::time::Duration;

use lojix::daemon::NexusReadiness;
use lojix::{LegacyConfigurationArchivable as _, LegacyStartupConfiguration};
use nexus_exchange::{ExchangeError, ValueRestoring as _, ValueWriting as _};
use signal::{
    Conclusion, Contracted as _, Delivery, Dispatch, ExchangeFault, FrameCapacity,
    FrameReading as _, HandshakeReceipt, Restorable, Signal, Signalizable,
};

/// The backstop, and nothing else. The success path waits on the readiness the
/// Nexus announces, not on a clock: a five-second deadline that holds on this
/// machine is a lie on a loaded remote builder, and the test that believed it
/// failed there while passing here. This bound exists only so that a Nexus
/// wedged before readiness cannot take the harness down with it, and it is far
/// above any real startup on any builder.
const READINESS_BACKSTOP: Duration = Duration::from_secs(300);

fn text(value: &str) -> String {
    value.to_owned()
}

#[test]
fn legacy_configuration_archive_remains_available_to_the_offline_migrator() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("daemon-configuration.rkyv");
    let configuration = LegacyStartupConfiguration {
        ordinary_socket_path: directory.path().join("ordinary.sock").display().to_string(),
        ordinary_socket_mode: 0o660,
        owner_socket_path: directory.path().join("owner.sock").display().to_string(),
        owner_socket_mode: 0o600,
        state_directory_path: directory.path().join("state").display().to_string(),
        store_path: directory.path().join("lojix.matrix").display().to_string(),
        daemon_host: "fixture-daemon".to_string(),
        test_defaults: None,
    };
    configuration.write_rkyv_file(&path).expect("write archive");
    assert_eq!(
        LegacyStartupConfiguration::from_rkyv_file(&path).expect("decode archive"),
        configuration
    );
}

#[test]
fn daemon_rejects_a_malformed_startup_argument_before_discovering_state() {
    let directory = tempfile::tempdir().expect("temporary isolation roots");
    let output = Command::new(env!("CARGO_BIN_EXE_lojix-nexus"))
        .arg("legacy-startup.rkyv")
        .env("XDG_RUNTIME_DIR", directory.path().join("runtime"))
        .env("XDG_STATE_HOME", directory.path().join("state"))
        .output()
        .expect("run daemon with forbidden argument");
    assert!(!output.status.success());
    assert!(output_text(&output).contains("Datom request did not decode"));
    assert!(!directory.path().join("state/lojix/lojix.matrix").exists());
}

#[test]
fn daemon_requires_authored_transport_startup_before_opening_memory() {
    let directory = tempfile::tempdir().expect("temporary isolation roots");
    let runtime = directory.path().join("runtime");
    let state = directory.path().join("state");
    let output = Command::new(env!("CARGO_BIN_EXE_lojix-nexus"))
        .arg(format!(
            "{{ {{ «{}» «{}» }} None {{ 0 }} None }}",
            runtime.display(),
            state.display()
        ))
        .env("LOJIX_EXCHANGE_STARTUP", lojix_fixtures::EXCHANGE_STARTUP)
        .output()
        .expect("launch without transport datum");
    assert!(!output.status.success());
    assert!(output_text(&output).contains("frame progress deadline"));
    assert!(!state.exists(), "refusal precedes opening Memory");
}

#[test]
fn listeners_require_their_own_greeting_before_typed_queries() {
    let directory = tempfile::tempdir().expect("temporary isolation roots");
    let runtime = directory.path().join("runtime");
    let state = directory.path().join("state");
    let ordinary = runtime.join("lojix/ordinary.sock");
    let owner = runtime.join("lojix/meta.sock");
    let mut daemon = start_daemon(&runtime, &state);
    announced_readiness(&mut daemon, "typed greeting test");

    let Err(ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(expected))) =
        exchange_fixture::greet::<meta_signal_lojix::Input, signal_lojix::Output>(&ordinary)
    else {
        panic!("the ordinary listener must refuse the owner greeting");
    };
    assert_eq!(expected, signal_lojix::Input::contract_digest());
    let Err(ExchangeError::GreetingRefused(HandshakeReceipt::ContractMismatch(expected))) =
        exchange_fixture::greet::<signal_lojix::Input, meta_signal_lojix::Output>(&owner)
    else {
        panic!("the owner listener must refuse the ordinary greeting");
    };
    assert_eq!(expected, meta_signal_lojix::Input::contract_digest());

    let configure = configuration(&ordinary, &owner, &state, "must-not-be-configured");
    reject_ungreeted::<_, signal_lojix::Output>(
        &ordinary,
        signal_lojix::Input::Configure(configure.clone()),
    );
    reject_ungreeted::<_, meta_signal_lojix::Output>(
        &owner,
        meta_signal_lojix::Input::Configure(configure.clone()),
    );

    let meta_signal_lojix::Output::ConfigurationReversed(current) =
        meta_exchange(&owner, meta_signal_lojix::Input::ReverseConfiguration)
    else {
        panic!("the correctly greeted owner receives its typed response and completion");
    };
    assert_ne!(
        current.lojix_nexus_configuration.daemon_host,
        configure.daemon_host
    );
    assert!(!current.meta_configure_occurred.0);
    stop_daemon(daemon, "typed greeting test");
}

fn reject_ungreeted<Q, R>(socket: &Path, query: Q)
where
    Dispatch<Q>: Signalizable,
    Delivery<R>: rkyv::Archive,
    Signal<Delivery<R>>: Restorable<Delivery<R>>,
{
    let mut peer = UnixStream::connect(socket).expect("connect typed peer");
    let capacity = FrameCapacity::default();
    let progress = exchange_fixture::fixture_deadline();
    use lojix::exchange::FrameProgressTiming as _;
    peer.set_read_timeout(Some(progress.duration()))
        .expect("bound fixture read");
    peer.write_value(&Dispatch::Query(query), progress.duration(), capacity)
        .expect("write a query without greeting");
    let delivered: Delivery<R> = peer
        .read_frame(capacity)
        .expect("read greeting fault")
        .restored()
        .expect("typed delivery");
    assert!(matches!(
        delivered,
        Delivery::End(Conclusion::Faulted(ExchangeFault::GreetingExpected))
    ));
}

#[test]
fn launcher_notifies_only_after_both_sockets_are_listening() {
    let directory = tempfile::tempdir().expect("temporary isolation roots");
    let runtime_root = directory.path().join("runtime");
    let state_root = directory.path().join("state");
    let notify_path = directory.path().join("ready");
    let notify = UnixDatagram::bind(&notify_path).expect("bind readiness endpoint");
    notify.set_read_timeout(Some(READINESS_BACKSTOP)).unwrap();
    let readiness = format!("Some.UnixPath.«{}»", notify_path.display());
    let mut daemon = daemon_command_with_readiness(&runtime_root, &state_root, &readiness)
        .env("NOTIFY_SOCKET", directory.path().join("ignored-ready"))
        .spawn()
        .expect("start daemon with the readiness endpoint");
    announced_readiness(&mut daemon, "notify launch");
    let mut notice = [0_u8; 32];
    let length = notify.recv(&mut notice).expect("receive launcher notice");
    assert_eq!(&notice[..length], b"READY=1");
    for name in ["ordinary.sock", "meta.sock"] {
        UnixStream::connect(runtime_root.join("lojix").join(name))
            .expect("listener accepts connections when systemd learns of readiness");
    }
    stop_daemon(daemon, "notify launch");
}

#[test]
fn concurrent_owner_and_ordinary_queries_each_get_their_answer() {
    let directory = tempfile::tempdir().expect("isolated roots");
    let runtime = directory.path().join("runtime");
    let state = directory.path().join("state");
    let ordinary = runtime.join("lojix/ordinary.sock");
    let owner = runtime.join("lojix/meta.sock");
    let mut daemon = start_daemon(&runtime, &state);
    announced_readiness(&mut daemon, "concurrent listeners");

    let start = Barrier::new(4);
    let outcomes = thread::scope(|scope| {
        let mut readers = Vec::new();
        for _ in 0..2 {
            readers.push(scope.spawn(|| {
                start.wait();
                for _ in 0..96 {
                    assert!(matches!(
                        ordinary_exchange(
                            &ordinary,
                            signal_lojix::Input::QueryGenerations(
                                signal_lojix::GenerationSelection::ByNode(
                                    signal_lojix::NodeSelector {
                                        cluster_name: signal_lojix::ClusterName(text("fixture")),
                                        node_name: signal_lojix::NodeName(text("fixture")),
                                        requested_generation_artifact_option: None,
                                    }
                                )
                            ),
                        ),
                        signal_lojix::Output::GenerationsQueried(_)
                    ));
                }
            }));
            readers.push(scope.spawn(|| {
                start.wait();
                for _ in 0..96 {
                    assert!(matches!(
                        meta_exchange(&owner, meta_signal_lojix::Input::ReadTargetTools),
                        meta_signal_lojix::Output::TargetToolsRead(_)
                    ));
                }
            }));
        }
        readers
            .into_iter()
            .map(|reader| reader.join())
            .collect::<Vec<_>>()
    });
    stop_daemon(daemon, "concurrent listeners");
    for outcome in outcomes {
        outcome.expect("all typed exchanges finish");
    }
}

#[test]
fn daemon_persists_lifecycle_and_uses_desired_sockets_on_restart() {
    let directory = tempfile::tempdir().expect("temporary isolation roots");
    let runtime_root = directory.path().join("runtime");
    let state_root = directory.path().join("state");
    fs::create_dir_all(&runtime_root).expect("isolated runtime root");
    fs::create_dir_all(&state_root).expect("isolated state root");
    let initial_runtime = runtime_root.join("lojix");
    let initial_state = state_root.join("lojix");
    let ordinary_socket = initial_runtime.join("ordinary.sock");
    let meta_socket = initial_runtime.join("meta.sock");
    let store = initial_state.join("lojix.matrix");

    let mut daemon = start_daemon(&runtime_root, &state_root);
    assert_eq!(
        announced_readiness(&mut daemon, "first start"),
        vec![
            ordinary_socket.display().to_string(),
            meta_socket.display().to_string(),
        ],
        "the Nexus must name both bound listeners when it announces readiness"
    );

    let ordinary_configuration = configuration(
        &ordinary_socket,
        &meta_socket,
        &initial_state,
        "ordinary-configured-host",
    );
    let signal_lojix::Output::Configured(ordinary_receipt) = ordinary_exchange(
        &ordinary_socket,
        signal_lojix::Input::Configure(ordinary_configuration.clone()),
    ) else {
        panic!("ordinary Configure must return a typed receipt")
    };
    assert_eq!(
        ordinary_receipt.lojix_nexus_configuration,
        ordinary_configuration
    );
    assert!(!ordinary_receipt.meta_configure_occurred.0);

    let next_runtime = runtime_root.join("configured");
    let next_ordinary_socket = next_runtime.join("ordinary.sock");
    let next_meta_socket = next_runtime.join("meta.sock");
    let meta_configuration = configuration(
        &next_ordinary_socket,
        &next_meta_socket,
        &initial_state,
        "meta-configured-host",
    );
    let meta_signal_lojix::Output::Configured(meta_receipt) = meta_exchange(
        &meta_socket,
        meta_signal_lojix::Input::Configure(meta_configuration.clone()),
    ) else {
        panic!("meta Configure must return a typed receipt")
    };
    assert_eq!(meta_receipt.lojix_nexus_configuration, meta_configuration);
    assert!(meta_receipt.meta_configure_occurred.0);

    assert!(matches!(
        ordinary_exchange(
            &ordinary_socket,
            signal_lojix::Input::Configure(ordinary_configuration),
        ),
        signal_lojix::Output::ConfigurationRejected(signal_lojix::ConfigurationRejection {
            configuration_rejection_reason:
                signal_lojix::ConfigurationRejectionReason::OrdinaryConfigureClosed,
        })
    ));

    let meta_signal_lojix::Output::ConfigurationReversed(reversed) =
        meta_exchange(&meta_socket, meta_signal_lojix::Input::ReverseConfiguration)
    else {
        panic!("meta reversal must return the desired configuration")
    };
    assert_eq!(reversed.lojix_nexus_configuration, meta_configuration);
    assert!(!reversed.meta_configure_occurred.0);

    stop_daemon(daemon, "configured daemon");
    assert!(store.exists(), "stable XDG-discovered Memory must persist");

    let mut restarted = start_daemon(&runtime_root, &state_root);
    assert_eq!(
        announced_readiness(&mut restarted, "restart"),
        vec![
            next_ordinary_socket.display().to_string(),
            next_meta_socket.display().to_string(),
        ],
        "a restarted Nexus must announce the desired listeners it resumed onto"
    );
    let reply = ordinary_exchange(
        &next_ordinary_socket,
        signal_lojix::Input::QueryGenerations(signal_lojix::GenerationSelection::ByNode(
            signal_lojix::NodeSelector {
                cluster_name: signal_lojix::ClusterName(text("fresh-cluster")),
                node_name: signal_lojix::NodeName(text("fresh-node")),
                requested_generation_artifact_option: None,
            },
        )),
    );
    assert!(matches!(reply, signal_lojix::Output::GenerationsQueried(_)));
    stop_daemon(restarted, "restarted daemon");
}

/// The Nexus over a live-shaped store whose deploy-job row and configuration
/// row were archived in a layout the current schema cannot read: it starts,
/// sets both aside, logs each by table and key, rebuilds its configuration from
/// its built-in one, and answers a generation query.
#[test]
fn nexus_over_undecodable_rows_quarantines_them_and_answers_a_query() {
    let directory = tempfile::tempdir().expect("temporary isolation roots");
    let runtime_root = directory.path().join("runtime");
    let state_root = directory.path().join("state");
    let store = state_root.join("lojix").join("lojix.matrix");
    fs::create_dir_all(store.parent().expect("store directory")).expect("state directory");
    fs::create_dir_all(&runtime_root).expect("isolated runtime root");
    drop(<lojix::Store as lojix::DurableStore>::open(&store).expect("create current store"));

    let database = redb::Database::open(&store).expect("open redb to plant undecodable rows");
    let transaction = database.begin_write().expect("begin write");
    {
        let archived_before: &[u8] = b"a row archived before the Horizon bump";
        let mut deploy_jobs = transaction
            .open_table(redb::TableDefinition::<String, &[u8]>::new("deploy-job"))
            .expect("deploy-job");
        deploy_jobs
            .insert("19".to_string(), &archived_before)
            .expect("plant deploy-job row");
        let mut configuration = transaction
            .open_table(redb::TableDefinition::<String, &[u8]>::new(
                "nexus-configuration",
            ))
            .expect("nexus-configuration");
        configuration
            .insert("desired".to_string(), &archived_before)
            .expect("plant configuration row");
    }
    transaction.commit().expect("commit undecodable rows");
    drop(database);

    let mut daemon = start_daemon(&runtime_root, &state_root);
    let ordinary_socket = runtime_root.join("lojix").join("ordinary.sock");
    assert_eq!(
        announced_readiness(&mut daemon, "start over undecodable rows"),
        vec![
            ordinary_socket.display().to_string(),
            runtime_root
                .join("lojix")
                .join("meta.sock")
                .display()
                .to_string(),
        ],
        "the rebuilt configuration is the Nexus's built-in one"
    );
    let reply = ordinary_exchange(
        &ordinary_socket,
        signal_lojix::Input::QueryGenerations(signal_lojix::GenerationSelection::ByNode(
            signal_lojix::NodeSelector {
                cluster_name: signal_lojix::ClusterName(text("fixture-cluster")),
                node_name: signal_lojix::NodeName(text("fixture-node")),
                requested_generation_artifact_option: None,
            },
        )),
    );
    assert!(matches!(reply, signal_lojix::Output::GenerationsQueried(_)));
    let output = stopped_daemon_output(daemon, "daemon over undecodable rows");
    let stderr = String::from_utf8_lossy(&output.stderr);
    for line in [
        "lojix-nexus: RowQuarantined.{ deploy-job 19 «",
        "lojix-nexus: RowQuarantined.{ nexus-configuration desired «",
        "lojix-nexus: NexusConfigurationRebuilt.{ nexus-configuration BuiltIn }",
    ] {
        assert_eq!(
            stderr.matches(line).count(),
            1,
            "expected exactly one {line:?} in the Nexus log:\n{stderr}"
        );
    }
}

fn configuration(
    ordinary_socket: &Path,
    meta_socket: &Path,
    state_directory: &Path,
    daemon_host: &str,
) -> signal_lojix::LojixNexusConfiguration {
    signal_lojix::LojixNexusConfiguration {
        ordinary_socket_path: signal_lojix::OrdinarySocketPath(
            ordinary_socket.display().to_string(),
        ),
        ordinary_socket_mode: signal_lojix::OrdinarySocketMode(0o660),
        owner_socket_path: signal_lojix::OwnerSocketPath(meta_socket.display().to_string()),
        owner_socket_mode: signal_lojix::OwnerSocketMode(0o600),
        state_directory_path: signal_lojix::StateDirectoryPath(
            state_directory.display().to_string(),
        ),
        daemon_host: signal_lojix::DaemonHost(daemon_host.to_string()),
        test_defaults_choice: signal_lojix::TestDefaultsChoice::NoTestDefaults,
    }
}

fn daemon_command(runtime_root: &Path, state_root: &Path) -> Command {
    daemon_command_with_readiness(runtime_root, state_root, "None")
}

fn daemon_command_with_readiness(
    runtime_root: &Path,
    state_root: &Path,
    readiness: &str,
) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lojix-nexus"));
    command
        .arg(exchange_fixture::launch_datum(
            runtime_root,
            state_root,
            readiness,
        ))
        .env("XDG_RUNTIME_DIR", runtime_root.join("ignored"))
        .env("XDG_STATE_HOME", state_root.join("ignored"))
        .env("LOJIX_EXCHANGE_STARTUP", "{ 0 }")
        .env("LOJIX_STORE_STARTUP", "old launcher datum must not be read")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn start_daemon(runtime_root: &Path, state_root: &Path) -> Child {
    daemon_command(runtime_root, state_root)
        .spawn()
        .expect("start lojix-nexus with its datum")
}

/// Wait for the event the Nexus announces when both listeners are bound, and
/// answer with the socket paths it named. The wait ends on the announcement, or
/// on the child's standard output closing — which is what happens when the
/// Nexus exits before becoming ready, so a failed startup is reported at once
/// rather than after a deadline.
fn announced_readiness(daemon: &mut Child, occasion: &str) -> Vec<String> {
    let stdout = daemon.stdout.take().expect("piped Nexus standard output");
    let (announced, arrival) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout)
            .lines()
            .map_while(std::result::Result::ok)
        {
            if line.starts_with(<lojix::NexusConfiguration as NexusReadiness>::READY) {
                let _ = announced.send(Some(line));
                return;
            }
        }
        let _ = announced.send(None);
    });
    match arrival.recv_timeout(READINESS_BACKSTOP) {
        Ok(Some(line)) => line
            .trim_start_matches('(')
            .trim_end_matches(')')
            .split_whitespace()
            .skip(1)
            .map(str::to_owned)
            .collect(),
        Ok(None) => panic!(
            "lojix-nexus closed its standard output without announcing readiness on {occasion}"
        ),
        Err(_) => panic!("lojix-nexus never announced readiness on {occasion}"),
    }
}

fn ordinary_exchange(socket: &Path, request: signal_lojix::Input) -> signal_lojix::Output {
    exchange_fixture::one_answer(socket, request)
}

fn meta_exchange(socket: &Path, request: meta_signal_lojix::Input) -> meta_signal_lojix::Output {
    exchange_fixture::one_answer(socket, request)
}

fn stop_daemon(daemon: Child, name: &str) {
    stopped_daemon_output(daemon, name);
}

fn stopped_daemon_output(daemon: Child, name: &str) -> Output {
    let process_identifier =
        rustix::process::Pid::from_raw(daemon.id() as i32).expect("child process identifier");
    rustix::process::kill_process(process_identifier, rustix::process::Signal::TERM)
        .expect("send service-manager SIGTERM");
    let output = daemon.wait_with_output().expect("wait for daemon stop");
    assert!(output.status.success(), "{name}: {}", output_text(&output));
    output
}

fn output_text(output: &Output) -> String {
    format!(
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}
