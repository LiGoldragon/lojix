//! The `lojix` binary greets with the ordinary contract and prints each
//! answer as one Datom line. Completion, not socket closure, ends successfully.

use std::os::unix::net::UnixListener;
use std::process::Command;
use std::thread;
use std::time::Duration;

use datom_codec::Datomizable;
use lojix_client::ReplyLine as _;
use nexus_exchange::{ValueRestoring as _, ValueWriting as _};
use protos::{Protosizable, Textualizable};
use signal::{
    Conclusion, Contracted as _, Delivery, Dispatch, FrameCapacity, FrameReading as _,
    HandshakeReceipt,
};

fn observed(phase: signal_lojix::DeploymentPhase, terminal: bool) -> signal_lojix::Output {
    signal_lojix::Output::DeploymentPhaseObserved(signal_lojix::DeploymentPhaseEvent {
        deployment_identifier: signal_lojix::DeploymentIdentifier(4),
        generation_identifier: signal_lojix::GenerationIdentifier(2),
        cluster_name: signal_lojix::ClusterName("alpha".into()),
        node_name: signal_lojix::NodeName("beacon".into()),
        deployment_phase: phase,
        event_log_position: signal_lojix::EventLogPosition(9),
        transition_marker: signal_lojix::TransitionMarker {
            commit_sequence: signal_lojix::CommitSequence(3),
            state_digest: signal_lojix::StateDigest(3),
        },
        immutable_revision_option: None,
        deployment_terminal_option: terminal.then_some(signal_lojix::DeploymentTerminal::Succeeded),
    })
}

struct ClientOutcome {
    status: std::process::ExitStatus,
    lines: Vec<String>,
    stderr: String,
}

fn run_against(
    replies: Vec<signal_lojix::Output>,
    conclusion: Option<Conclusion>,
) -> ClientOutcome {
    let directory = tempfile::tempdir().expect("socket directory");
    let socket = directory.path().join("ordinary.sock");
    let listener = UnixListener::bind(&socket).expect("bind stand-in Nexus");
    let input = signal_lojix::Input::Unwatch(signal_lojix::SubscriptionClose {
        subscription_token: signal_lojix::SubscriptionToken(1),
    });
    let argument = input.clone().datomize(vec![]).protosize().textualize();
    let nexus = thread::spawn(move || {
        let (mut peer, _) = listener.accept().expect("accept the client");
        let capacity = FrameCapacity::default();
        let timeout = Duration::from_secs(30);
        peer.set_read_timeout(Some(timeout))
            .expect("bound fixture read");
        let greeting: Dispatch<signal_lojix::Input> = peer
            .read_frame(capacity)
            .expect("read greeting")
            .restored()
            .expect("typed greeting");
        let expected = signal_lojix::Input::greeting();
        assert!(matches!(greeting, Dispatch::Greet(greeting) if greeting == expected));
        peer.write_value(
            &Delivery::<signal_lojix::Output>::Greeted(HandshakeReceipt::Greeted(
                expected.contract_digest,
            )),
            timeout,
            capacity,
        )
        .expect("accept the greeting");
        let query: Dispatch<signal_lojix::Input> = peer
            .read_frame(capacity)
            .expect("read query")
            .restored()
            .expect("typed query");
        assert!(matches!(query, Dispatch::Query(query) if query == input));
        for reply in replies {
            peer.write_value(&Delivery::Answer(reply), timeout, capacity)
                .expect("deliver answer");
        }
        if let Some(conclusion) = conclusion {
            peer.write_value(
                &Delivery::<signal_lojix::Output>::End(conclusion),
                timeout,
                capacity,
            )
            .expect("end the exchange");
        }
    });
    let output = Command::new(env!("CARGO_BIN_EXE_lojix"))
        .env("LOJIX_ORDINARY_SOCKET", &socket)
        .env("LOJIX_EXCHANGE_STARTUP", lojix_fixtures::EXCHANGE_STARTUP)
        .arg(argument)
        .output()
        .expect("run lojix");
    nexus.join().expect("stand-in Nexus");
    let lines = String::from_utf8(output.stdout)
        .expect("utf-8 output")
        .lines()
        .map(str::to_owned)
        .collect();
    ClientOutcome {
        status: output.status,
        lines,
        stderr: String::from_utf8(output.stderr).expect("utf-8 errors"),
    }
}

#[test]
fn each_answer_is_one_line_until_the_nexus_completes() {
    let ClientOutcome {
        status,
        lines,
        stderr,
    } = run_against(
        vec![
            signal_lojix::Output::DeploymentsWatched(signal_lojix::SubscriptionOpened {
                subscription_token: signal_lojix::SubscriptionToken(1),
                commit_sequence: signal_lojix::CommitSequence(3),
            }),
            observed(signal_lojix::DeploymentPhase::Building, false),
            observed(signal_lojix::DeploymentPhase::Completed, true),
        ],
        Some(Conclusion::Completed),
    );
    assert!(stderr.is_empty(), "{stderr}");
    assert_eq!(status.code(), Some(0));
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(lines[0].starts_with("DeploymentsWatched."), "{}", lines[0]);
    assert!(
        lines[1].starts_with("DeploymentPhaseObserved."),
        "{}",
        lines[1]
    );
    assert!(
        lines[2].starts_with("DeploymentPhaseObserved."),
        "{}",
        lines[2]
    );
}

#[test]
fn one_answer_followed_by_completion_is_one_line() {
    let unwatched = signal_lojix::Output::Unwatched(signal_lojix::SubscriptionClosed {
        subscription_token: signal_lojix::SubscriptionToken(1),
    });
    let ClientOutcome {
        status,
        lines,
        stderr,
    } = run_against(vec![unwatched.clone()], Some(Conclusion::Completed));
    assert!(stderr.is_empty(), "{stderr}");
    assert_eq!(status.code(), Some(0));
    assert_eq!(lines, vec![unwatched.line()]);
}

#[test]
fn a_peer_that_closes_after_an_answer_without_completion_is_an_error() {
    let reply = observed(signal_lojix::DeploymentPhase::Building, false);
    let ClientOutcome {
        status,
        lines,
        stderr,
    } = run_against(vec![reply.clone()], None);
    assert_eq!(lines, vec![reply.line()]);
    assert_eq!(status.code(), Some(2));
    assert!(stderr.contains("ClosedBeforeEnd"), "{stderr}");
}
