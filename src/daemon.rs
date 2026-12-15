//! The lojix daemon loop — two authority-tiered unix sockets driving the
//! handwritten Nexus runner.
//!
//! Resolves the port-plan §4.4 blocker by binding two `AsyncListenerSocket`s on
//! one `AsyncMultiListenerDaemon` (the runtime's two-socket primitive), each
//! tagged by its authority role. `handle_stream` decodes the length-prefixed wire frame
//! for the arriving role into a `SignalInput`, then awaits
//! `NexusEngine::execute` (which runs the `Runner` continuation loop —
//! the deploy pipeline included), and encodes the reply back. The runtime engine
//! is the single source of routing truth; there is no inline request `Store`.

use crate::Payload;
use crate::TransitionJournal as _;
use crate::deployment_archive::DeploymentArchiving as _;
use crate::detached_observers::RegistersObservers as _;
use crate::runtime_flow::{Routable, Routed};
use crate::schema_runtime::{
    DaemonRuntime as _, DeployDriving as _, DeployJobResuming as _, DetachedActivation as _,
    DetachedDeploymentRecording as _, DetachedObserving as _, RetirementFailure as _,
    RuntimeCore as _, TestDriving as _, UserEnvironmentRetirementIdentity as _,
};
use crate::{DeploymentLedger as _, DurableStore as _, NexusPersistable as _, StoreIntegrity as _};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use kameo::actor::{Actor, ActorRef, Spawn};
use kameo::error::Infallible;
use kameo::message::{Context, Message};
use signal::{AsyncFrameReading, AsyncFrameWriting, ByteViewable, FrameBody, FrameCapacity};
use triad_runtime::{
    AcceptedConnection, AsyncListenerSocket, AsyncMultiConnectionRuntime, AsyncMultiListenerDaemon,
    AsyncMultiListenerDaemonError, ConnectionContext, PeerIdentity, RequestConcurrencyLimit,
    RequestErrorLog, SocketMode, UnixCredentials,
};

// The inbound request-frame body cap comes from the shared Signal frame
// capacity (8 MiB). A lojix request is a few hundred bytes; the cap bounds a
// hostile length prefix far below the 4 GiB a bare u32 prefix could
// pre-allocate (audit R1).

/// How long the daemon waits for a connected client to send its request frame
/// before dropping the stream — bounds the connect-and-never-send wedge of the
/// serial accept loop (audit R2). A legitimate client sends immediately.
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Reading one meta-socket frame body as the request it archives.
trait MetaRequestFraming {
    fn meta_request(&self) -> Result<meta_signal_lojix::Query>;
}

impl MetaRequestFraming for [u8] {
    fn meta_request(&self) -> Result<meta_signal_lojix::Query> {
        use signal::{Restorable, Signal};
        Signal::<meta_signal_lojix::Query>::from(self.to_vec())
            .restore()
            .map_err(|fault| Error::Wire(format!("{fault:?}")))
    }
}

/// Writing one meta-socket reply as the frame body that carries it.
trait MetaResponseFraming {
    fn meta_frame(self) -> Result<Vec<u8>>;
}

impl MetaResponseFraming for meta_signal_lojix::Response {
    fn meta_frame(self) -> Result<Vec<u8>> {
        use signal::{ByteViewable, Signalizable};
        self.signalize()
            .map(|signal| signal.bytes().to_vec())
            .map_err(|fault| Error::Wire(format!("{fault:?}")))
    }
}

/// Writing one ordinary-socket reply as the frame body that carries it.
trait OrdinaryResponseFraming {
    fn ordinary_frame(self) -> Result<Vec<u8>>;
}

impl OrdinaryResponseFraming for signal_lojix::Response {
    fn ordinary_frame(self) -> Result<Vec<u8>> {
        use signal::{ByteViewable, Signalizable};
        self.signalize()
            .map(|signal| signal.bytes().to_vec())
            .map_err(|fault| Error::Wire(format!("{fault:?}")))
    }
}

/// What woke a deployment watch's connection.
enum WatchTurn {
    /// A matching phase event, or `None` once an `Unwatch` ended the watch.
    Observed(Option<memory::DeploymentPhaseEvent>),
    PeerClosed,
    PeerSpoke,
}

use crate::adapters::{Lowerable as _, Raisable as _};
use crate::deployment_watch::{
    DeploymentWatchStream, StreamsDeploymentEvents as _, WatchesDeployments as _,
};
use crate::runtime_flow::{self as nexus, NexusEngine};
use crate::runtime_model as memory;
use crate::schema_runtime::{
    DeploySubmissionOutcome, DetachedActivationObserver, DetachedActivationUnit, JournalReading,
    RuntimeConfiguration, SchemaRuntime, Settlement, TestSubmissionOutcome,
};
use crate::{Error, LojixNexusConfigurable as _, NexusConfiguration, Result, Store};

/// Which authority-tiered socket an arriving stream belongs to. Ordinary is the
/// peer-callable `signal-lojix` surface; Owner is the `meta-signal-lojix`
/// Deploy/Pin/Unpin/Retire surface. Used as the
/// `AsyncMultiConnectionRuntime::Listener` tag so `handle_stream` decodes the
/// correct contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListenerRole {
    Ordinary,
    Owner,
}

impl Display for ListenerRole {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ordinary => formatter.write_str("ordinary"),
            Self::Owner => formatter.write_str("owner"),
        }
    }
}

/// The lojix daemon: configuration plus the schema engine that decides every
/// arriving signal. [`EnvironmentConstructible`] discovers its stable state;
/// [`Runnable`] then binds both sockets and serves forever.
pub struct Daemon {
    configuration: NexusConfiguration,
    state_database_path: std::path::PathBuf,
}

/// Capability to discover the stable Lojix Memory and desired configuration.
pub trait EnvironmentConstructible {
    fn from_environment() -> Result<Self>
    where
        Self: Sized;
}

/// Capability to run a configured Nexus until process termination.
pub trait Runnable {
    fn run(self) -> Result<()>;
}

impl Runnable for Daemon {
    fn run(self) -> Result<()> {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(run_daemon(self))
    }
}

/// The one event a supervisor, an operator or a test may wait on to know that a
/// Nexus is serving: both listeners bound, both started, nothing yet accepted.
/// It is announced once, on standard output, in the same parenthesised form the
/// offline tools use for their terminals.
///
/// A Nexus announces this because the alternative is a clock. A deadline that
/// holds on a developer's machine is a lie on a loaded builder, and a waiter
/// that believes it reports a startup failure that did not happen.
pub trait NexusReadiness {
    /// The head of the announcement. A waiter matches on this and reads the
    /// bound socket paths that follow.
    const READY: &'static str = "(LojixNexusReady";

    /// Say, once, that both listeners are bound and serving.
    fn announce_readiness(&self) -> Result<()>;
}

impl NexusReadiness for NexusConfiguration {
    fn announce_readiness(&self) -> Result<()> {
        let mut standard_output = std::io::stdout().lock();
        writeln!(
            standard_output,
            "{} {} {})",
            Self::READY,
            self.ordinary_socket_path,
            self.owner_socket_path
        )?;
        standard_output.flush()?;
        Ok(())
    }
}

async fn run_daemon(daemon_configuration: Daemon) -> Result<()> {
    let configuration = daemon_configuration.configuration;
    configuration.validate()?;
    let ordinary_socket_mode = u32::try_from(configuration.ordinary_socket_mode).map_err(|_| {
        Error::InvalidNexusConfiguration("ordinary socket mode is outside u32".into())
    })?;
    let owner_socket_mode = u32::try_from(configuration.owner_socket_mode)
        .map_err(|_| Error::InvalidNexusConfiguration("meta socket mode is outside u32".into()))?;
    for path in [
        &configuration.ordinary_socket_path,
        &configuration.owner_socket_path,
    ] {
        if let Some(parent) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::create_dir_all(&configuration.state_directory_path)?;
    let sockets = vec![
        AsyncListenerSocket::new(
            ListenerRole::Ordinary,
            configuration.ordinary_socket_path.clone(),
        )
        .with_socket_mode(SocketMode::new(ordinary_socket_mode)),
        AsyncListenerSocket::new(ListenerRole::Owner, configuration.owner_socket_path.clone())
            .with_socket_mode(SocketMode::new(owner_socket_mode)),
    ];
    let runtime = LojixRuntime::new(
        RuntimeConfiguration::from(&configuration),
        daemon_configuration.state_database_path,
    )
    .await?;
    let request_error_log = RequestErrorLog::new("lojix-nexus");
    let daemon = AsyncMultiListenerDaemon::new(sockets, runtime, request_error_log)
        .with_concurrency_limit(RequestConcurrencyLimit::new(MAXIMUM_CONCURRENT_REQUESTS))
        .bind()
        .await
        .map_err(|error| Error::from(AsyncMultiListenerDaemonError::Listener(error)))?;
    daemon
        .start()
        .await
        .map_err(|error| Error::from(AsyncMultiListenerDaemonError::Start(error)))?;
    // Both listeners are bound and started and nothing has been accepted yet:
    // this is the moment a waiter is entitled to know about, so the Nexus says
    // so rather than leaving a supervisor or a test to guess it from a clock.
    configuration.announce_readiness()?;

    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    loop {
        tokio::select! {
            _ = terminate.recv() => break,
            _ = interrupt.recv() => break,
            result = daemon.serve_next_connection_at(0) => {
                result.map_err(|error| Error::from(AsyncMultiListenerDaemonError::Listener(error)))?;
            }
            result = daemon.serve_next_connection_at(1) => {
                result.map_err(|error| Error::from(AsyncMultiListenerDaemonError::Listener(error)))?;
            }
        }
    }
    daemon
        .stop()
        .await
        .map_err(|error| Error::from(AsyncMultiListenerDaemonError::Stop(error)))
}

impl From<AsyncMultiListenerDaemonError<Error>> for Error {
    fn from(error: AsyncMultiListenerDaemonError<Error>) -> Self {
        match error {
            AsyncMultiListenerDaemonError::Listener(listener_error) => Self::SignalFrame(
                signal::FrameError::Io(std::io::Error::other(listener_error.to_string())),
            ),
            AsyncMultiListenerDaemonError::Start(error)
            | AsyncMultiListenerDaemonError::Stop(error) => error,
        }
    }
}

impl EnvironmentConstructible for Daemon {
    fn from_environment() -> Result<Self> {
        let default_configuration = NexusConfiguration::built_in();
        let state_database_path = NexusConfiguration::discover_store_path()?;
        if let Some(parent) = state_database_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let store =
            Store::open_with_default_configuration(&state_database_path, default_configuration)?;
        let configuration = store.nexus_configuration_state()?.desired_configuration;
        Ok(Self {
            configuration,
            state_database_path,
        })
    }
}

/// Maximum number of requests served concurrently per listener. Each accepted
/// connection is handled in an actor-runtime Tokio task, so a long owner deploy
/// never blocks ordinary socket admission (intent 2alg); this caps live work so
/// a flood cannot exhaust resources.
const MAXIMUM_CONCURRENT_REQUESTS: usize = 64;

/// Maximum number of deploy pipelines running concurrently on the daemon-owned
/// deploy-job executor (up9q). Decoupled from `MAXIMUM_CONCURRENT_REQUESTS`:
/// the per-connection request permit now covers only the short submit-reply, so
/// a long-running deploy no longer holds a request permit for its whole run.
/// This separate cap bounds concurrent pipelines; over it, a `Deploy` is
/// refused with the typed `DeploymentInFlight` rejection rather than queued
/// unbounded. A deploy is a heavyweight nix build + activation, so the bound is
/// small relative to the request cap.
const MAXIMUM_CONCURRENT_DEPLOYS: usize = 8;

/// The `AsyncMultiConnectionRuntime` realization. Owns the SHARED durable
/// `Store` (the concurrency point — locked only briefly per memory operation), the frame
/// codec, and no local listener/thread machinery. The actor runtime admits
/// requests through per-listener gates and spawns each connection task, so BOTH
/// sockets remain responsive while deploys run (intent 2alg, resolving audit
/// 29's serial-model question). Per-request in-flight state lives on the
/// connection's own `SchemaRuntime`, never shared.
struct LojixRuntime {
    store: Arc<Store>,
    configuration: Arc<RuntimeConfiguration>,
    capacity: FrameCapacity,
    owner_authority: OwnerPeerAuthority,
    /// The daemon-owned deploy-job executor. Its `ActorRef` lives here on the
    /// runtime (daemon-lifetime), NOT on a connection task, so an admitted
    /// deploy's pipeline outlives the owner connection that submitted it
    /// (up9q): a dropped client kills only the short submit-reply task.
    deploy_jobs: ActorRef<DeployJobs>,
    /// The daemon-owned test-job executor (Unit 2b). Same decoupling property
    /// as `deploy_jobs`: an admitted test's dispatch pipeline (the real
    /// hermetic `nix build`, or the gated live cycle) outlives the owner
    /// connection that submitted it.
    test_jobs: ActorRef<TestJobs>,
}

trait RuntimeConstructible {
    async fn new(
        configuration: RuntimeConfiguration,
        state_database_path: std::path::PathBuf,
    ) -> Result<Self>
    where
        Self: Sized;
}

impl RuntimeConstructible for LojixRuntime {
    async fn new(
        configuration: RuntimeConfiguration,
        state_database_path: std::path::PathBuf,
    ) -> Result<Self> {
        let store = Arc::new(Store::open(state_database_path)?);
        let configuration = Arc::new(configuration);
        let deploy_jobs = DeployJobs::start(
            store.clone(),
            configuration.clone(),
            MAXIMUM_CONCURRENT_DEPLOYS,
        )
        .await;
        // Read any persisted in-flight deploy-job rows and reconcile them on
        // start (up9q durable resume scaffolding). A clean shutdown leaves no
        // rows; rows present mean a deploy was in flight when the daemon
        // stopped, so the actor decides per row whether to poll the activation
        // unit, re-drive the pipeline, or drop a stale terminal row. A startup
        // reconcile failure is non-fatal: the durable rows remain for the next
        // start, and the daemon still serves new requests.
        let _ = deploy_jobs.ask(ReconcilePersistedJobs).await;
        let test_jobs = TestJobs::start(
            store.clone(),
            configuration.clone(),
            MAXIMUM_CONCURRENT_DEPLOYS,
        )
        .await;
        Ok(Self {
            store,
            configuration,
            capacity: FrameCapacity::default(),
            owner_authority: OwnerPeerAuthority::current_process(),
            deploy_jobs,
            test_jobs,
        })
    }
}

/// The uid/gid policy for privileged owner-socket connections.
///
/// The kernel supplies each accepted Unix-stream peer credential through
/// `triad-runtime`; Lojix admits owner-socket requests only from the same
/// effective uid/gid that launched the daemon. TCP peers carry no Unix
/// credentials and are refused at this privileged surface. The daemon is
/// cluster-operator-owned, so deploy authority stays with that operator account
/// instead of trusting payload claims or socket mode alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OwnerPeerAuthority {
    user_id: u32,
    group_id: u32,
}

/// Capability to establish and enforce the privileged peer identity.
pub trait PeerAuthorizable {
    fn new(user_id: u32, group_id: u32) -> Self
    where
        Self: Sized;
    fn current_process() -> Self
    where
        Self: Sized;
    fn authorize(&self, context: &ConnectionContext) -> Result<()>;
    fn authorize_unix_credentials(&self, credentials: &UnixCredentials) -> Result<()>;
}

impl PeerAuthorizable for OwnerPeerAuthority {
    fn new(user_id: u32, group_id: u32) -> Self {
        Self { user_id, group_id }
    }

    fn current_process() -> Self {
        Self::new(
            rustix::process::geteuid().as_raw(),
            rustix::process::getegid().as_raw(),
        )
    }

    fn authorize(&self, context: &ConnectionContext) -> Result<()> {
        match context.peer() {
            PeerIdentity::Unix(credentials) => self.authorize_unix_credentials(credentials),
            PeerIdentity::Tcp(address) => Err(Error::UnauthorizedOwnerTcpPeer {
                peer_address: address.to_string(),
            }),
        }
    }

    fn authorize_unix_credentials(&self, credentials: &UnixCredentials) -> Result<()> {
        if credentials.user_id() == self.user_id && credentials.group_id() == self.group_id {
            return Ok(());
        }
        Err(Error::UnauthorizedOwnerPeer {
            peer_user_id: credentials.user_id(),
            peer_group_id: credentials.group_id(),
            daemon_user_id: self.user_id,
            daemon_group_id: self.group_id,
        })
    }
}

impl AsyncMultiConnectionRuntime for LojixRuntime {
    type Listener = ListenerRole;
    type Error = Error;

    async fn start(&self) -> Result<()> {
        Ok(())
    }

    async fn stop(&self) -> Result<()> {
        Ok(())
    }

    async fn handle_connection(
        &self,
        listener: Self::Listener,
        connection: AcceptedConnection,
    ) -> Result<()> {
        let worker = RequestWorker {
            store: self.store.clone(),
            configuration: self.configuration.clone(),
            capacity: self.capacity,
            owner_authority: self.owner_authority,
            deploy_jobs: self.deploy_jobs.clone(),
            test_jobs: self.test_jobs.clone(),
        };
        worker.serve(listener, connection).await
    }
}

/// One request, served on its own actor-runtime task. Builds a fresh per-request
/// `SchemaRuntime` over a clone of the shared `Store`, so the in-flight deploy
/// cursor is never shared across concurrent connections (intent 2alg).
struct RequestWorker {
    store: Arc<Store>,
    configuration: Arc<RuntimeConfiguration>,
    capacity: FrameCapacity,
    owner_authority: OwnerPeerAuthority,
    /// The daemon-owned deploy-job executor's handle. A `Deploy` request hands
    /// the submission here and replies the accepted handle; the pipeline runs
    /// on the actor, not this connection task.
    deploy_jobs: ActorRef<DeployJobs>,
    /// The daemon-owned test-job executor's handle (Unit 2b). A `Test` request
    /// hands the submission here and replies the accepted handle; the dispatch
    /// runs on the actor, not this connection task.
    test_jobs: ActorRef<TestJobs>,
}

trait RequestServable {
    async fn serve(self, listener: ListenerRole, connection: AcceptedConnection) -> Result<()>;
    async fn serve_ordinary(&self, connection: &mut AcceptedConnection) -> Result<()>;
    async fn serve_deployment_watch(
        &self,
        connection: &mut AcceptedConnection,
        watch: DeploymentWatchStream,
    ) -> Result<()>;
    async fn serve_owner(&self, connection: &mut AcceptedConnection) -> Result<()>;
    async fn submit_deploy(&self, request: memory::DeploySubmission) -> Result<memory::MetaEgress>;
    async fn submit_user_environment_retirement(
        &self,
        request: memory::UserEnvironmentRetirement,
    ) -> Result<memory::MetaEgress>;
    async fn submit_test(&self, request: memory::TestRequest) -> Result<memory::MetaEgress>;
    async fn read_body(&self, connection: &mut AcceptedConnection) -> Result<FrameBody>;
    async fn execute_request(
        &self,
        listener: ListenerRole,
        signal_input: nexus::SignalInput,
    ) -> Result<nexus::SignalOutput>;
    async fn execute_with_store(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        listener: ListenerRole,
        signal_input: nexus::SignalInput,
    ) -> Result<nexus::SignalOutput>;
    fn ordinary_reply(output: nexus::SignalOutput) -> Result<memory::OrdinaryEgress>;
    fn meta_reply(output: nexus::SignalOutput) -> Result<memory::MetaEgress>;
}

impl RequestServable for RequestWorker {
    async fn serve(self, listener: ListenerRole, mut connection: AcceptedConnection) -> Result<()> {
        match listener {
            ListenerRole::Ordinary => self.serve_ordinary(&mut connection).await,
            ListenerRole::Owner => self.serve_owner(&mut connection).await,
        }
    }

    async fn serve_ordinary(&self, connection: &mut AcceptedConnection) -> Result<()> {
        let body = self.read_body(connection).await?;
        use signal::{Restorable, Signal};
        let input = Signal::<signal_lojix::Query>::from(body.bytes().to_vec())
            .restore()
            .map_err(|fault| Error::Wire(format!("{fault:?}")))?;
        let watches_deployments = matches!(input, signal_lojix::Query::WatchDeployments(_));
        let output = self
            .execute_request(
                ListenerRole::Ordinary,
                nexus::SignalInput::OrdinaryInput(input.lower()?),
            )
            .await?;
        let reply = Self::ordinary_reply(output)?;
        // A deployment watch the engine opened is claimed before anything else
        // can fail, so a watcher is never left registered with no connection:
        // the claimed stream removes it when dropped.
        let watch = match (&reply, watches_deployments) {
            (memory::OrdinaryEgress::Watching(opened), true) => self
                .store
                .deployment_watchers()
                .claim(*opened.subscription_token.payload()),
            _ => None,
        };
        connection
            .stream_mut()
            .write_frame(
                &FrameBody::from(reply.raise()?.ordinary_frame()?),
                self.capacity,
            )
            .await?;
        // An ordinary input closes after its one reply; a deployment watch
        // keeps its connection and writes each matching event.
        match watch {
            Some(watch) => self.serve_deployment_watch(connection, watch).await,
            None => Ok(()),
        }
    }

    /// Write each committed phase event the watch matches as one
    /// `DeploymentPhaseObserved` frame, until the peer closes or an `Unwatch`
    /// ends the watch. Either way the watch is dropped, which removes its
    /// watcher, the end is logged, and the connection closes. The peer sends
    /// nothing after its request; reading it only tells when it goes.
    async fn serve_deployment_watch(
        &self,
        connection: &mut AcceptedConnection,
        mut watch: DeploymentWatchStream,
    ) -> Result<()> {
        use tokio::io::AsyncReadExt;
        let subscription_token = watch.subscription_token();
        let (mut peer, mut writer) = connection.stream_mut().split();
        let mut unread = [0_u8; 256];
        let end = loop {
            let turn = tokio::select! {
                event = watch.next_event() => WatchTurn::Observed(event),
                read = peer.read(&mut unread) => match read {
                    Ok(0) | Err(_) => WatchTurn::PeerClosed,
                    Ok(_) => WatchTurn::PeerSpoke,
                },
            };
            match turn {
                WatchTurn::Observed(Some(event)) => {
                    let frame = signal_lojix::Response::DeploymentPhaseObserved(event.raise()?)
                        .ordinary_frame()?;
                    if writer
                        .write_frame(&FrameBody::from(frame), self.capacity)
                        .await
                        .is_err()
                    {
                        break "PeerClosed";
                    }
                }
                WatchTurn::Observed(None) => break "Unwatched",
                WatchTurn::PeerClosed => break "PeerClosed",
                WatchTurn::PeerSpoke => {}
            }
        };
        drop(watch);
        eprintln!("lojix-nexus: DeploymentWatchEnded.{{ {subscription_token} {end} }}");
        Ok(())
    }

    async fn serve_owner(&self, connection: &mut AcceptedConnection) -> Result<()> {
        self.owner_authority.authorize(connection.context())?;
        let body = self.read_body(connection).await?;
        let input = body.bytes().meta_request()?;
        let input = input.lower()?;
        // Deploy and standalone Home retirement decouple from this connection
        // task: the deploy-job actor owns their effects, this task only submits
        // and replies the accepted handle. Pin/Unpin/generation Retire remain
        // fast synchronous writes.
        let reply = match input {
            memory::MetaIngress::Deploy(request) => self.submit_deploy(request).await?,
            memory::MetaIngress::RetireUserEnvironment(request) => {
                self.submit_user_environment_retirement(request).await?
            }
            // A `Test` decouples from this connection task exactly like a
            // `Deploy` (Unit 2b): the test-job actor owns the dispatch pipeline
            // (the real `nix build` of the hermetic check, or the gated live
            // cycle), this task only submits and replies the accepted handle.
            memory::MetaIngress::Test(request) => self.submit_test(request).await?,
            // An `Archive` is answered by the deploy-job actor, serialized with
            // pipeline launches: it asks PID 1 about one unit and writes one
            // terminal through the store's own transition; it runs nothing.
            memory::MetaIngress::Archive(request) => {
                match self
                    .deploy_jobs
                    .ask(ArchiveDeployment {
                        request,
                        units: crate::deployment_archive::SystemdUnitLookup,
                    })
                    .await
                {
                    Ok(answer) => answer.0,
                    Err(_) => return Err(Error::UnexpectedFrame),
                }
            }
            other => {
                let output = self
                    .execute_request(ListenerRole::Owner, nexus::SignalInput::MetaInput(other))
                    .await?;
                Self::meta_reply(output)?
            }
        };
        let reply = reply.raise()?;
        let frame = reply.meta_frame()?;
        connection
            .stream_mut()
            .write_frame(&FrameBody::from(frame), self.capacity)
            .await?;
        Ok(())
    }

    /// Submit a `Deploy` to the daemon-owned deploy-job actor and return the
    /// immediate wire reply (up9q surface a). The actor checks the deploy-job
    /// cap, runs the synchronous submit (issue identifier, persist the
    /// `Submitted` job row), spawns the pipeline on the daemon runtime, and
    /// replies the `DeployHandle` handle — all before any pipeline effect
    /// runs. When the cap is full it replies `DeploymentInFlight`. This task's
    /// only remaining work is writing this reply frame; dropping it (a client
    /// disconnect) cannot cancel the spawned pipeline.
    async fn submit_deploy(&self, request: memory::DeploySubmission) -> Result<memory::MetaEgress> {
        match self.deploy_jobs.ask(AdmitDeploy { request }).await {
            Ok(DeployAdmission::Accepted(accepted)) => {
                Ok(memory::MetaEgress::DeployAccepted(accepted))
            }
            Ok(DeployAdmission::Rejected(rejected)) => {
                Ok(memory::MetaEgress::DeployRejected(rejected))
            }
            Ok(DeployAdmission::Refused(refused)) => Ok(memory::MetaEgress::DeployRefused(refused)),
            // The deploy-job actor is daemon-lifetime; a send error means the
            // runtime is tearing down. Reply a typed internal rejection rather
            // than dropping the connection without a frame.
            Err(_) => Err(Error::UnexpectedFrame),
        }
    }

    async fn submit_user_environment_retirement(
        &self,
        request: memory::UserEnvironmentRetirement,
    ) -> Result<memory::MetaEgress> {
        match self
            .deploy_jobs
            .ask(AdmitUserEnvironmentRetirement { request })
            .await
        {
            Ok(DeployAdmission::Accepted(accepted)) => {
                Ok(memory::MetaEgress::DeployAccepted(accepted))
            }
            Ok(DeployAdmission::Rejected(rejected)) => {
                Ok(memory::MetaEgress::DeployRejected(rejected))
            }
            Ok(DeployAdmission::Refused(refused)) => Ok(memory::MetaEgress::DeployRefused(refused)),
            Err(_) => Err(Error::UnexpectedFrame),
        }
    }

    /// Submit a `Test` to the daemon-owned test-job actor and return the
    /// immediate wire reply (Unit 2b, mirroring `submit_deploy`). The actor runs
    /// the synchronous submit (lower + validate + persist the Pending row),
    /// spawns the dispatch pipeline (the real hermetic `nix build`, or the gated
    /// live cycle) on the daemon runtime, and replies the `AcceptedTest` handle
    /// — all before the build runs. Dropping this task (a client disconnect)
    /// cannot cancel the spawned pipeline; the result lands durably and is read
    /// over the ordinary `(ByTestRun …)` query.
    async fn submit_test(&self, request: memory::TestRequest) -> Result<memory::MetaEgress> {
        match self.test_jobs.ask(AdmitTest { request }).await {
            Ok(TestAdmission::Accepted(accepted)) => Ok(memory::MetaEgress::Tested(accepted)),
            Ok(TestAdmission::Rejected(rejected)) => Ok(memory::MetaEgress::TestRejected(rejected)),
            Err(_) => Err(Error::UnexpectedFrame),
        }
    }

    async fn read_body(&self, connection: &mut AcceptedConnection) -> Result<FrameBody> {
        tokio::time::timeout(
            REQUEST_READ_TIMEOUT,
            connection.stream_mut().read_frame(self.capacity),
        )
        .await
        .map_err(|_| Error::RequestReadTimedOut)?
        .map_err(Error::SignalFrame)
    }

    async fn execute_request(
        &self,
        listener: ListenerRole,
        signal_input: nexus::SignalInput,
    ) -> Result<nexus::SignalOutput> {
        Self::execute_with_store(
            self.store.clone(),
            self.configuration.clone(),
            listener,
            signal_input,
        )
        .await
    }

    /// Build a per-request engine over the shared `Store` and drive it. The
    /// runner is async, and child-process effects are awaited through
    /// Tokio process handles rather than hidden behind a blocking-pool bridge.
    /// The engine's in-flight cursor is local to this call, so concurrent
    /// requests never corrupt each other's deploy state (intent 2alg).
    async fn execute_with_store(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        listener: ListenerRole,
        signal_input: nexus::SignalInput,
    ) -> Result<nexus::SignalOutput> {
        let mut engine = SchemaRuntime::with_store_and_configuration(store, configuration);
        let work = nexus::NexusWork::SignalArrived(signal_input)
            .with_origin_route(nexus::OriginRoute::new(0));
        match engine.execute(work).await.into_root() {
            nexus::NexusAction::ReplyToSignal(output) => Ok(output),
            // `execute` always terminates the runner with a reply; any other
            // action escaping is a runtime invariant violation. Reply with a
            // typed rejection on the SAME authority tier the request arrived on
            // (audit R4), so the client decodes a real reply, not an EOF.
            _ => Err(Error::Invariant(format!(
                "Nexus runner terminated without a reply for {listener}"
            ))),
        }
    }

    fn ordinary_reply(output: nexus::SignalOutput) -> Result<memory::OrdinaryEgress> {
        match output {
            nexus::SignalOutput::OrdinaryOutput(output) => Ok(output),
            nexus::SignalOutput::MetaOutput(_) => Err(Error::UnexpectedFrame),
        }
    }

    fn meta_reply(output: nexus::SignalOutput) -> Result<memory::MetaEgress> {
        match output {
            nexus::SignalOutput::MetaOutput(output) => Ok(output),
            nexus::SignalOutput::OrdinaryOutput(_) => Err(Error::UnexpectedFrame),
        }
    }
}

/// The daemon-owned deploy-job executor (up9q surface a). A kameo actor whose
/// `ActorRef` lives on `LojixRuntime` for the daemon's whole lifetime, NOT on
/// any connection task. It owns the deploy-job admission cap and the in-flight
/// count; on each accepted `Deploy` it runs the synchronous submit and then
/// launches the deploy pipeline as an independent runtime task (decoupled from
/// the owner connection), so a dropped client cannot cancel an in-flight
/// deploy. The per-deploy pipeline task is a daemon-owned `tokio::spawn` the
/// actor tracks via its count; a later iteration can promote it to a supervised
/// child actor without changing the decoupling property this actor guarantees.
pub struct DeployJobs {
    store: Arc<Store>,
    configuration: Arc<RuntimeConfiguration>,
    /// Maximum concurrent deploy pipelines. Over it, `AdmitDeploy` replies
    /// `DeploymentInFlight` (a real `DeployRejectionReason`).
    cap: usize,
    /// Pipelines currently running. Incremented on admit, decremented when the
    /// pipeline task reports `DeployCompleted`. Single-writer (the actor), so
    /// the cap check and the increment are atomic with no shared lock.
    active_count: usize,
    /// The deployment identifiers whose pipeline this process launched and
    /// which has not yet reported `DeployCompleted`. Kept beside
    /// `active_count`, by the same single writer, so an `Archive` served by
    /// this actor never ends a pipeline that has persisted Activating but has
    /// not yet registered its unit with PID 1.
    running: BTreeSet<u64>,
}

trait DeployProcessable {
    async fn start(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        cap: usize,
    ) -> ActorRef<DeployJobs>;
    fn at_capacity(&self) -> bool;
    /// A pipeline for this deployment is launched: count it and remember it.
    fn begin_pipeline(&mut self, deployment_identifier: u64);
    /// That pipeline reported completion: stop counting and remembering it.
    fn end_pipeline(&mut self, deployment_identifier: u64);
    fn launch_pipeline(
        &self,
        engine: SchemaRuntime,
        deployment_identifier: u64,
        jobs: ActorRef<DeployJobs>,
    );
    fn launch_user_environment_retirement(
        &self,
        engine: SchemaRuntime,
        deployment_identifier: u64,
        jobs: ActorRef<DeployJobs>,
    );
    async fn reconcile_persisted_jobs(&mut self, actor: ActorRef<DeployJobs>);
    /// Read PID 1's receipt of one retained same-host activation once. An
    /// ended unit has its outcome committed here, with its journal read or
    /// not as `journal` says; a unit still running is handed back with its
    /// prepared observer.
    async fn read_retained_activation(
        &self,
        job: &memory::DeployJob,
        unit: DetachedActivationUnit,
        journal: JournalReading,
    ) -> RetainedActivation;
    /// A request for a node is the moment that node's retained activations
    /// matter: each one whose unit has ended is settled from PID 1's receipt
    /// before the request is decided, so a job whose observer missed its end
    /// neither holds the node nor commits an older Current after a newer one.
    async fn settle_retained_activations(&self, request: &impl AddressedNode);

    /// The jobs in ascending numeric deployment identifier. The store lists
    /// its rows by their decimal keys, which put 10 before 9, and an older
    /// activation is read before a newer one.
    fn in_deployment_order(jobs: Vec<memory::DeployJob>) -> Vec<memory::DeployJob>;
}

/// What PID 1's receipt said of a retained same-host activation.
enum RetainedActivation {
    /// The unit ended, and its terminal is committed: by this read or before.
    Settled,
    /// The unit is registered and running, or not yet registered.
    Running(DetachedActivationObserver),
    /// PID 1 could not be read, or no longer holds the unit, or the commit
    /// failed and the receipt stays.
    Unread,
}

/// The node a request asks to change.
trait AddressedNode {
    fn cluster_name(&self) -> &memory::ClusterName;
    fn node_name(&self) -> &memory::NodeName;
}

impl AddressedNode for memory::DeploySubmission {
    fn cluster_name(&self) -> &memory::ClusterName {
        match self {
            memory::DeploySubmission::Host(host) => &host.cluster_name,
            memory::DeploySubmission::UserEnvironment(user) => &user.cluster_name,
        }
    }

    fn node_name(&self) -> &memory::NodeName {
        match self {
            memory::DeploySubmission::Host(host) => &host.node_name,
            memory::DeploySubmission::UserEnvironment(user) => &user.node_name,
        }
    }
}

impl AddressedNode for memory::UserEnvironmentRetirement {
    fn cluster_name(&self) -> &memory::ClusterName {
        &self.cluster_name
    }

    fn node_name(&self) -> &memory::NodeName {
        &self.node_name
    }
}

impl DeployProcessable for DeployJobs {
    async fn start(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        cap: usize,
    ) -> ActorRef<Self> {
        let actor = Self::spawn(Self {
            store,
            configuration,
            cap,
            active_count: 0,
            running: BTreeSet::new(),
        });
        actor.wait_for_startup().await;
        actor
    }

    fn at_capacity(&self) -> bool {
        self.active_count >= self.cap
    }

    fn begin_pipeline(&mut self, deployment_identifier: u64) {
        self.active_count += 1;
        self.running.insert(deployment_identifier);
    }

    fn end_pipeline(&mut self, deployment_identifier: u64) {
        self.active_count = self.active_count.saturating_sub(1);
        self.running.remove(&deployment_identifier);
    }

    /// Launch one admitted deploy's pipeline as an independent daemon runtime
    /// task and return immediately. The task owns the seeded engine and drives
    /// the full effect chain to completion, then reports `DeployCompleted` so
    /// the actor frees a cap slot. Because the task is spawned on the runtime
    /// (not the owner connection's task), dropping the connection — or the
    /// short submit-reply task — never cancels it. THIS is the decoupling.
    fn launch_pipeline(
        &self,
        mut engine: SchemaRuntime,
        deployment_identifier: u64,
        jobs: ActorRef<DeployJobs>,
    ) {
        tokio::spawn(async move {
            let terminal = engine.drive_submitted_deploy().await;
            match terminal {
                memory::MetaEgress::DeployTerminal(record)
                    if record.optional_terminal_marker.is_some() =>
                {
                    eprintln!(
                        "lojix deploy {} terminal acknowledged: {:?}",
                        record.deployment_identifier.payload(),
                        record.optional_deployment_terminal
                    );
                }
                memory::MetaEgress::DeployTerminal(record) => eprintln!(
                    "lojix deploy {} has an unacknowledged terminal record: {:?}",
                    record.deployment_identifier.payload(),
                    record.optional_deployment_terminal
                ),
                other => eprintln!("lojix deploy pipeline produced no terminal record: {other:?}"),
            }
            // Free the cap slot. `tell` is safe: `DeployCompleted` has an
            // infallible `()` reply, so it cannot crash the actor.
            let _ = jobs
                .tell(DeployCompleted {
                    deployment_identifier,
                })
                .await;
        });
    }

    fn launch_user_environment_retirement(
        &self,
        mut engine: SchemaRuntime,
        deployment_identifier: u64,
        jobs: ActorRef<DeployJobs>,
    ) {
        tokio::spawn(async move {
            let terminal = engine
                .drive_user_environment_retirement(deployment_identifier)
                .await;
            match terminal {
                memory::MetaEgress::DeployTerminal(record)
                    if record.optional_terminal_marker.is_some() =>
                {
                    eprintln!(
                        "lojix user-environment retirement {} terminal acknowledged: {:?}",
                        record.deployment_identifier.payload(),
                        record.optional_deployment_terminal
                    );
                }
                memory::MetaEgress::DeployTerminal(record) => eprintln!(
                    "lojix user-environment retirement {} has an unacknowledged terminal record: {:?}",
                    record.deployment_identifier.payload(),
                    record.optional_deployment_terminal
                ),
                other => eprintln!(
                    "lojix user-environment retirement {} produced no terminal record: {other:?}",
                    deployment_identifier
                ),
            }
            let _ = jobs
                .tell(DeployCompleted {
                    deployment_identifier,
                })
                .await;
        });
    }

    /// Read persisted in-flight deploy-job rows on start and decide each one's
    /// reconcile action (up9q durable resume). A row present means a deploy was
    /// mid-flight at the last shutdown. The typed [`crate::schema_runtime`]
    /// `DeployJobResumption` verdict (poll the activation unit, re-drive the
    /// pipeline, or drop a stale terminal row) is computed per row here; the
    /// LIVE continuation behind each verdict is proven on a real target at S5,
    /// so this start path computes and (for terminal rows) clears, leaving live
    /// resumption to S5. Pre-activation rows are dropped here so they do not
    /// wedge the cap; they are re-submittable by the operator.
    async fn reconcile_persisted_jobs(&mut self, actor: ActorRef<DeployJobs>) {
        let Ok(jobs) = self.store.deploy_jobs() else {
            return;
        };
        let daemon_host = self.configuration.daemon_host().clone();
        for job in Self::in_deployment_order(jobs) {
            let deployment_identifier = *job.deployment_identifier.payload();
            if let Some(unit) = job.detached_activation_unit(&daemon_host) {
                if let RetainedActivation::Running(observer) = self
                    .read_retained_activation(&job, unit, JournalReading::Read)
                    .await
                {
                    observer.observe(
                        self.store.clone(),
                        deployment_identifier,
                        self.configuration.effect_execution().clone(),
                    );
                }
                continue;
            }
            match job.resumption() {
                crate::schema_runtime::DeployJobResumption::PollActivationUnit { .. } => {
                    // S5: poll `journalctl -u <unit>` and adopt the unit's
                    // outcome rather than re-activating. Until then leave the
                    // row so the operator sees the in-flight activation.
                }
                crate::schema_runtime::DeployJobResumption::RestartPipeline => {
                    if self.at_capacity() {
                        continue;
                    }
                    let mut engine = SchemaRuntime::with_store_and_configuration(
                        self.store.clone(),
                        self.configuration.clone(),
                    );
                    match engine.resume_deploy_job(job) {
                        Ok(true) => {
                            self.begin_pipeline(deployment_identifier);
                            self.launch_pipeline(engine, deployment_identifier, actor.clone());
                        }
                        Ok(false) => {
                            let _ = self.store.retract_deploy_job(deployment_identifier);
                        }
                        Err(_) => {
                            // Preserve the original durable cursor for the next
                            // start; a failed reconstruction must not erase an
                            // accepted deployment.
                        }
                    }
                }
                crate::schema_runtime::DeployJobResumption::AlreadyTerminal => {
                    // Terminal correlation is durable; the stale convenience
                    // cursor can be retired without losing the public outcome.
                    let _ = self.store.retract_deploy_job(deployment_identifier);
                }
            }
        }
        // A crash may have interrupted target-side profile removal. Resume is
        // deliberately fail-closed: no target probe or mutation is replayed
        // automatically, Current remains intact, and the durable operation
        // receives an ordinary Failed terminal that invites a fresh checked
        // retry.
        if let Ok(retirements) = self.store.user_environment_retirement_jobs() {
            for job in retirements {
                let deployment_identifier = *job.deployment_identifier.payload();
                let terminal = crate::runtime_model::DeploymentTerminal::Failed(
                    crate::runtime_model::DeploymentFailure::interrupted_after_restart(),
                );
                if let Err(error) = self
                    .store
                    .terminalize_deployment(deployment_identifier, terminal)
                {
                    eprintln!(
                        "lojix could not fail interrupted user-environment retirement {deployment_identifier}: {error}"
                    );
                }
            }
        }
    }

    async fn read_retained_activation(
        &self,
        job: &memory::DeployJob,
        unit: DetachedActivationUnit,
        journal: JournalReading,
    ) -> RetainedActivation {
        let Ok(observer) = unit.prepare_observer().await else {
            return RetainedActivation::Unread;
        };
        match observer.initial_outcome().await {
            Ok(Some(
                outcome @ (crate::schema_runtime::DetachedActivationOutcome::Succeeded
                | crate::schema_runtime::DetachedActivationOutcome::Failed(_)),
            )) => {
                let settlement = unit
                    .finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                        store: self.store.clone(),
                        deployment_identifier: job.deployment_identifier.clone(),
                        outcome,
                        execution: self.configuration.effect_execution().clone(),
                        journal,
                        connection: Some(observer.asking_connection()),
                    })
                    .await;
                match settlement {
                    Settlement::Committed | Settlement::AlreadyTerminal => {
                        // The deployment is settled here, not by its own
                        // observer: that one has nothing left to follow.
                        self.store
                            .detached_observers()
                            .abort(*job.deployment_identifier.payload());
                        RetainedActivation::Settled
                    }
                    Settlement::NotTerminal | Settlement::Retained(_) => RetainedActivation::Unread,
                }
            }
            Ok(Some(crate::schema_runtime::DetachedActivationOutcome::Running)) => {
                // This process read the unit running.
                self.store
                    .detached_observers()
                    .note_running(*job.deployment_identifier.payload());
                RetainedActivation::Running(observer)
            }
            // A unit not yet registered, or one whose read was interrupted,
            // is followed, but not known to be running: nothing is noted.
            Ok(None | Some(crate::schema_runtime::DetachedActivationOutcome::Unreadable)) => {
                RetainedActivation::Running(observer)
            }
            Ok(Some(crate::schema_runtime::DetachedActivationOutcome::Missing)) | Err(_) => {
                RetainedActivation::Unread
            }
        }
    }

    async fn settle_retained_activations(&self, request: &impl AddressedNode) {
        let Ok(jobs) = self.store.deploy_jobs() else {
            return;
        };
        let daemon_host = self.configuration.daemon_host().clone();
        for job in Self::in_deployment_order(jobs) {
            // A pipeline this process still drives has not handed its unit
            // over; its own observer follows it.
            if job.cluster_name != *request.cluster_name()
                || job.node_name != *request.node_name()
                || self.running.contains(job.deployment_identifier.payload())
            {
                continue;
            }
            // A terminal bound and not acknowledged is finished whatever
            // phase its job has reached: binding it moved the job out of
            // Activating, where a unit is looked up. Store work only.
            match self
                .store
                .finish_unacknowledged_terminal(*job.deployment_identifier.payload())
            {
                Ok(true) => {
                    self.store
                        .detached_observers()
                        .abort(*job.deployment_identifier.payload());
                    eprintln!(
                        "lojix finished the pending terminal of deployment={} at admission",
                        job.deployment_identifier.payload()
                    );
                    continue;
                }
                Ok(false) => {}
                Err(error) => {
                    eprintln!(
                        "lojix could not finish the pending terminal of deployment={} at admission: {error}",
                        job.deployment_identifier.payload()
                    );
                    continue;
                }
            }
            if let Some(unit) = job.detached_activation_unit(&daemon_host) {
                // Admission reads PID 1 only: a failure's journal is read over
                // SSH, which has no deadline, and the request waits here.
                match self
                    .read_retained_activation(&job, unit, JournalReading::Unread)
                    .await
                {
                    RetainedActivation::Settled => eprintln!(
                        "lojix read the end of retained activation deployment={} at admission",
                        job.deployment_identifier.payload()
                    ),
                    // A unit still running is followed: the observer that
                    // followed it may have stalled or ended with an
                    // interruption. This read succeeded, so its observer
                    // replaces the one registered.
                    RetainedActivation::Running(observer) => observer.observe(
                        self.store.clone(),
                        *job.deployment_identifier.payload(),
                        self.configuration.effect_execution().clone(),
                    ),
                    RetainedActivation::Unread => {}
                }
            }
        }
    }

    fn in_deployment_order(mut jobs: Vec<memory::DeployJob>) -> Vec<memory::DeployJob> {
        jobs.sort_by_key(|job| *job.deployment_identifier.payload());
        jobs
    }
}

impl Actor for DeployJobs {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        jobs: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> std::result::Result<Self, Self::Error> {
        Ok(jobs)
    }
}

/// Submit a `Deploy` to the executor: check the cap, run the synchronous
/// submit, and on accept launch the pipeline. The reply is the immediate
/// admission verdict.
pub struct AdmitDeploy {
    pub request: memory::DeploySubmission,
}

/// Admit a standalone Home retirement through the same actor and capacity
/// boundary as deployments, then drive its checked target removal independently
/// of the owner connection.
pub struct AdmitUserEnvironmentRetirement {
    pub request: memory::UserEnvironmentRetirement,
}

/// The immediate admission verdict for an `AdmitDeploy` — the wire reply the
/// daemon sends the owner connection before any pipeline effect runs.
#[derive(Debug, Clone, PartialEq, Eq, kameo::Reply)]
pub enum DeployAdmission {
    Accepted(memory::DeployHandle),
    Rejected(memory::RejectedDeploy),
    /// Refused with no deployment to name — see `DeploySubmissionOutcome`.
    Refused(memory::RefusedDeploy),
}

impl From<DeploySubmissionOutcome> for DeployAdmission {
    fn from(outcome: DeploySubmissionOutcome) -> Self {
        match outcome {
            DeploySubmissionOutcome::Accepted(accepted) => Self::Accepted(accepted),
            DeploySubmissionOutcome::Rejected(rejected) => Self::Rejected(rejected),
            DeploySubmissionOutcome::Refused(refused) => Self::Refused(refused),
        }
    }
}

impl Message<AdmitDeploy> for DeployJobs {
    type Reply = DeployAdmission;

    async fn handle(
        &mut self,
        message: AdmitDeploy,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.settle_retained_activations(&message.request).await;
        if self.at_capacity() {
            let engine = SchemaRuntime::with_store_and_configuration(
                self.store.clone(),
                self.configuration.clone(),
            );
            return engine.reject_deployment_in_flight(message.request).into();
        }
        let mut engine = SchemaRuntime::with_store_and_configuration(
            self.store.clone(),
            self.configuration.clone(),
        );
        match engine.submit_deploy(message.request) {
            DeploySubmissionOutcome::Accepted(accepted) => {
                let deployment_identifier = *accepted.deployment_identifier.payload();
                self.begin_pipeline(deployment_identifier);
                self.launch_pipeline(engine, deployment_identifier, context.actor_ref().clone());
                DeployAdmission::Accepted(accepted)
            }
            rejected => rejected.into(),
        }
    }
}

impl Message<AdmitUserEnvironmentRetirement> for DeployJobs {
    type Reply = DeployAdmission;

    async fn handle(
        &mut self,
        message: AdmitUserEnvironmentRetirement,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.settle_retained_activations(&message.request).await;
        if self.at_capacity() {
            let _engine = SchemaRuntime::with_store_and_configuration(
                self.store.clone(),
                self.configuration.clone(),
            );
            let identity =
                crate::runtime_model::DeploymentRequestIdentity::from_user_environment_retirement(
                    &message.request,
                );
            return match self.store.reject_deployment_request(
                identity,
                crate::runtime_model::DeploymentTerminal::Rejected(
                    crate::runtime_model::DeploymentTerminalReason::DeploymentInFlight,
                ),
            ) {
                Ok(record) => {
                    DeployAdmission::Rejected(crate::runtime_model::RejectedDeploy::new(record))
                }
                Err(error) => {
                    eprintln!("lojix could not record retirement capacity refusal: {error}");
                    DeployAdmission::Refused(memory::RefusedDeploy {
                        deploy_refusal_reason: memory::DeployRefusalReason::DurableWriteFailed,
                        state_marker: crate::runtime_model::StateMarker::from(
                            self.store.commit_sequence().unwrap_or(0),
                        ),
                    })
                }
            };
        }
        let mut engine = SchemaRuntime::with_store_and_configuration(
            self.store.clone(),
            self.configuration.clone(),
        );
        match engine.submit_user_environment_retirement(message.request) {
            crate::schema_runtime::DeploySubmissionOutcome::Accepted(accepted) => {
                let deployment_identifier = *accepted.deployment_identifier.payload();
                self.begin_pipeline(deployment_identifier);
                self.launch_user_environment_retirement(
                    engine,
                    deployment_identifier,
                    context.actor_ref().clone(),
                );
                DeployAdmission::Accepted(accepted)
            }
            rejected => rejected.into(),
        }
    }
}

/// One deploy pipeline finished (success or failure). Frees a cap slot and
/// forgets the deployment it was running.
pub struct DeployCompleted {
    pub deployment_identifier: u64,
}

impl Message<DeployCompleted> for DeployJobs {
    type Reply = ();

    async fn handle(
        &mut self,
        message: DeployCompleted,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.end_pipeline(message.deployment_identifier);
    }
}

/// Archive one deployment through the actor that launches pipelines, so the
/// guards and the terminal write run serialized with every launch and every
/// completion. The units are asked of PID 1 in production and fixed in tests.
pub(crate) struct ArchiveDeployment<Units> {
    pub request: memory::ArchiveRequest,
    pub units: Units,
}

/// The answer to an [`ArchiveDeployment`]: the owner reply as the store gave it.
#[derive(kameo::Reply)]
pub(crate) struct ArchiveAnswer(pub memory::MetaEgress);

impl<Units: crate::deployment_archive::ActivationUnitLookup + Send + Sync + 'static>
    Message<ArchiveDeployment<Units>> for DeployJobs
{
    type Reply = ArchiveAnswer;

    async fn handle(
        &mut self,
        message: ArchiveDeployment<Units>,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        ArchiveAnswer(
            self.store
                .archive_deployment(
                    message.request,
                    self.configuration.daemon_host(),
                    &self.running,
                    &message.units,
                )
                .await,
        )
    }
}

/// Read and reconcile persisted in-flight deploy-job rows on daemon start.
pub struct ReconcilePersistedJobs;

impl Message<ReconcilePersistedJobs> for DeployJobs {
    type Reply = ();

    async fn handle(
        &mut self,
        _message: ReconcilePersistedJobs,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.reconcile_persisted_jobs(context.actor_ref().clone())
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_model as ordinary;
    use crate::{EventHistory as _, IdentifierAllocating as _};

    const CLOSURE: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-self-switch";
    const REVISION: &str = "0123456789abcdef0123456789abcdef01234567";

    fn self_switch_submission() -> memory::DeploySubmission {
        memory::DeploySubmission::Host(memory::HostDeployment {
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            host_composition: ordinary::HostComposition::CompleteHost,
            proposal_source: ordinary::ProposalSource::from("/dev/null"),
            secrets_input: memory::SecretsInput::NoSecrets,
            flake_reference: ordinary::FlakeReference::new(format!(
                "github:LiGoldragon/CriomOS?rev={REVISION}"
            )),
            deployment_transport: memory::DeploymentTransport {
                nix_store_uri: memory::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
                ssh_destination: memory::SshDestination::from("root@fixture-daemon.invalid"),
            },
            deployment_input_mode: memory::DeploymentInputMode::Direct,
            horizon_definition_option: None,
            deployment_output_selector: memory::DeploymentOutputSelector::new(
                memory::FlakeAttribute::new(
                    "nixosConfigurations.fixture-daemon.config.system.build.toplevel".to_string(),
                ),
            ),
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            host_deploy_action: ordinary::HostDeployAction::ActivateNow,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            optional_nix_builder_spec: None,
            extra_substituter_vector: Vec::new(),
        })
    }

    fn self_switch_job() -> memory::DeployJob {
        memory::DeployJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(0),
            generation_identifier: ordinary::GenerationIdentifier::new(0),
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            deploy_job_phase: memory::DeployJobPhase::Submitted,
            optional_closure_path: Some(ordinary::ClosurePath::from(CLOSURE)),
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            flake_reference: ordinary::FlakeReference::new(format!(
                "github:LiGoldragon/CriomOS?rev={REVISION}"
            )),
            optional_flake_reference: Some(ordinary::FlakeReference::new(format!(
                "github:LiGoldragon/CriomOS?rev={REVISION}"
            ))),
            resolved_revision: Some(REVISION.to_string()),
            deployment_transport: memory::DeploymentTransport {
                nix_store_uri: memory::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
                ssh_destination: memory::SshDestination::from("root@fixture-daemon.invalid"),
            },
            deployment_input_mode: memory::DeploymentInputMode::Direct,
            deployment_output_selector: memory::DeploymentOutputSelector::new(
                memory::FlakeAttribute::new(
                    "nixosConfigurations.fixture-daemon.config.system.build.toplevel".to_string(),
                ),
            ),
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            optional_nix_builder_spec: None,
            boot_once_unit: None,
            optional_generation_slot: Some(ordinary::GenerationSlot::Current),
            persisted_flake_input_override_vector: Vec::new(),
            deploy_resume_stage: memory::DeployResumeStage::ResolveFlakeAuth,
            optional_phase_receipt: None,
            optional_deploy_submission: Some(self_switch_submission()),
        }
    }

    fn self_switch_identity() -> ordinary::DeploymentRequestIdentity {
        ordinary::DeploymentRequestIdentity {
            deployment_environment: ordinary::DeploymentEnvironment::HostEnvironment,
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            generation_artifact: ordinary::GenerationArtifact::CompleteHost,
            requested_deployment_action: ordinary::RequestedDeploymentAction::Host(
                ordinary::HostDeployAction::ActivateNow,
            ),
            activation_effect: ordinary::ActivationEffect::LiveActivation,
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            optional_immutable_revision: Some(ordinary::ImmutableRevision::from(REVISION)),
        }
    }

    #[tokio::test]
    async fn observed_success_records_generation_before_public_terminal_success() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store =
            Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
        let mut job = self_switch_job();
        let record = store
            .allocate_deployment_record(self_switch_identity(), job.clone())
            .expect("admit interrupted self-switch");
        let deployment_identifier = *record.deployment_identifier.payload();
        job.deployment_identifier = record.deployment_identifier.clone();
        job.generation_identifier = record.generation_identifier.clone();

        let copying_position = store
            .allocate_event_log_position()
            .expect("reserve copying event position");
        job.deploy_job_phase = memory::DeployJobPhase::Copying;
        job.deploy_resume_stage = memory::DeployResumeStage::ActivateGeneration;
        store
            .advance_deployment_phase(
                deployment_identifier,
                ordinary::DeploymentLifecycle::Copying,
                job.clone(),
                ordinary::DeploymentPhaseEvent {
                    deployment_identifier: record.deployment_identifier.clone(),
                    generation_identifier: record.generation_identifier.clone(),
                    cluster_name: ordinary::ClusterName::from("fixture-cluster"),
                    node_name: ordinary::NodeName::from("fixture-daemon"),
                    deployment_phase: ordinary::DeploymentPhase::Copying,
                    event_log_position: ordinary::EventLogPosition::new(copying_position),
                    state_marker: ordinary::StateMarker {
                        commit_sequence: ordinary::CommitSequence::new(0),
                        state_digest: ordinary::StateDigest::new(0),
                    },
                    optional_immutable_revision: Some(ordinary::ImmutableRevision::from(REVISION)),
                    optional_deployment_terminal: None,
                },
            )
            .expect("persist copying boundary");
        job.deploy_job_phase = memory::DeployJobPhase::Activating;
        job.deploy_resume_stage = memory::DeployResumeStage::RecordGenerationActivated;
        store
            .upsert_deploy_job(job.clone())
            .expect("persist activating cursor");

        let unit = crate::schema_runtime::DetachedActivationUnit::for_deployment(
            &job.deployment_identifier,
        );
        for outcome in [
            crate::schema_runtime::DetachedActivationOutcome::Running,
            crate::schema_runtime::DetachedActivationOutcome::Missing,
            crate::schema_runtime::DetachedActivationOutcome::Unreadable,
        ] {
            unit.finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                store: store.clone(),
                deployment_identifier: job.deployment_identifier.clone(),
                outcome,
                execution: RuntimeConfiguration::test_default()
                    .effect_execution()
                    .clone(),
                journal: JournalReading::Read,
                connection: None,
            })
            .await;
            assert!(
                store
                    .records::<crate::runtime_model::LiveGeneration>()
                    .expect("live rows")
                    .is_empty()
            );
            assert!(
                store
                    .records::<crate::runtime_model::DeploymentRecord>()
                    .expect("records")
                    .iter()
                    .all(|record| record.optional_deployment_terminal.is_none())
            );
            assert_eq!(store.deploy_jobs().expect("retained job").len(), 1);
        }
        unit.finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
            store: store.clone(),
            deployment_identifier: job.deployment_identifier.clone(),
            outcome: crate::schema_runtime::DetachedActivationOutcome::Succeeded,
            execution: RuntimeConfiguration::test_default()
                .effect_execution()
                .clone(),
            journal: JournalReading::Read,
            connection: None,
        })
        .await;

        assert!(
            store
                .records::<crate::runtime_model::LiveGeneration>()
                .expect("current live generation")
                .iter()
                .any(|generation| {
                    *generation.deployment_identifier.payload() == deployment_identifier
                        && matches!(
                            generation.generation_slot,
                            ordinary::GenerationSlot::Current
                        )
                })
        );
        let record = store
            .records::<crate::runtime_model::DeploymentRecord>()
            .expect("public deployment record")
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .expect("reconciled deployment record");
        assert!(matches!(
            record.deployment_lifecycle,
            ordinary::DeploymentLifecycle::Completed
        ));
        assert!(matches!(
            record.optional_deployment_terminal,
            Some(ordinary::DeploymentTerminal::Succeeded)
        ));
        assert!(store.event_log_in_range(0, u64::MAX).expect("terminal event").iter().any(
            |entry| matches!(
                &entry.logged_event,
                ordinary::LoggedEvent::Deployment(event)
                    if *event.deployment_identifier.payload() == deployment_identifier
                        && matches!(event.deployment_phase, ordinary::DeploymentPhase::Completed)
                        && matches!(
                            event.optional_deployment_terminal,
                            Some(ordinary::DeploymentTerminal::Succeeded)
                        )
            )
        ));
        assert!(store.deploy_jobs().expect("reconciled cursor").is_empty());
    }

    /// PID 1's answer about one unit, fixed for a focused test.
    struct FixedUnitLookup(std::result::Result<bool, String>);

    impl crate::deployment_archive::ActivationUnitLookup for FixedUnitLookup {
        async fn holds(
            &self,
            _unit: &crate::schema_runtime::DetachedActivationUnit,
        ) -> std::result::Result<bool, String> {
            self.0.clone()
        }
    }

    const UNIT_GONE: FixedUnitLookup = FixedUnitLookup(Ok(false));
    const NO_PIPELINES: BTreeSet<u64> = BTreeSet::new();

    fn daemon_host() -> ordinary::NodeName {
        ordinary::NodeName::from("fixture-daemon")
    }

    fn open_store(directory: &tempfile::TempDir) -> Arc<Store> {
        Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"))
    }

    /// An admitted same-host ActivateNow whose record stopped at Copying and
    /// whose job cursor reached `phase`, built through the store's own API.
    fn interrupted_self_switch(store: &Store, phase: memory::DeployJobPhase) -> memory::DeployJob {
        let mut job = self_switch_job();
        let record = store
            .allocate_deployment_record(self_switch_identity(), job.clone())
            .expect("admit self-switch");
        job.deployment_identifier = record.deployment_identifier.clone();
        job.generation_identifier = record.generation_identifier.clone();
        let copying_position = store
            .allocate_event_log_position()
            .expect("reserve copying event position");
        job.deploy_job_phase = memory::DeployJobPhase::Copying;
        job.deploy_resume_stage = memory::DeployResumeStage::ActivateGeneration;
        store
            .advance_deployment_phase(
                *record.deployment_identifier.payload(),
                ordinary::DeploymentLifecycle::Copying,
                job.clone(),
                ordinary::DeploymentPhaseEvent {
                    deployment_identifier: record.deployment_identifier.clone(),
                    generation_identifier: record.generation_identifier.clone(),
                    cluster_name: ordinary::ClusterName::from("fixture-cluster"),
                    node_name: daemon_host(),
                    deployment_phase: ordinary::DeploymentPhase::Copying,
                    event_log_position: ordinary::EventLogPosition::new(copying_position),
                    state_marker: ordinary::StateMarker {
                        commit_sequence: ordinary::CommitSequence::new(0),
                        state_digest: ordinary::StateDigest::new(0),
                    },
                    optional_immutable_revision: Some(ordinary::ImmutableRevision::from(REVISION)),
                    optional_deployment_terminal: None,
                },
            )
            .expect("persist copying boundary");
        if phase == memory::DeployJobPhase::Activating {
            job.deploy_job_phase = memory::DeployJobPhase::Activating;
            job.deploy_resume_stage = memory::DeployResumeStage::RecordGenerationActivated;
            store
                .upsert_deploy_job(job.clone())
                .expect("persist activating cursor");
        }
        job
    }

    // k5jm: the live observer and an admission can both read the same ended
    // unit, at the same moment. One commits; the other finds the terminal
    // acknowledged and commits nothing more. No connection is given, so no
    // receipt is released and the host's system bus is never touched.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_concurrent_settlements_of_one_ended_activation_commit_once() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let deployment_identifier = *job.deployment_identifier.payload();
        let unit = job
            .detached_activation_unit(&daemon_host())
            .expect("a same-host activation has a unit");
        let settle = || {
            let unit = unit.clone();
            let observation = crate::schema_runtime::DetachedDeploymentObservation {
                store: store.clone(),
                deployment_identifier: job.deployment_identifier.clone(),
                outcome: crate::schema_runtime::DetachedActivationOutcome::Succeeded,
                execution: RuntimeConfiguration::test_default()
                    .effect_execution()
                    .clone(),
                journal: JournalReading::Read,
                connection: None,
            };
            tokio::spawn(async move { unit.finish_deployment(observation).await })
        };
        let (first, second) = (settle(), settle());
        let mut settlements = [
            first.await.expect("first settlement"),
            second.await.expect("second settlement"),
        ];
        settlements.sort_by_key(|settlement| matches!(settlement, Settlement::AlreadyTerminal));
        assert_eq!(
            settlements,
            [Settlement::Committed, Settlement::AlreadyTerminal]
        );
        let current = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows")
            .into_iter()
            .filter(|generation| {
                *generation.deployment_identifier.payload() == deployment_identifier
            })
            .count();
        assert_eq!(current, 1);
        let terminals = store
            .event_log_in_range(0, u64::MAX)
            .expect("event log")
            .into_iter()
            .filter(|entry| {
                matches!(
                    &entry.logged_event,
                    ordinary::LoggedEvent::Deployment(event)
                        if *event.deployment_identifier.payload() == deployment_identifier
                            && event.optional_deployment_terminal.is_some()
                )
            })
            .count();
        assert_eq!(terminals, 1);
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    /// Two same-host activations of one node, both ended successfully. The
    /// newer is settled first; then the older is settled, after this process
    /// saw its unit running when `older_seen_running`. Returns the older's and
    /// the newer's generation slots.
    async fn settle_newer_then_older(
        older_seen_running: bool,
    ) -> (ordinary::GenerationSlot, ordinary::GenerationSlot) {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let older = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let newer = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        if older_seen_running {
            store
                .detached_observers()
                .note_running(*older.deployment_identifier.payload());
        }
        for job in [&newer, &older] {
            let unit = job
                .detached_activation_unit(&daemon_host())
                .expect("a same-host activation has a unit");
            let settlement = unit
                .finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                    store: store.clone(),
                    deployment_identifier: job.deployment_identifier.clone(),
                    outcome: crate::schema_runtime::DetachedActivationOutcome::Succeeded,
                    execution: RuntimeConfiguration::test_default()
                        .effect_execution()
                        .clone(),
                    // An admission reads no journal; the observer does. The
                    // recording is the registry's, whichever path settles.
                    journal: JournalReading::Unread,
                    connection: None,
                })
                .await;
            assert_eq!(settlement, Settlement::Committed);
        }
        let slot_of = |job: &memory::DeployJob| {
            store
                .records::<crate::runtime_model::LiveGeneration>()
                .expect("live rows")
                .into_iter()
                .find(|generation| generation.deployment_identifier == job.deployment_identifier)
                .expect("the settled generation")
                .generation_slot
        };
        (slot_of(&older), slot_of(&newer))
    }

    // k5jm: an activation this process saw running is what runs, even when a
    // newer deployment of the node ended before it, and whichever path settles
    // it: here an admission, not the observer. It is Current and the newer one
    // is demoted.
    #[tokio::test]
    async fn an_older_end_the_registry_saw_running_is_live_when_an_admission_settles_it() {
        let (older, newer) = settle_newer_then_older(true).await;
        assert!(matches!(older, ordinary::GenerationSlot::Current));
        assert!(matches!(newer, ordinary::GenerationSlot::Recent));
    }

    // k5jm: an end of a unit this process never saw running is read late, from
    // PID 1's receipt, and a newer Current outranks it.
    #[tokio::test]
    async fn an_older_end_the_registry_never_saw_running_stays_recent_under_a_newer_one() {
        let (older, newer) = settle_newer_then_older(false).await;
        assert!(matches!(older, ordinary::GenerationSlot::Recent));
        assert!(matches!(newer, ordinary::GenerationSlot::Current));
    }

    // k5jm: binding a terminal writes its marker before dispatch, journal and
    // acknowledgement, moves the job out of Activating, and only the
    // acknowledgement retracts the job. An admission finds such a terminal in
    // the reloaded job, whatever its phase, and finishes it, at whichever
    // boundary the first settlement stopped. A settlement after it only finds
    // the deployment settled.
    #[tokio::test]
    async fn a_terminal_bound_and_not_acknowledged_is_finished_by_an_admission() {
        for crash_after in ["intent", "bind", "dispatch", "journal"] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
            let deployment_identifier = *job.deployment_identifier.payload();
            let ordinal = store
                .begin_terminal_transition(
                    deployment_identifier,
                    ordinary::DeploymentTerminal::Succeeded,
                )
                .expect("persist the terminal and its intent");
            if crash_after != "intent" {
                let intent = store
                    .bind_transition_intent(deployment_identifier, ordinal)
                    .expect("bind the terminal's marker");
                if crash_after != "bind" {
                    let intent = store
                        .dispatch_transition_intent(&intent)
                        .expect("persist the terminal dispatched");
                    if crash_after == "journal" {
                        store
                            .append_transition_intent_journal(&intent)
                            .expect("append the terminal's journal entry");
                    }
                }
            }
            assert_eq!(
                store.deploy_jobs().expect("jobs").len(),
                1,
                "{crash_after}: the job stays until the acknowledgement"
            );
            let reloaded = store.deploy_jobs().expect("jobs").remove(0);
            assert_ne!(
                reloaded.deploy_job_phase,
                memory::DeployJobPhase::Activating,
                "{crash_after}: the stored job is no longer Activating, so no unit is looked up for it"
            );
            let unit = job
                .detached_activation_unit(&daemon_host())
                .expect("a same-host activation has a unit");
            let settle = || {
                unit.finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                    store: store.clone(),
                    deployment_identifier: job.deployment_identifier.clone(),
                    outcome: crate::schema_runtime::DetachedActivationOutcome::Succeeded,
                    execution: RuntimeConfiguration::test_default()
                        .effect_execution()
                        .clone(),
                    journal: JournalReading::Read,
                    connection: None,
                })
            };
            // Admission reads the job from the store and settles the terminal
            // before, and apart from, any lookup of the unit.
            let admission = DeployJobs {
                store: store.clone(),
                configuration: Arc::new(
                    RuntimeConfiguration::test_default().with_daemon_host(daemon_host()),
                ),
                cap: 1,
                active_count: 0,
                running: BTreeSet::new(),
            };
            admission
                .settle_retained_activations(&self_switch_submission())
                .await;
            let intent = store
                .records::<crate::runtime_model::PendingTransitionIntent>()
                .expect("intents")
                .into_iter()
                .find(|intent| {
                    *intent.deployment_identifier.payload() == deployment_identifier
                        && *intent.transition_ordinal.payload() == ordinal
                })
                .expect("the terminal intent");
            assert!(
                matches!(
                    intent.transition_intent_state,
                    ordinary::TransitionIntentState::Acknowledged
                ),
                "{crash_after}: the intent is acknowledged"
            );
            assert!(
                store.deploy_jobs().expect("jobs").is_empty(),
                "{crash_after}: the job is gone"
            );
            // Settled once, it is only found settled.
            assert_eq!(settle().await, Settlement::AlreadyTerminal, "{crash_after}");
            // A job that comes back after the acknowledgement is an invariant
            // the settlement refuses: it is retained, and nothing is cleaned.
            store
                .upsert_deploy_job(job.clone())
                .expect("reinsert the job");
            assert!(
                matches!(settle().await, Settlement::Retained(_)),
                "{crash_after}: an acknowledged terminal with its job remaining is retained"
            );
            assert_eq!(
                store.deploy_jobs().expect("jobs").len(),
                1,
                "{crash_after}: nothing was cleaned"
            );
        }
    }

    // k5jm: admission reads no journal; a failed end settled there says so.
    #[tokio::test]
    async fn a_failure_settled_without_its_journal_says_the_journal_was_not_read() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let unit = job
            .detached_activation_unit(&daemon_host())
            .expect("a same-host activation has a unit");
        let settlement = unit
            .finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                store: store.clone(),
                deployment_identifier: job.deployment_identifier.clone(),
                outcome: crate::schema_runtime::DetachedActivationOutcome::Failed(unit.vanished()),
                execution: RuntimeConfiguration::test_default()
                    .effect_execution()
                    .clone(),
                journal: JournalReading::Unread,
                connection: None,
            })
            .await;
        assert_eq!(settlement, Settlement::Committed);
        let record = store
            .records::<crate::runtime_model::DeploymentRecord>()
            .expect("records")
            .into_iter()
            .find(|record| record.deployment_identifier == job.deployment_identifier)
            .expect("the settled deployment");
        let evidence = format!("{:?}", record.optional_deployment_terminal);
        assert!(
            evidence.contains("was not read at admission"),
            "the failure names the journal it did not read: {evidence}"
        );
    }

    fn archive_request(job: &memory::DeployJob) -> memory::ArchiveRequest {
        memory::ArchiveRequest {
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: daemon_host(),
            deployment_identifier: job.deployment_identifier.clone(),
        }
    }

    fn vanished_terminal(job: &memory::DeployJob) -> memory::DeploymentTerminal {
        let unit = crate::schema_runtime::DetachedActivationUnit::for_deployment(
            &job.deployment_identifier,
        );
        crate::schema_runtime::DetachedActivationUnit::terminal_outcome(Some(
            crate::schema_runtime::DetachedActivationOutcome::Failed(unit.vanished()),
        ))
        .expect("a vanished unit has a terminal")
    }

    fn user_environment_retirement() -> (
        ordinary::DeploymentRequestIdentity,
        memory::UserEnvironmentRetirementJob,
    ) {
        let request = memory::UserEnvironmentRetirement {
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: daemon_host(),
            user_name: ordinary::UserName::from("fixture-user"),
            deployment_transport: memory::DeploymentTransport {
                nix_store_uri: memory::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
                ssh_destination: memory::SshDestination::from("root@fixture-daemon.invalid"),
            },
        };
        let job = memory::UserEnvironmentRetirementJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(0),
            generation_identifier: ordinary::GenerationIdentifier::new(0),
            cluster_name: request.cluster_name.clone(),
            node_name: request.node_name.clone(),
            user_name: request.user_name.clone(),
            deployment_transport: request.deployment_transport.clone(),
        };
        (
            ordinary::DeploymentRequestIdentity::from_user_environment_retirement(&request),
            job,
        )
    }

    /// Everything an archive could change: the commit sequence, every
    /// correlation record, every job cursor, and the event log.
    fn store_state(
        store: &Store,
    ) -> (
        u64,
        Vec<ordinary::DeploymentRecord>,
        Vec<memory::DeployJob>,
        Vec<ordinary::EventLogEntry>,
    ) {
        (
            store.commit_sequence().expect("commit sequence"),
            store
                .records::<ordinary::DeploymentRecord>()
                .expect("records"),
            store.deploy_jobs().expect("jobs"),
            store.event_log_in_range(0, u64::MAX).expect("event log"),
        )
    }

    fn rejection(reply: memory::MetaEgress) -> memory::ArchiveRejectionReason {
        match reply {
            memory::MetaEgress::ArchiveRejected(rejected) => rejected.archive_rejection_reason,
            other => panic!("expected an archive rejection, got {other:?}"),
        }
    }

    // k5jm: archiving a deployment ends the observer that still followed it.
    #[tokio::test]
    async fn archiving_a_deployment_ends_its_observer() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let deployment_identifier = *job.deployment_identifier.payload();
        // The observer holds the sender until it is dropped with its task.
        let (held, ended) = tokio::sync::oneshot::channel::<()>();
        store
            .detached_observers()
            .start(deployment_identifier, async move {
                let _held = held;
                std::future::pending::<()>().await;
            });
        assert_eq!(store.detached_observers().running_count(), 1);
        let reply = store
            .archive_deployment(
                archive_request(&job),
                &daemon_host(),
                &NO_PIPELINES,
                &UNIT_GONE,
            )
            .await;
        assert!(matches!(reply, memory::MetaEgress::Archived(_)));
        assert!(ended.await.is_err(), "the observer task was ended");
        assert_eq!(store.detached_observers().running_count(), 0);
    }

    #[tokio::test]
    async fn archive_ends_a_same_host_activation_whose_unit_is_gone() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let deployment_identifier = *job.deployment_identifier.payload();
        let (identity, retirement) = user_environment_retirement();
        assert!(matches!(
            store.allocate_user_environment_retirement(identity.clone(), retirement.clone()),
            Err(Error::DeploymentInFlight)
        ));

        let reply = store
            .archive_deployment(
                archive_request(&job),
                &daemon_host(),
                &NO_PIPELINES,
                &UNIT_GONE,
            )
            .await;
        let memory::MetaEgress::Archived(applied) = reply.clone() else {
            panic!("expected Archived, got {reply:?}");
        };
        let terminal = vanished_terminal(&job);
        assert!(matches!(
            &terminal,
            ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
                deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                deployment_terminal_reason: ordinary::DeploymentTerminalReason::ActivationFailed,
                optional_failure_evidence: Some(_),
            })
        ));
        assert_eq!(
            applied.deployment_record.optional_deployment_terminal,
            Some(terminal.clone())
        );
        assert!(applied.deployment_record.optional_terminal_marker.is_some());
        let stored = store
            .records::<ordinary::DeploymentRecord>()
            .expect("records")
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .expect("archived record");
        assert_eq!(stored, applied.deployment_record);
        assert!(store.deploy_jobs().expect("jobs").is_empty());
        assert!(
            store
                .event_log_in_range(0, u64::MAX)
                .expect("event log")
                .iter()
                .any(|entry| matches!(
                    &entry.logged_event,
                    ordinary::LoggedEvent::Deployment(event)
                        if *event.deployment_identifier.payload() == deployment_identifier
                            && matches!(event.deployment_phase, ordinary::DeploymentPhase::Failed)
                            && event.optional_deployment_terminal == Some(terminal.clone())
                ))
        );
        match reply.raise().expect("raise archived reply") {
            meta_signal_lojix::Response::Archived(archived) => assert!(matches!(
                archived.deployment_record.deployment_terminal_option,
                Some(signal_lojix::DeploymentTerminal::Failed(
                    signal_lojix::DeploymentFailure {
                        deployment_failure_stage: signal_lojix::DeploymentFailureStage::Activate,
                        deployment_terminal_reason:
                            signal_lojix::DeploymentTerminalReason::ActivationFailed,
                        failure_evidence_option: Some(_),
                    }
                ))
            )),
            other => panic!("expected the owner Archived reply, got {other:?}"),
        }
        assert!(
            store
                .allocate_user_environment_retirement(identity, retirement)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn archiving_an_archived_deployment_is_refused_already_terminal() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        assert!(matches!(
            store
                .archive_deployment(
                    archive_request(&job),
                    &daemon_host(),
                    &NO_PIPELINES,
                    &UNIT_GONE
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
        let before = store_state(&store);
        assert_eq!(
            rejection(
                store
                    .archive_deployment(
                        archive_request(&job),
                        &daemon_host(),
                        &NO_PIPELINES,
                        &UNIT_GONE
                    )
                    .await
            ),
            memory::ArchiveRejectionReason::AlreadyTerminal
        );
        assert_eq!(store_state(&store), before);
    }

    #[tokio::test]
    async fn archive_refusals_are_typed_and_change_nothing() {
        let held = FixedUnitLookup(Ok(true));
        let unreadable = FixedUnitLookup(Err(String::new()));
        for (case, reason) in [
            (0, memory::ArchiveRejectionReason::ActivationUnitHeld),
            (1, memory::ArchiveRejectionReason::ActivationUnitUnreadable),
            (2, memory::ArchiveRejectionReason::DeploymentUnknown),
            (3, memory::ArchiveRejectionReason::NodeMismatch),
            (4, memory::ArchiveRejectionReason::NoDurableJob),
            (5, memory::ArchiveRejectionReason::NotSameHostActivation),
            (6, memory::ArchiveRejectionReason::NotSameHostActivation),
            (7, memory::ArchiveRejectionReason::NodeUnknown),
        ] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            let phase = if case == 5 {
                memory::DeployJobPhase::Copying
            } else {
                memory::DeployJobPhase::Activating
            };
            let job = interrupted_self_switch(&store, phase);
            let mut request = archive_request(&job);
            let mut host = daemon_host();
            let mut lookup = &UNIT_GONE;
            match case {
                0 => lookup = &held,
                1 => lookup = &unreadable,
                2 => request.deployment_identifier = ordinary::DeploymentIdentifier::new(9_999),
                3 => {
                    let mut elsewhere = self_switch_identity();
                    elsewhere.node_name = ordinary::NodeName::from("fixture-elsewhere");
                    store
                        .reject_deployment_request(
                            elsewhere,
                            ordinary::DeploymentTerminal::Rejected(
                                ordinary::DeploymentTerminalReason::NodeUnknown,
                            ),
                        )
                        .expect("record a deployment on another node");
                    request.node_name = ordinary::NodeName::from("fixture-elsewhere");
                }
                4 => store
                    .retract_deploy_job(*job.deployment_identifier.payload())
                    .expect("lose the durable job"),
                6 => host = ordinary::NodeName::from("fixture-other-daemon"),
                7 => request.node_name = ordinary::NodeName::from("fixture-unknown"),
                _ => {}
            }
            let before = store_state(&store);
            let reply = store
                .archive_deployment(request, &host, &NO_PIPELINES, lookup)
                .await;
            assert_eq!(rejection(reply), reason, "case {case}");
            assert_eq!(store_state(&store), before, "case {case}");
        }
    }

    #[tokio::test]
    async fn an_archived_deployment_is_neither_resumed_nor_watched_after_restart() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        assert!(matches!(
            store
                .archive_deployment(
                    archive_request(&job),
                    &daemon_host(),
                    &NO_PIPELINES,
                    &UNIT_GONE
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
        drop(store);

        let store = open_store(&directory);
        let before = store_state(&store);
        assert!(before.2.is_empty());
        let configuration =
            Arc::new(RuntimeConfiguration::test_default().with_daemon_host(daemon_host()));
        let jobs = DeployJobs::start(store.clone(), configuration, 1).await;
        jobs.ask(ReconcilePersistedJobs)
            .await
            .expect("start reconcile");
        assert_eq!(store_state(&store), before);
        assert!(store.deploy_jobs().expect("jobs").is_empty());
        assert!(
            store
                .records::<ordinary::DeploymentRecord>()
                .expect("records")
                .iter()
                .find(|record| record.deployment_identifier == job.deployment_identifier)
                .is_some_and(
                    |record| record.optional_deployment_terminal == Some(vanished_terminal(&job))
                )
        );
    }

    #[tokio::test]
    async fn the_ordinary_by_deployment_query_shows_the_archived_terminal() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        assert!(matches!(
            store
                .archive_deployment(
                    archive_request(&job),
                    &daemon_host(),
                    &NO_PIPELINES,
                    &UNIT_GONE
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
        let configuration =
            Arc::new(RuntimeConfiguration::test_default().with_daemon_host(daemon_host()));
        let wire_identifier =
            i64::try_from(*job.deployment_identifier.payload()).expect("wire identifier");
        let query = signal_lojix::Query::Query(signal_lojix::Selection::ByDeployment(
            signal_lojix::DeploymentLookup {
                deployment_identifier: wire_identifier,
            },
        ));
        let output = RequestWorker::execute_with_store(
            store,
            configuration,
            ListenerRole::Ordinary,
            nexus::SignalInput::OrdinaryInput(query.lower().expect("lower query")),
        )
        .await
        .expect("serve query");
        let reply = RequestWorker::ordinary_reply(output)
            .expect("ordinary reply")
            .raise()
            .expect("raise reply");
        let signal_lojix::Response::Queried(listing) = reply else {
            panic!("expected a listing, got {reply:?}");
        };
        let record = listing
            .deployment_record_vector
            .iter()
            .find(|record| record.deployment_identifier == wire_identifier)
            .expect("the archived deployment's record");
        assert!(matches!(
            record.deployment_terminal_option,
            Some(signal_lojix::DeploymentTerminal::Failed(
                signal_lojix::DeploymentFailure {
                    deployment_failure_stage: signal_lojix::DeploymentFailureStage::Activate,
                    deployment_terminal_reason:
                        signal_lojix::DeploymentTerminalReason::ActivationFailed,
                    failure_evidence_option: Some(_),
                }
            ))
        ));
    }

    #[tokio::test]
    async fn archive_waits_for_a_running_pipeline_then_is_decided_by_the_other_guards() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let deployment_identifier = *job.deployment_identifier.payload();
        let configuration =
            Arc::new(RuntimeConfiguration::test_default().with_daemon_host(daemon_host()));
        // The actor holds a pipeline it launched for this deployment: it has
        // persisted Activating and has not yet registered its unit.
        let jobs = DeployJobs::spawn(DeployJobs {
            store: store.clone(),
            configuration,
            cap: 1,
            active_count: 1,
            running: BTreeSet::from([deployment_identifier]),
        });
        jobs.wait_for_startup().await;

        let before = store_state(&store);
        let refused = jobs
            .ask(ArchiveDeployment {
                request: archive_request(&job),
                units: FixedUnitLookup(Ok(false)),
            })
            .await
            .expect("archive answer")
            .0;
        assert_eq!(
            rejection(refused),
            memory::ArchiveRejectionReason::DeploymentPipelineRunning
        );
        assert_eq!(store_state(&store), before);

        // The pipeline reports completion through the same message that frees
        // its cap slot; the remaining guards then decide the same request.
        jobs.ask(DeployCompleted {
            deployment_identifier,
        })
        .await
        .expect("pipeline completion");
        let archived = jobs
            .ask(ArchiveDeployment {
                request: archive_request(&job),
                units: FixedUnitLookup(Ok(false)),
            })
            .await
            .expect("archive answer")
            .0;
        let memory::MetaEgress::Archived(applied) = archived else {
            panic!("expected Archived once the pipeline completed, got {archived:?}");
        };
        assert_eq!(
            applied.deployment_record.optional_deployment_terminal,
            Some(vanished_terminal(&job))
        );
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }
}

/// The daemon-owned TEST-job executor (Unit 2b, the test analogue of
/// [`DeployJobs`]). A kameo actor whose `ActorRef` lives on `LojixRuntime` for
/// the daemon's whole lifetime, NOT on any connection task. On each accepted
/// `Test` it runs the synchronous submit (lower + validate + persist the
/// Pending row), then launches the dispatch pipeline — the real hermetic
/// `nix build` of `vm-<node>`, or the gated live cycle — as an independent
/// runtime task, so a dropped client cannot cancel an in-flight test. The
/// pipeline rewrites the durable row to a terminal `Passed`/`Failed`, read over
/// the ordinary `(ByTestRun …)` query.
pub struct TestJobs {
    store: Arc<Store>,
    configuration: Arc<RuntimeConfiguration>,
    cap: usize,
    active_count: usize,
}

trait TestProcessable {
    async fn start(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        cap: usize,
    ) -> ActorRef<TestJobs>;
    fn at_capacity(&self) -> bool;
    fn substrate_unavailable_rejection(&self) -> memory::RejectedTest;
    fn launch_pipeline(&self, engine: SchemaRuntime, jobs: ActorRef<TestJobs>);
}

impl TestProcessable for TestJobs {
    async fn start(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        cap: usize,
    ) -> ActorRef<Self> {
        let actor = Self::spawn(Self {
            store,
            configuration,
            cap,
            active_count: 0,
        });
        actor.wait_for_startup().await;
        actor
    }

    fn at_capacity(&self) -> bool {
        self.active_count >= self.cap
    }

    fn substrate_unavailable_rejection(&self) -> memory::RejectedTest {
        let commit_sequence = self
            .store
            .commit_sequence()
            .expect("read durable state marker for test rejection");
        memory::RejectedTest {
            test_rejection_reason: memory::TestRejectionReason::SubstrateUnavailable,
            state_marker: memory::StateMarker {
                commit_sequence: memory::CommitSequence::new(commit_sequence),
                state_digest: memory::StateDigest::new(commit_sequence),
            },
        }
    }

    /// Launch one admitted test's dispatch pipeline as an independent daemon
    /// runtime task and return immediately. The task owns the seeded engine and
    /// drives the real dispatch (`drive_submitted_test`) to its terminal
    /// outcome, then reports `TestCompleted` so the actor frees a cap slot.
    /// Because the task is spawned on the runtime (not the owner connection's
    /// task), dropping the connection never cancels it — the decoupling.
    fn launch_pipeline(&self, mut engine: SchemaRuntime, jobs: ActorRef<TestJobs>) {
        tokio::spawn(async move {
            let terminal = engine.drive_submitted_test().await;
            let _ = terminal;
            eprintln!("lojix test pipeline reached a terminal state");
            let _ = jobs.tell(TestCompleted).await;
        });
    }
}

impl Actor for TestJobs {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        jobs: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> std::result::Result<Self, Self::Error> {
        Ok(jobs)
    }
}

/// Submit a `Test` to the executor: check the cap, run the synchronous submit,
/// and on accept launch the dispatch pipeline. The reply is the immediate
/// admission verdict the daemon sends the owner connection.
pub struct AdmitTest {
    pub request: memory::TestRequest,
}

/// The immediate admission verdict for an `AdmitTest` — the wire reply the
/// daemon sends before any dispatch effect runs.
#[derive(Debug, Clone, PartialEq, Eq, kameo::Reply)]
pub enum TestAdmission {
    Accepted(memory::AcceptedTest),
    Rejected(memory::RejectedTest),
}

impl Message<AdmitTest> for TestJobs {
    type Reply = TestAdmission;

    async fn handle(
        &mut self,
        message: AdmitTest,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        if self.at_capacity() {
            return TestAdmission::Rejected(self.substrate_unavailable_rejection());
        }
        let mut engine = SchemaRuntime::with_store_and_configuration(
            self.store.clone(),
            self.configuration.clone(),
        );
        match engine.submit_test(message.request).await {
            TestSubmissionOutcome::Accepted(accepted) => {
                self.active_count += 1;
                self.launch_pipeline(engine, context.actor_ref().clone());
                TestAdmission::Accepted(accepted)
            }
            TestSubmissionOutcome::Rejected(rejected) => TestAdmission::Rejected(rejected),
        }
    }
}

/// One test dispatch finished (success or failure). Frees a cap slot.
pub struct TestCompleted;

impl Message<TestCompleted> for TestJobs {
    type Reply = ();

    async fn handle(
        &mut self,
        _message: TestCompleted,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.active_count = self.active_count.saturating_sub(1);
    }
}
