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
use crate::runtime_flow::{Routable, Routed};
use crate::schema_runtime::{
    DaemonRuntime as _, DeployDriving as _, DeployJobResuming as _, DetachedActivation as _,
    DetachedDeploymentRecording as _, DetachedObserving as _, RetirementFailure as _,
    RuntimeCore as _, TestDriving as _, UserEnvironmentRetirementIdentity as _,
};
use crate::{DeploymentLedger as _, DurableStore as _, NexusPersistable as _, StateMarking as _};
use std::fmt::{Display, Formatter};
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use kameo::actor::{Actor, ActorRef, Spawn};
use kameo::error::Infallible;
use kameo::message::{Context, Message};
use signal::{ByteViewable, FrameBody, FrameCapacity};
use signal_transport::{AsyncFrameReading, AsyncFrameWriting};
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
    fn meta_request(&self) -> Result<meta_signal_lojix::Input>;
}

impl MetaRequestFraming for [u8] {
    fn meta_request(&self) -> Result<meta_signal_lojix::Input> {
        use signal::{Restorable, Signal};
        Signal::<meta_signal_lojix::Input>::from(self.to_vec())
            .restore()
            .map_err(|fault| Error::Wire(format!("{fault:?}")))
    }
}

/// Writing one meta-socket reply as the frame body that carries it.
trait MetaResponseFraming {
    fn meta_frame(self) -> Result<Vec<u8>>;
}

impl MetaResponseFraming for meta_signal_lojix::Output {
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

impl OrdinaryResponseFraming for signal_lojix::Output {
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
    DeploySubmissionOutcome, RuntimeConfiguration, SchemaRuntime, TestSubmissionOutcome,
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
            self.ordinary_socket_path.0,
            self.owner_socket_path.0
        )?;
        standard_output.flush()?;
        Ok(())
    }
}

/// systemd's readiness protocol, for a Nexus run as a `Type=notify` service:
/// the socket systemd names in `NOTIFY_SOCKET` is told `READY=1` once the
/// Nexus can answer, so a unit ordered after it (the seeder of the target
/// tools) starts only then. A filesystem path names the socket, or an
/// abstract name when it begins with `@`.
pub struct ServiceManagerNotice {
    socket: std::ffi::OsString,
}

pub trait ServiceManagerNotifying {
    /// The notice systemd asked for, when it asked for one.
    fn from_environment() -> Option<Self>
    where
        Self: Sized;

    fn new(socket: std::ffi::OsString) -> Self
    where
        Self: Sized;

    /// Send `READY=1` once.
    fn ready(&self) -> std::io::Result<()>;
}

impl ServiceManagerNotifying for ServiceManagerNotice {
    fn from_environment() -> Option<Self> {
        std::env::var_os("NOTIFY_SOCKET").map(Self::new)
    }

    fn new(socket: std::ffi::OsString) -> Self {
        Self { socket }
    }

    fn ready(&self) -> std::io::Result<()> {
        use std::os::linux::net::SocketAddrExt as _;
        use std::os::unix::ffi::OsStrExt as _;
        use std::os::unix::net::{SocketAddr, UnixDatagram};
        const READY: &[u8] = b"READY=1";
        let socket = UnixDatagram::unbound()?;
        match self.socket.as_bytes().strip_prefix(b"@") {
            Some(name) => socket.send_to_addr(READY, &SocketAddr::from_abstract_name(name)?),
            None => socket.send_to(READY, &self.socket),
        }
        .map(|_| ())
    }
}

async fn run_daemon(daemon_configuration: Daemon) -> Result<()> {
    let configuration = daemon_configuration.configuration;
    configuration.validate()?;
    let ordinary_socket_mode =
        u32::try_from(configuration.ordinary_socket_mode.0).map_err(|_| {
            Error::InvalidNexusConfiguration("ordinary socket mode is outside u32".into())
        })?;
    let owner_socket_mode = u32::try_from(configuration.owner_socket_mode.0)
        .map_err(|_| Error::InvalidNexusConfiguration("meta socket mode is outside u32".into()))?;
    for path in [
        &configuration.ordinary_socket_path.0,
        &configuration.owner_socket_path.0,
    ] {
        if let Some(parent) = std::path::Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::create_dir_all(&configuration.state_directory_path.0)?;
    let sockets = vec![
        AsyncListenerSocket::new(
            ListenerRole::Ordinary,
            configuration.ordinary_socket_path.0.clone(),
        )
        .with_socket_mode(SocketMode::new(ordinary_socket_mode)),
        AsyncListenerSocket::new(
            ListenerRole::Owner,
            configuration.owner_socket_path.0.clone(),
        )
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
    // The persisted jobs were reconciled before the listeners were bound; the
    // owner socket now answers, which is what the seeder waits for. A failed
    // notice is reported and the Nexus serves on.
    if let Some(notice) = ServiceManagerNotice::from_environment()
        && let Err(error) = notice.ready()
    {
        eprintln!("lojix-nexus: ServiceManagerNoticeFailed.{{ «{error}» }}");
    }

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
        let input = Signal::<signal_lojix::Input>::from(body.bytes().to_vec())
            .restore()
            .map_err(|fault| Error::Wire(format!("{fault:?}")))?;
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
        let watch = match &reply {
            memory::OrdinaryEgress::DeploymentsWatched(opened) => self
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
                    let frame = signal_lojix::Output::DeploymentPhaseObserved(event.raise()?)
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
    /// over the ordinary `QueryTestRuns` request.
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
}

trait DeployProcessable {
    async fn start(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        cap: usize,
    ) -> ActorRef<DeployJobs>;
    fn at_capacity(&self) -> bool;
    fn launch_pipeline(&self, engine: SchemaRuntime, jobs: ActorRef<DeployJobs>);
    fn launch_user_environment_retirement(
        &self,
        engine: SchemaRuntime,
        deployment_identifier: u64,
        jobs: ActorRef<DeployJobs>,
    );
    async fn reconcile_persisted_jobs(&mut self, actor: ActorRef<DeployJobs>);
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
        });
        actor.wait_for_startup().await;
        actor
    }

    fn at_capacity(&self) -> bool {
        self.active_count >= self.cap
    }

    /// Launch one admitted deploy's pipeline as an independent daemon runtime
    /// task and return immediately. The task owns the seeded engine and drives
    /// the full effect chain to completion, then reports `DeployCompleted` so
    /// the actor frees a cap slot. Because the task is spawned on the runtime
    /// (not the owner connection's task), dropping the connection — or the
    /// short submit-reply task — never cancels it. THIS is the decoupling.
    fn launch_pipeline(&self, mut engine: SchemaRuntime, jobs: ActorRef<DeployJobs>) {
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
            let _ = jobs.tell(DeployCompleted).await;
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
            let _ = jobs.tell(DeployCompleted).await;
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
        let daemon_host = self.configuration.daemon_host();
        for job in jobs {
            let deployment_identifier = *job.deployment_identifier.payload();
            if let Some(unit) = job.detached_activation_unit(daemon_host) {
                let Ok(observer) = unit.prepare_observer().await else {
                    continue;
                };
                match observer.initial_outcome().await {
                    Ok(Some(
                        outcome @ (crate::schema_runtime::DetachedActivationOutcome::Succeeded
                        | crate::schema_runtime::DetachedActivationOutcome::Failed(_)),
                    )) => {
                        unit.finish_deployment(
                            crate::schema_runtime::DetachedDeploymentObservation {
                                store: self.store.clone(),
                                deployment_identifier: job.deployment_identifier.clone(),
                                outcome,
                                execution: self.configuration.effect_execution().clone(),
                            },
                        )
                        .await;
                    }
                    Ok(None | Some(crate::schema_runtime::DetachedActivationOutcome::Running)) => {
                        observer.observe(
                            self.store.clone(),
                            deployment_identifier,
                            self.configuration.effect_execution().clone(),
                        );
                    }
                    Ok(Some(crate::schema_runtime::DetachedActivationOutcome::Missing))
                    | Err(_) => {}
                }
                continue;
            }
            // A store that cannot be read here has not said the deployment
            // ended, so an Activated job is resumed, never dropped.
            let deployment_terminal_recorded = self
                .store
                .records::<crate::runtime_model::DeploymentRecord>()
                .map(|records| {
                    records.iter().any(|record| {
                        record.deployment_identifier == job.deployment_identifier
                            && record.optional_deployment_terminal.is_some()
                    })
                })
                .unwrap_or(false);
            match job.resumption(deployment_terminal_recorded) {
                crate::schema_runtime::DeployJobResumption::PollActivationUnit { .. } => {
                    // S5: poll `journalctl -u <unit>` and adopt the unit's
                    // outcome rather than re-activating. Until then leave the
                    // row so the operator sees the in-flight activation.
                }
                crate::schema_runtime::DeployJobResumption::RestartPipeline
                | crate::schema_runtime::DeployJobResumption::ResumeLedgerWork => {
                    if self.at_capacity() {
                        continue;
                    }
                    let mut engine = SchemaRuntime::with_store_and_configuration(
                        self.store.clone(),
                        self.configuration.clone(),
                    );
                    match engine.resume_deploy_job(job) {
                        Ok(true) => {
                            self.active_count += 1;
                            self.launch_pipeline(engine, actor.clone());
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
                self.active_count += 1;
                self.launch_pipeline(engine, context.actor_ref().clone());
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
                    DeployAdmission::Refused(
                        self.store
                            .refuse(memory::DeployRefusalReason::DurableWriteFailed),
                    )
                }
            };
        }
        let mut engine = SchemaRuntime::with_store_and_configuration(
            self.store.clone(),
            self.configuration.clone(),
        );
        match engine.submit_user_environment_retirement(message.request) {
            crate::schema_runtime::DeploySubmissionOutcome::Accepted(accepted) => {
                self.active_count += 1;
                self.launch_user_environment_retirement(
                    engine,
                    *accepted.deployment_identifier.payload(),
                    context.actor_ref().clone(),
                );
                DeployAdmission::Accepted(accepted)
            }
            rejected => rejected.into(),
        }
    }
}

/// One deploy pipeline finished (success or failure). Frees a cap slot.
pub struct DeployCompleted;

impl Message<DeployCompleted> for DeployJobs {
    type Reply = ();

    async fn handle(
        &mut self,
        _message: DeployCompleted,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.active_count = self.active_count.saturating_sub(1);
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
    use crate::{
        DeploymentHomesStoring as _, EventHistory as _, GenerationLedger as _,
        IdentifierAllocating as _, TransitionJournal as _,
    };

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
        // The closure was read before the switch and named no Homes.
        store
            .report_deployment_homes(home_roster(&record, Vec::new()))
            .expect("keep the empty read");

        let unit = crate::schema_runtime::DetachedActivationUnit::for_deployment(
            &job.deployment_identifier,
        );
        for outcome in [
            crate::schema_runtime::DetachedActivationOutcome::Running,
            crate::schema_runtime::DetachedActivationOutcome::Missing,
        ] {
            unit.finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                store: store.clone(),
                deployment_identifier: job.deployment_identifier.clone(),
                outcome,
                execution: RuntimeConfiguration::test_default()
                    .effect_execution()
                    .clone(),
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

    const HOME_ADA: &str = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-home-ada";
    const HOME_BOB: &str = "/nix/store/cccccccccccccccccccccccccccccccc-home-bob";

    fn home(user: &str, closure: &str) -> signal_lojix::HomeActivation {
        signal_lojix::HomeActivation {
            user_name: signal_lojix::UserName(user.to_string()),
            systemd_unit_name: signal_lojix::SystemdUnitName(format!(
                "home-manager-{user}.service"
            )),
            closure_path: signal_lojix::ClosurePath(closure.to_string()),
        }
    }

    fn home_roster(
        record: &ordinary::DeploymentRecord,
        home_activations: Vec<signal_lojix::HomeActivation>,
    ) -> ordinary::HomeRoster {
        ordinary::HomeRoster {
            deployment_identifier: record.deployment_identifier.clone(),
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            home_activations: signal_lojix::HomeActivations(home_activations),
        }
    }

    fn stepped(
        home_activation: signal_lojix::HomeActivation,
        home_step: ordinary::HomeStep,
    ) -> ordinary::HomeStepped {
        ordinary::HomeStepped {
            home_activation,
            home_step,
        }
    }

    fn failed_step() -> ordinary::HomeStep {
        ordinary::HomeStep::Failed(ordinary::HomeStageFailure {
            home_activation_stage: signal_lojix::HomeActivationStage::UnitStart,
            failure_evidence: ordinary::FailureEvidence {
                optional_failed_command: None,
                failure_detail: ordinary::FailureDetail::from("the unit did not start"),
                detail_truncated: false,
            },
        })
    }

    /// A remote host ActivateNow whose switch is done: the store holds the
    /// deployment at the Activated phase with the resume cursor, the Homes it
    /// read and the steps it took, and nothing else. This is what the daemon
    /// finds on reopening after a crash right after the Activated write.
    fn activated_deployment(
        store: &Store,
        homes: Vec<signal_lojix::HomeActivation>,
        steps: Vec<ordinary::HomeStepped>,
        resume_stage: memory::DeployResumeStage,
    ) -> (ordinary::DeploymentRecord, memory::DeployJob) {
        activated_deployment_cut(
            store,
            Some(homes),
            steps,
            resume_stage,
            ActivatedCut::Acknowledged,
        )
    }

    /// How far the Activated transition got before the daemon stopped.
    #[derive(Clone, Copy)]
    enum ActivatedCut {
        /// Only the transition-intent commit, the first that makes the job
        /// durable as Activated.
        Intent,
        /// The intent journalled, not yet acknowledged.
        Journalled,
        /// The whole phase, acknowledgement included.
        Acknowledged,
    }

    fn activated_deployment_cut(
        store: &Store,
        homes: Option<Vec<signal_lojix::HomeActivation>>,
        steps: Vec<ordinary::HomeStepped>,
        resume_stage: memory::DeployResumeStage,
        cut: ActivatedCut,
    ) -> (ordinary::DeploymentRecord, memory::DeployJob) {
        let mut job = self_switch_job();
        let record = store
            .allocate_deployment_record(self_switch_identity(), job.clone())
            .expect("admit the deployment");
        job.deployment_identifier = record.deployment_identifier.clone();
        job.generation_identifier = record.generation_identifier.clone();
        if let Some(homes) = homes {
            store
                .report_deployment_homes(home_roster(&record, homes))
                .expect("keep the Homes the closure names");
        }
        let phase_event = |phase, position| ordinary::DeploymentPhaseEvent {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            deployment_phase: phase,
            event_log_position: ordinary::EventLogPosition::new(position),
            state_marker: ordinary::StateMarker {
                commit_sequence: ordinary::CommitSequence::new(0),
                state_digest: ordinary::StateDigest::new(0),
            },
            optional_immutable_revision: Some(ordinary::ImmutableRevision::from(REVISION)),
            optional_deployment_terminal: None,
        };
        let deployment_identifier = *record.deployment_identifier.payload();
        job.deploy_job_phase = memory::DeployJobPhase::Copying;
        job.deploy_resume_stage = memory::DeployResumeStage::ActivateGeneration;
        store
            .advance_deployment_phase(
                deployment_identifier,
                ordinary::DeploymentLifecycle::Copying,
                job.clone(),
                phase_event(
                    ordinary::DeploymentPhase::Copying,
                    store.allocate_event_log_position().expect("position"),
                ),
            )
            .expect("persist the copying boundary");
        job.deploy_job_phase = memory::DeployJobPhase::Activated;
        job.deploy_resume_stage = resume_stage;
        let activated_event = phase_event(
            ordinary::DeploymentPhase::Activated,
            store.allocate_event_log_position().expect("position"),
        );
        match cut {
            ActivatedCut::Acknowledged => {
                store
                    .advance_deployment_phase_with_job_and_home_steps(
                        deployment_identifier,
                        ordinary::DeploymentLifecycle::Activated,
                        job.clone(),
                        activated_event,
                        steps,
                    )
                    .expect("persist the Activated phase with the Home steps");
            }
            ActivatedCut::Intent | ActivatedCut::Journalled => {
                let ordinal = store
                    .begin_deployment_phase_transition_with_home_steps(
                        deployment_identifier,
                        ordinary::DeploymentLifecycle::Activated,
                        job.clone(),
                        activated_event,
                        steps,
                    )
                    .expect("persist the Activated intent commit with the Home steps");
                if matches!(cut, ActivatedCut::Journalled) {
                    let intent = store
                        .bind_transition_intent(deployment_identifier, ordinal)
                        .expect("bind the intent");
                    let intent = store
                        .dispatch_transition_intent(&intent)
                        .expect("dispatch the intent");
                    store
                        .append_transition_intent_journal(&intent)
                        .expect("journal the intent before its acknowledgement");
                }
            }
        }
        let job = store
            .deploy_jobs()
            .expect("read jobs")
            .into_iter()
            .next()
            .expect("the Activated job");
        (record, job)
    }

    /// Start the daemon's job actor on a store and let its real reconciler
    /// run, then wait until the deployment has a terminal or the time is up.
    async fn reconcile(store: &Arc<Store>, deployment_identifier: u64) {
        let actor = DeployJobs::start(
            store.clone(),
            Arc::new(RuntimeConfiguration::test_default()),
            2,
        )
        .await;
        actor
            .ask(ReconcilePersistedJobs)
            .await
            .expect("reconcile the persisted jobs");
        for _ in 0..100 {
            let ended = store
                .records::<crate::runtime_model::DeploymentRecord>()
                .expect("records")
                .iter()
                .any(|record| {
                    *record.deployment_identifier.payload() == deployment_identifier
                        && record.optional_deployment_terminal.is_some()
                });
            if ended && store.deploy_jobs().expect("jobs").is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn terminal_of(
        store: &Store,
        deployment_identifier: u64,
    ) -> Option<ordinary::DeploymentTerminal> {
        store
            .records::<crate::runtime_model::DeploymentRecord>()
            .expect("records")
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .and_then(|record| record.optional_deployment_terminal)
    }

    #[tokio::test]
    async fn a_reopened_store_at_record_generation_activated_is_resumed_to_the_ledger_and_succeeds()
    {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let ada = home("ada", HOME_ADA);
        let bob = home("bob", HOME_BOB);
        let deployment_identifier = {
            let store = Store::open(&path).expect("open store");
            let (record, _) = activated_deployment(
                &store,
                vec![ada.clone(), bob.clone()],
                vec![
                    stepped(ada.clone(), ordinary::HomeStep::Activated),
                    stepped(bob.clone(), ordinary::HomeStep::Activated),
                ],
                memory::DeployResumeStage::RecordGenerationActivated,
            );
            *record.deployment_identifier.payload()
        };
        let store = Arc::new(Store::open(&path).expect("reopen the store"));
        assert!(
            store
                .records::<crate::runtime_model::LiveGeneration>()
                .expect("live rows")
                .is_empty(),
            "nothing of the ledger was written before the crash"
        );

        reconcile(&store, deployment_identifier).await;

        let live = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows");
        assert!(live.iter().any(|row| {
            row.deployment_environment == ordinary::DeploymentEnvironment::HostEnvironment
                && row.generation_slot == ordinary::GenerationSlot::Current
        }));
        for user in ["ada", "bob"] {
            assert!(
                live.iter().any(|row| {
                    row.deployment_environment
                        == ordinary::DeploymentEnvironment::UserEnvironment(
                            ordinary::UserName::from(user),
                        )
                        && row.generation_slot == ordinary::GenerationSlot::Current
                }),
                "{user} has a Current Home generation"
            );
        }
        let homes = store
            .deployment_homes(&ordinary::DeploymentIdentifier::new(deployment_identifier))
            .expect("read report")
            .expect("report kept");
        assert!(homes.home_report_vector.iter().all(|report| matches!(
            report.home_outcome_option,
            Some(signal_lojix::HomeOutcome::Activated(_))
        )));
        assert_eq!(
            terminal_of(&store, deployment_identifier),
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    #[tokio::test]
    async fn a_reopened_store_at_record_generation_activated_with_a_failed_home_ends_home_activation_failed()
     {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let ada = home("ada", HOME_ADA);
        let bob = home("bob", HOME_BOB);
        let deployment_identifier = {
            let store = Store::open(&path).expect("open store");
            let (record, _) = activated_deployment(
                &store,
                vec![ada.clone(), bob.clone()],
                vec![
                    stepped(ada.clone(), ordinary::HomeStep::Activated),
                    stepped(bob.clone(), failed_step()),
                ],
                memory::DeployResumeStage::RecordGenerationActivated,
            );
            *record.deployment_identifier.payload()
        };
        let store = Arc::new(Store::open(&path).expect("reopen the store"));

        reconcile(&store, deployment_identifier).await;

        let live = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows");
        assert!(
            live.iter().any(|row| row.deployment_environment
                == ordinary::DeploymentEnvironment::HostEnvironment),
            "the host is recorded though a Home failed"
        );
        assert!(live.iter().any(|row| row.deployment_environment
            == ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from("ada"))),);
        assert!(
            !live.iter().any(|row| row.deployment_environment
                == ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from(
                    "bob"
                ))),
            "a failed Home records no generation"
        );
        let homes = store
            .deployment_homes(&ordinary::DeploymentIdentifier::new(deployment_identifier))
            .expect("read report")
            .expect("report kept");
        assert!(matches!(
            homes.home_report_vector[1].home_outcome_option,
            Some(signal_lojix::HomeOutcome::Failed(_))
        ));
        assert_eq!(
            terminal_of(&store, deployment_identifier),
            Some(ordinary::DeploymentTerminal::Failed(
                ordinary::DeploymentFailure {
                    deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                    deployment_terminal_reason:
                        ordinary::DeploymentTerminalReason::HomeActivationFailed,
                    optional_failure_evidence: None,
                }
            ))
        );
    }

    /// The Home generation identifiers reserved in the deployment's row, by
    /// user, and the allocation's next generation identifier.
    fn reserved_home_generations(
        store: &Store,
        deployment_identifier: u64,
    ) -> (Vec<(String, i64)>, u64) {
        let homes = store
            .deployment_homes(&ordinary::DeploymentIdentifier::new(deployment_identifier))
            .expect("read report")
            .expect("report kept");
        let reserved = homes
            .home_report_vector
            .iter()
            .filter_map(|report| match &report.home_outcome_option {
                Some(signal_lojix::HomeOutcome::Activated(identifier)) => {
                    Some((report.home_activation.user_name.0.clone(), identifier.0))
                }
                _ => None,
            })
            .collect();
        (
            reserved,
            store
                .identifier_allocation()
                .expect("allocation")
                .next_generation_identifier,
        )
    }

    /// Reopen a store cut at `cut`, with one activated and one failed Home,
    /// and let the real reconciler finish it.
    async fn an_activated_and_a_failed_home_cut_at(cut: ActivatedCut) {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let ada = home("ada", HOME_ADA);
        let bob = home("bob", HOME_BOB);
        let (deployment_identifier, reserved_before, allocation_before) = {
            let store = Store::open(&path).expect("open store");
            let (record, _) = activated_deployment_cut(
                &store,
                Some(vec![ada.clone(), bob.clone()]),
                vec![
                    stepped(ada.clone(), ordinary::HomeStep::Activated),
                    stepped(bob.clone(), failed_step()),
                ],
                memory::DeployResumeStage::RecordGenerationActivated,
                cut,
            );
            let deployment_identifier = *record.deployment_identifier.payload();
            let (reserved, allocation) = reserved_home_generations(&store, deployment_identifier);
            assert_eq!(
                reserved.len(),
                1,
                "the Activated commit reserved the one Home's generation identifier"
            );
            (deployment_identifier, reserved, allocation)
        };
        let store = Arc::new(Store::open(&path).expect("cold open the store"));
        let (reserved_on_open, allocation_on_open) =
            reserved_home_generations(&store, deployment_identifier);
        assert_eq!(
            reserved_on_open, reserved_before,
            "opening the store keeps the reserved identifier"
        );
        assert_eq!(allocation_on_open, allocation_before);

        reconcile(&store, deployment_identifier).await;

        let live = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows");
        let ada_row = live
            .iter()
            .find(|row| {
                row.deployment_environment
                    == ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from(
                        "ada",
                    ))
            })
            .expect("ada's Home is a recorded generation");
        assert_eq!(
            i64::try_from(*ada_row.generation_identifier.payload()).expect("wire range"),
            reserved_before[0].1,
            "the Home's generation is the identifier reserved for it"
        );
        assert!(
            live.iter().any(|row| row.deployment_environment
                == ordinary::DeploymentEnvironment::HostEnvironment),
            "the host is recorded"
        );
        assert!(
            !live.iter().any(|row| row.deployment_environment
                == ordinary::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from(
                    "bob"
                ))),
            "a failed Home records no generation"
        );
        let homes = store
            .deployment_homes(&ordinary::DeploymentIdentifier::new(deployment_identifier))
            .expect("read report")
            .expect("report kept");
        match &homes.home_report_vector[1].home_outcome_option {
            Some(signal_lojix::HomeOutcome::Failed(failure)) => {
                assert_eq!(
                    failure.home_activation_stage,
                    signal_lojix::HomeActivationStage::UnitStart
                );
                assert!(
                    format!("{:?}", failure.failure_evidence).contains("the unit did not start"),
                    "the failed Home's evidence is kept"
                );
            }
            other => panic!("expected the failed Home outcome, got {other:?}"),
        }
        let (reserved_after, allocation_after) =
            reserved_home_generations(&store, deployment_identifier);
        assert_eq!(reserved_after, reserved_before);
        assert!(
            allocation_after >= allocation_before,
            "the allocation never moves back"
        );
        assert_eq!(
            allocation_after, allocation_before,
            "no generation identifier is allocated twice across the resume"
        );
        match terminal_of(&store, deployment_identifier) {
            Some(ordinary::DeploymentTerminal::Failed(failure)) => {
                assert_eq!(
                    failure.deployment_failure_stage,
                    ordinary::DeploymentFailureStage::Activate
                );
                assert_eq!(
                    failure.deployment_terminal_reason,
                    ordinary::DeploymentTerminalReason::HomeActivationFailed
                );
            }
            other => panic!("expected Failed HomeActivationFailed, got {other:?}"),
        }
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    #[tokio::test]
    async fn a_cold_open_after_the_activated_intent_commit_keeps_both_home_outcomes_and_the_reserved_generation()
     {
        an_activated_and_a_failed_home_cut_at(ActivatedCut::Intent).await;
    }

    #[tokio::test]
    async fn a_cold_open_after_the_activated_intent_is_journalled_before_its_acknowledgement_keeps_both_home_outcomes_and_the_reserved_generation()
     {
        an_activated_and_a_failed_home_cut_at(ActivatedCut::Journalled).await;
    }

    #[tokio::test]
    async fn a_cold_open_after_the_activated_acknowledgement_keeps_both_home_outcomes_and_the_reserved_generation()
     {
        an_activated_and_a_failed_home_cut_at(ActivatedCut::Acknowledged).await;
    }

    #[tokio::test]
    async fn a_remote_activated_job_resumed_with_no_homes_row_ends_failed_at_read_homes() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let deployment_identifier = {
            let store = Store::open(&path).expect("open store");
            // The roster row never reached the store, or was quarantined
            // between the switch and the resume.
            let (record, _) = activated_deployment_cut(
                &store,
                None,
                Vec::new(),
                memory::DeployResumeStage::RecordGenerationActivated,
                ActivatedCut::Acknowledged,
            );
            *record.deployment_identifier.payload()
        };
        let store = Arc::new(Store::open(&path).expect("reopen the store"));

        reconcile(&store, deployment_identifier).await;

        match terminal_of(&store, deployment_identifier) {
            Some(ordinary::DeploymentTerminal::Failed(failure)) => {
                assert_eq!(
                    failure.deployment_failure_stage,
                    ordinary::DeploymentFailureStage::ReadHomes
                );
                assert_eq!(
                    failure.deployment_terminal_reason,
                    ordinary::DeploymentTerminalReason::HomeActivationsUnreadable
                );
            }
            other => panic!("expected Failed at ReadHomes, got {other:?}"),
        }
        assert!(
            store
                .records::<crate::runtime_model::LiveGeneration>()
                .expect("live rows")
                .iter()
                .any(|row| row.deployment_environment
                    == ordinary::DeploymentEnvironment::HostEnvironment),
            "the host's known switch is still recorded"
        );
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    #[tokio::test]
    async fn an_activated_job_at_finish_deployment_with_no_terminal_gets_its_terminal_without_new_ledger_work()
     {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let ada = home("ada", HOME_ADA);
        let (deployment_identifier, ledger_before) = {
            let store = Store::open(&path).expect("open store");
            let (record, job) = activated_deployment(
                &store,
                vec![ada.clone()],
                vec![stepped(ada.clone(), ordinary::HomeStep::Activated)],
                memory::DeployResumeStage::RecordGenerationActivated,
            );
            // The host and Homes commit landed; the crash came before the
            // terminal.
            let activation = job.activation_record().expect("the generation record");
            store
                .record_activation(activation.generation, activation.root)
                .expect("record the host and its Homes");
            let mut finishing = job.clone();
            finishing.deploy_resume_stage = memory::DeployResumeStage::FinishDeployment;
            store
                .upsert_deploy_job(finishing)
                .expect("persist the cursor");
            (
                *record.deployment_identifier.payload(),
                store
                    .records::<crate::runtime_model::LiveGeneration>()
                    .expect("live rows"),
            )
        };
        let store = Arc::new(Store::open(&path).expect("reopen the store"));
        assert_eq!(terminal_of(&store, deployment_identifier), None);

        reconcile(&store, deployment_identifier).await;

        assert_eq!(
            terminal_of(&store, deployment_identifier),
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
        assert_eq!(
            store
                .records::<crate::runtime_model::LiveGeneration>()
                .expect("live rows"),
            ledger_before,
            "finishing adds no generation"
        );
    }

    #[tokio::test]
    async fn an_activated_job_whose_deployment_already_has_a_terminal_is_retracted_as_before() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let ada = home("ada", HOME_ADA);
        let store = Arc::new(Store::open(&path).expect("open store"));
        let (record, job) = activated_deployment(
            &store,
            vec![ada.clone()],
            vec![stepped(ada, ordinary::HomeStep::Activated)],
            memory::DeployResumeStage::FinishDeployment,
        );
        let deployment_identifier = *record.deployment_identifier.payload();
        store
            .terminalize_deployment(
                deployment_identifier,
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("end the deployment");
        // A stale job row outlives the terminal.
        store.upsert_deploy_job(job).expect("stale job row");
        let live_before = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows");

        reconcile(&store, deployment_identifier).await;

        assert!(store.deploy_jobs().expect("jobs").is_empty());
        assert_eq!(
            store
                .records::<crate::runtime_model::LiveGeneration>()
                .expect("live rows"),
            live_before,
            "nothing is recorded for an ended deployment"
        );
        assert_eq!(
            terminal_of(&store, deployment_identifier),
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
    }

    /// A self-target switch the retained unit finished, with its job at
    /// Activating, ready for `finish_deployment`.
    fn self_target_awaiting_completion(
        store: &Store,
        homes: Option<Vec<signal_lojix::HomeActivation>>,
    ) -> (ordinary::DeploymentRecord, memory::DeployJob) {
        let mut job = self_switch_job();
        let record = store
            .allocate_deployment_record(self_switch_identity(), job.clone())
            .expect("admit the self switch");
        job.deployment_identifier = record.deployment_identifier.clone();
        job.generation_identifier = record.generation_identifier.clone();
        job.deploy_job_phase = memory::DeployJobPhase::Activating;
        job.deploy_resume_stage = memory::DeployResumeStage::RecordGenerationActivated;
        store.upsert_deploy_job(job.clone()).expect("job");
        if let Some(homes) = homes {
            store
                .report_deployment_homes(home_roster(&record, homes))
                .expect("keep the Homes");
        }
        (record, job)
    }

    async fn finish_self_target(store: &Arc<Store>, job: &memory::DeployJob) {
        let unit = crate::schema_runtime::DetachedActivationUnit::for_deployment(
            &job.deployment_identifier,
        );
        unit.finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
            store: store.clone(),
            deployment_identifier: job.deployment_identifier.clone(),
            outcome: crate::schema_runtime::DetachedActivationOutcome::Succeeded,
            execution: RuntimeConfiguration::test_default()
                .effect_execution()
                .clone(),
        })
        .await;
    }

    #[tokio::test]
    async fn a_self_target_rerun_does_not_start_a_home_that_already_has_an_outcome() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store =
            Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
        let ada = home("ada", HOME_ADA);
        let (record, job) = self_target_awaiting_completion(&store, Some(vec![ada.clone()]));
        // The first run stepped Ada and was interrupted before recording.
        store
            .record_home_steps(
                &record.deployment_identifier,
                vec![stepped(ada, ordinary::HomeStep::Activated)],
            )
            .expect("keep the step");
        let kept = store
            .deployment_homes(&record.deployment_identifier)
            .expect("read report")
            .expect("report");

        // The target tools are unset: a started Home could not even be tried,
        // so a rerun that tried one would leave the deployment unfinished.
        finish_self_target(&store, &job).await;

        assert_eq!(
            store
                .deployment_homes(&record.deployment_identifier)
                .expect("read report"),
            Some(kept),
            "the earlier outcome and its identifier are untouched"
        );
        assert_eq!(
            terminal_of(&store, *record.deployment_identifier.payload()),
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
        let live = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows");
        assert_eq!(live.len(), 2, "the host and Ada's Home, once each");
    }

    /// Programs that stand for the target: `ssh` records the remote command
    /// it is asked to run, `hostname` names the daemon's own node.
    fn recording_programs(directory: &std::path::Path) -> crate::schema_runtime::EffectExecution {
        use crate::schema_runtime::ProgramResolution as _;
        use std::os::unix::fs::PermissionsExt as _;
        let ssh = directory.join("ssh");
        std::fs::write(
            &ssh,
            "#!/bin/sh\nfor last; do :; done\nprintf '%s\\n' \"$last\" >> \"$(dirname \"$0\")/ssh.log\"\nexit 0\n",
        )
        .expect("fake ssh");
        std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o700)).expect("executable");
        let hostname = directory.join("hostname");
        std::fs::write(&hostname, "#!/bin/sh\necho fixture-daemon\n").expect("fake hostname");
        std::fs::set_permissions(&hostname, std::fs::Permissions::from_mode(0o700))
            .expect("executable");
        crate::schema_runtime::EffectExecution::test(directory.to_path_buf())
    }

    #[tokio::test]
    async fn a_self_target_completion_runs_the_daemon_users_own_home_over_root_ssh_through_runuser()
    {
        use crate::TargetToolStoring as _;
        let programs = tempfile::tempdir().expect("program directory");
        let execution = recording_programs(programs.path());
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store =
            Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
        for setting in [
            crate::TargetToolSetting::Bash(meta_signal_lojix::BashPath("/t/bash".to_string())),
            crate::TargetToolSetting::Systemctl(meta_signal_lojix::SystemctlPath(
                "/t/systemctl".to_string(),
            )),
            crate::TargetToolSetting::Runuser(meta_signal_lojix::RunuserPath(
                "/t/runuser".to_string(),
            )),
            crate::TargetToolSetting::NixEnv(meta_signal_lojix::NixEnvPath(
                "/t/nix-env".to_string(),
            )),
        ] {
            store
                .set_target_tool(setting)
                .unwrap_or_else(|_| panic!("set a tool"));
        }
        // The daemon's own account: where the environment names one, the
        // local fast-path would match it, and the fake hostname names the
        // job's node. A sandbox with neither variable gets a fixed name.
        let daemon_user = std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .unwrap_or_else(|_| "lojix-daemon".to_string());
        let own = home(&daemon_user, HOME_ADA);
        let other = home("other", HOME_BOB);
        let (record, job) =
            self_target_awaiting_completion(&store, Some(vec![own.clone(), other.clone()]));
        let unit = crate::schema_runtime::DetachedActivationUnit::for_deployment(
            &job.deployment_identifier,
        );

        unit.finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
            store: store.clone(),
            deployment_identifier: job.deployment_identifier.clone(),
            outcome: crate::schema_runtime::DetachedActivationOutcome::Succeeded,
            execution,
        })
        .await;

        let log: Vec<String> = std::fs::read_to_string(programs.path().join("ssh.log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(log.len(), 4, "{log:#?}");
        for (position, (user, unit_name)) in [
            (
                daemon_user.as_str(),
                format!("home-manager-{daemon_user}.service"),
            ),
            ("other", "home-manager-other.service".to_string()),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(log[position * 2], format!("/t/systemctl start {unit_name}"));
            let profile = &log[position * 2 + 1];
            assert!(
                profile.starts_with("/t/runuser --login --command ")
                    && profile.ends_with(&format!(" {user}"))
                    && profile.contains("/t/nix-env -p"),
                "{profile}"
            );
        }
        let homes = store
            .deployment_homes(&record.deployment_identifier)
            .expect("read report")
            .expect("report");
        assert!(
            homes.home_report_vector.iter().all(|report| matches!(
                report.home_outcome_option,
                Some(signal_lojix::HomeOutcome::Activated(_))
            )),
            "{homes:?}"
        );
        assert_eq!(
            terminal_of(&store, *record.deployment_identifier.payload()),
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
    }

    #[tokio::test]
    async fn a_self_target_completion_with_no_homes_row_records_the_host_and_ends_at_read_homes() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store =
            Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
        let (record, job) = self_target_awaiting_completion(&store, None);

        finish_self_target(&store, &job).await;

        let live = store
            .records::<crate::runtime_model::LiveGeneration>()
            .expect("live rows");
        assert_eq!(
            live.len(),
            1,
            "the switch happened, so the host is recorded"
        );
        match terminal_of(&store, *record.deployment_identifier.payload()) {
            Some(ordinary::DeploymentTerminal::Failed(failure)) => {
                assert_eq!(
                    failure.deployment_failure_stage,
                    ordinary::DeploymentFailureStage::ReadHomes
                );
                assert_eq!(
                    failure.deployment_terminal_reason,
                    ordinary::DeploymentTerminalReason::HomeActivationsUnreadable
                );
            }
            other => panic!("expected Failed at ReadHomes, got {other:?}"),
        }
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
/// the ordinary `QueryTestRuns` request.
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
        self.store
            .refuse(memory::TestRejectionReason::SubstrateUnavailable)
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

#[cfg(test)]
mod service_manager_notice_tests {
    use super::{ServiceManagerNotice, ServiceManagerNotifying as _};
    use std::os::unix::net::UnixDatagram;

    fn received(socket: &UnixDatagram) -> Vec<u8> {
        let mut buffer = [0_u8; 64];
        let length = socket.recv(&mut buffer).expect("receive the notice");
        buffer[..length].to_vec()
    }

    #[test]
    fn readiness_reaches_a_socket_named_by_path() {
        let directory = tempfile::tempdir().expect("notify directory");
        let path = directory.path().join("notify");
        let socket = UnixDatagram::bind(&path).expect("bind notify socket");
        ServiceManagerNotice::new(path.into_os_string())
            .ready()
            .expect("send readiness");
        assert_eq!(received(&socket), b"READY=1");
    }

    #[test]
    fn readiness_reaches_a_socket_named_in_the_abstract_namespace() {
        use std::os::linux::net::SocketAddrExt as _;
        let name = format!("lojix-notify-test-{}", std::process::id());
        let socket = UnixDatagram::bind_addr(
            &std::os::unix::net::SocketAddr::from_abstract_name(name.as_bytes())
                .expect("abstract address"),
        )
        .expect("bind abstract notify socket");
        ServiceManagerNotice::new(format!("@{name}").into())
            .ready()
            .expect("send readiness");
        assert_eq!(received(&socket), b"READY=1");
    }

    #[test]
    fn a_notice_to_no_socket_reports_its_failure() {
        let directory = tempfile::tempdir().expect("notify directory");
        assert!(
            ServiceManagerNotice::new(directory.path().join("absent").into_os_string())
                .ready()
                .is_err()
        );
    }
}

#[cfg(test)]
mod commit_sequence_tests {
    //! fzvh with f1ng: the daemon's own refusals name no state when the store
    //! cannot read its commit sequence, where they used to panic or carry a
    //! marker of 0.

    use super::*;
    use crate::LojixRecord as _;
    use matrix_engine::{KeyedAssertion, RecordKey, TableName, TableReference};

    fn store(directory: &tempfile::TempDir) -> Arc<Store> {
        Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"))
    }

    #[test]
    fn a_substrate_refusal_without_a_readable_commit_sequence_names_no_state() {
        let directory = tempfile::tempdir().expect("temporary store");
        let jobs = TestJobs {
            store: store(&directory),
            configuration: Arc::new(RuntimeConfiguration::test_default()),
            cap: 0,
            active_count: 0,
        };
        assert!(matches!(
            jobs.substrate_unavailable_rejection(),
            memory::RejectedTest::Marked(_)
        ));
        let _unreadable = crate::UnreadableCommitSequence::begin();
        assert_eq!(
            jobs.substrate_unavailable_rejection(),
            memory::RejectedTest::CommitSequenceUnreadable
        );
    }

    /// A Home retirement refused at capacity whose refusal record cannot be
    /// written is refused `DurableWriteFailed`; without a readable commit
    /// sequence that refusal names no state.
    #[tokio::test]
    async fn an_unrecordable_capacity_refusal_without_a_readable_commit_sequence_names_no_state() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = store(&directory);
        // A deployment-record row too short to read, written at rest and not
        // reopened, so recording the refusal fails.
        store
            .database
            .assert_keyed(KeyedAssertion::new(
                TableReference::new(TableName::new(memory::DeploymentRecord::TABLE)),
                RecordKey::new("1"),
                0_u8,
            ))
            .expect("write unreadable row");
        let jobs =
            DeployJobs::start(store, Arc::new(RuntimeConfiguration::test_default()), 0).await;
        let request = memory::UserEnvironmentRetirement {
            cluster_name: memory::ClusterName::from("fixture-cluster"),
            node_name: memory::NodeName::from("fixture-node"),
            user_name: memory::UserName::from("fixture-user"),
            deployment_transport: memory::DeploymentTransport {
                nix_store_uri: memory::NixStoreUri::from(
                    "ssh-ng://fixture-user@fixture-node.invalid",
                ),
                ssh_destination: memory::SshDestination::from("fixture-user@fixture-node.invalid"),
            },
        };
        let admit = |request: memory::UserEnvironmentRetirement| {
            let jobs = jobs.clone();
            async move {
                match jobs.ask(AdmitUserEnvironmentRetirement { request }).await {
                    Ok(admission) => admission,
                    Err(_) => panic!("the deploy jobs actor answers an admission"),
                }
            }
        };
        assert!(matches!(
            admit(request.clone()).await,
            DeployAdmission::Refused(memory::RefusedDeploy::Marked(_))
        ));
        let _unreadable = crate::UnreadableCommitSequence::begin();
        assert_eq!(
            admit(request).await,
            DeployAdmission::Refused(memory::RefusedDeploy::CommitSequenceUnreadable)
        );
    }
}
