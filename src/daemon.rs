//! The lojix daemon loop — two authority-tiered unix sockets driving the
//! handwritten Nexus runner.
//!
//! Resolves the port-plan §4.4 blocker by binding two `AsyncListenerSocket`s on
//! one `AsyncMultiListenerDaemon` (the runtime's two-socket primitive), each
//! tagged by its authority role. The Nexus exchange greets and follows the
//! typed contract for each listener. The arrived query is lowered to `SignalInput`, then
//! `NexusEngine::execute` (which runs the `Runner` continuation loop —
//! the deploy pipeline included), which yields the reply. The runtime engine
//! is the single source of routing truth; there is no inline request `Store`.

use crate::Payload;
use crate::activation_recovery::ActivationMeasure;
use crate::activation_transport::{RouteEvents, WatchingRoutes as _};
use crate::deployment_archive::DeploymentArchiving as _;
use crate::exchange::{FrameProgressDeadline, ServingAnswers as _};
use crate::live_reconciliation::LiveReconciling as _;
use crate::runtime_flow::{Routable, Routed};
use crate::schema_runtime::{
    ActivationCommitting as _, BusConnecting as _, DaemonRuntime as _, DeployDriving as _,
    DeployJobResuming as _, DetachedActivation as _, DetachedDeploymentRecording as _,
    DetachedObserving as _, InterruptedActivation as _, JobPresence as _, JobRetraction as _,
    NodeSettling as _, RecoveringActivation as _, RetirementFailure as _, RuntimeCore as _,
    TestDriving as _, UserEnvironmentRetirementIdentity as _,
};
use crate::{
    ActivationWitness, DeploymentLedger as _, DurableStore as _, NexusPersistable as _,
    StateMarking as _, StoreIntegrity as _, TargetToolStoring as _, TransitionJournal as _,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::{Display, Formatter};
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{Stream, StreamExt, stream};
use kameo::actor::{Actor, ActorRef, Spawn};
use kameo::error::Infallible;
use kameo::message::{Context, Message};
use nexus_serving::AsyncExchangeEnd;
use triad_runtime::{
    AcceptedConnection, AsyncListenerError, AsyncListenerSocket, AsyncMultiConnectionRuntime,
    AsyncMultiListenerDaemon, AsyncMultiListenerDaemonError, ConnectionContext, PeerIdentity,
    RequestConcurrencyLimit, RequestErrorLog, SocketMode, UnixCredentials,
};

use crate::adapters::{Lowerable as _, OwnerDeployment, Raisable as _};
use crate::deployment_watch::{
    DeploymentWatchStream, StreamsDeploymentEvents as _, WatchesDeployments as _,
};
use crate::runtime_flow::{self as nexus, NexusEngine};
use crate::runtime_model as memory;
use crate::schema_runtime::{
    DeploySubmissionOutcome, DetachedActivationObserver, DetachedActivationOutcome,
    DetachedActivationRecord, DetachedActivationUnit, ObservedActivationEffect, RetainedRead,
    RuntimeConfiguration, SchemaRuntime, TestSubmissionOutcome,
};
use crate::{
    Error, LojixNexusConfigurable as _, NexusConfiguration, Result, StartupDirectories, Store,
};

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

/// The startup data carried by the launcher. Isolated launches simply
/// provide no service-manager endpoint.
pub struct DaemonStartup {
    pub directories: StartupDirectories,
    pub frame_progress_deadline: FrameProgressDeadline,
    pub readiness: Option<crate::ingress::ReadinessEndpoint>,
    pub store: Option<crate::ingress::StoreStartup>,
}

/// The daemon carries its opened Memory into the async runtime. It does not
/// discover startup data again after work has begun.
pub struct Daemon {
    configuration: NexusConfiguration,
    store: Arc<Store>,
    frame_progress_deadline: FrameProgressDeadline,
    readiness: Option<crate::ingress::ReadinessEndpoint>,
}

pub trait FromStartup: Sized {
    fn from_startup(startup: DaemonStartup) -> Result<Self>;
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
/// the launcher-supplied endpoint is told `READY=1` once the
/// Nexus can answer. A filesystem path and an abstract name are
/// different endpoint variants in the launch datum.
trait ServiceManagerNotifying {
    /// Send `READY=1` once.
    fn ready(&self) -> std::io::Result<()>;
}

impl ServiceManagerNotifying for crate::ingress::ReadinessEndpoint {
    fn ready(&self) -> std::io::Result<()> {
        use std::os::linux::net::SocketAddrExt as _;
        use std::os::unix::net::{SocketAddr, UnixDatagram};
        const READY: &[u8] = b"READY=1";
        let socket = UnixDatagram::unbound()?;
        match self {
            Self::Abstract(name) => {
                socket.send_to_addr(READY, &SocketAddr::from_abstract_name(name.0.as_bytes())?)
            }
            Self::UnixPath(path) => socket.send_to(READY, &path.0),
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
        daemon_configuration.store,
        daemon_configuration.frame_progress_deadline,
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
    // A supervisor can send TERM as soon as it hears readiness.
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    // Both listeners are bound and started and nothing has been accepted yet:
    // this is the moment a waiter is entitled to know about, so the Nexus says
    // so rather than leaving a supervisor or a test to guess it from a clock.
    configuration.announce_readiness()?;
    // A failed notice is reported and the Nexus serves on.
    if let Some(notice) = daemon_configuration.readiness
        && let Err(error) = notice.ready()
    {
        eprintln!("lojix-nexus: ServiceManagerNoticeFailed.{{ «{error}» }}");
    }

    let _ = daemon
        .runtime()
        .deploy_jobs
        .tell(ActivationRecoveryReady)
        .await;

    let daemon = Arc::new(daemon);
    let mut listeners = tokio::task::JoinSet::<std::result::Result<(), AsyncListenerError>>::new();
    for index in 0..daemon.listener_count() {
        let daemon = daemon.clone();
        listeners.spawn(async move {
            // Accepting a stream and obtaining its admission permit must not
            // be cancelled just because the other socket has accepted one.
            loop {
                daemon.serve_next_connection_at(index).await?;
            }
        });
    }
    let serving = tokio::select! {
        _ = terminate.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        result = listeners.join_next() => match result {
            Some(Ok(result)) => result,
            Some(Err(error)) => Err(AsyncListenerError::ListenerTask {
                detail: error.to_string(),
            }),
            None => Ok(()),
        },
    };
    listeners.shutdown().await;
    let stopping = daemon
        .stop()
        .await
        .map_err(|error| Error::from(AsyncMultiListenerDaemonError::Stop(error)));
    serving
        .map_err(|error| Error::from(AsyncMultiListenerDaemonError::Listener(error)))
        .and(stopping)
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

impl FromStartup for Daemon {
    fn from_startup(startup: DaemonStartup) -> Result<Self> {
        let default_configuration = NexusConfiguration::built_in_for(&startup.directories);
        let state_database_path = default_configuration.discover_store_path()?;
        if let Some(parent) = state_database_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let store = match startup.store {
            Some(inputs) => {
                Store::open_with_startup(&state_database_path, default_configuration, &inputs)
            }
            None => {
                Store::open_with_default_configuration(&state_database_path, default_configuration)
            }
        }?;
        let configuration = store.nexus_configuration_state()?.desired_configuration;
        Ok(Self {
            configuration,
            store: Arc::new(store),
            frame_progress_deadline: startup.frame_progress_deadline,
            readiness: startup.readiness,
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
    frame_progress_deadline: FrameProgressDeadline,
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
        store: Arc<Store>,
        frame_progress_deadline: FrameProgressDeadline,
    ) -> Result<Self>
    where
        Self: Sized;
}

impl RuntimeConstructible for LojixRuntime {
    async fn new(
        configuration: RuntimeConfiguration,
        store: Arc<Store>,
        frame_progress_deadline: FrameProgressDeadline,
    ) -> Result<Self> {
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
            frame_progress_deadline,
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
            frame_progress_deadline: self.frame_progress_deadline,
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
    frame_progress_deadline: FrameProgressDeadline,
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
    async fn ordinary_answers(
        &self,
        input: signal_lojix::Input,
        watch_token: &mut Option<u64>,
    ) -> impl Stream<Item = Result<signal_lojix::Output>>;
    async fn ordinary_reply_to(&self, input: signal_lojix::Input)
    -> Result<memory::OrdinaryEgress>;
    async fn serve_owner(&self, connection: &mut AcceptedConnection) -> Result<()>;
    async fn owner_reply_to(
        &self,
        input: meta_signal_lojix::Input,
    ) -> Result<meta_signal_lojix::Output>;
    async fn submit_deploy(&self, request: OwnerDeployment) -> Result<memory::MetaEgress>;
    async fn submit_user_environment_retirement(
        &self,
        request: memory::UserEnvironmentRetirement,
    ) -> Result<memory::MetaEgress>;
    async fn submit_test(&self, request: memory::TestRequest) -> Result<memory::MetaEgress>;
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
        let mut watch_token = None;
        let end = self
            .frame_progress_deadline
            .serve(connection.stream_mut(), |input| {
                self.ordinary_answers(input, &mut watch_token)
            })
            .await;
        if let Some(token) = watch_token {
            match end.as_ref() {
                Ok(AsyncExchangeEnd::Completed) => {
                    eprintln!("lojix-nexus: DeploymentWatchEnded.{{ {token} Unwatched }}");
                }
                Ok(AsyncExchangeEnd::PeerDeparted) => {
                    eprintln!("lojix-nexus: DeploymentWatchEnded.{{ {token} PeerClosed }}");
                }
                Err(_) => {} // The request task reports the actual error.
            }
        }
        end.map(drop)
    }

    async fn ordinary_answers(
        &self,
        input: signal_lojix::Input,
        watch_token: &mut Option<u64>,
    ) -> impl Stream<Item = Result<signal_lojix::Output>> {
        let reply = self.ordinary_reply_to(input).await;
        // Claim before raising the first reply, so the stream's drop owns
        // cleanup even if conversion, writing, or the peer fails.
        let watch = match reply.as_ref() {
            Ok(memory::OrdinaryEgress::DeploymentsWatched(opened)) => self
                .store
                .deployment_watchers()
                .claim(*opened.subscription_token.payload()),
            _ => None,
        };
        *watch_token = watch
            .as_ref()
            .map(DeploymentWatchStream::subscription_token);
        let subsequent = stream::unfold(watch, |watch| async {
            let mut watch = watch?;
            let event = watch.next_event().await?;
            let reply = event
                .raise()
                .map(signal_lojix::Output::DeploymentPhaseObserved)
                .map_err(Error::from);
            Some((reply, Some(watch)))
        });
        stream::iter([reply.and_then(|reply| reply.raise().map_err(Error::from))]).chain(subsequent)
    }

    async fn ordinary_reply_to(
        &self,
        input: signal_lojix::Input,
    ) -> Result<memory::OrdinaryEgress> {
        let input = input.lower()?;
        if let Some(selection) = RecoverySelection::ordinary(&input) {
            self.refresh_held(selection).await?;
        }
        let output = self
            .execute_request(
                ListenerRole::Ordinary,
                nexus::SignalInput::OrdinaryInput(input),
            )
            .await?;
        Self::ordinary_reply(output)
    }

    async fn serve_owner(&self, connection: &mut AcceptedConnection) -> Result<()> {
        self.owner_authority.authorize(connection.context())?;
        self.frame_progress_deadline
            .serve(connection.stream_mut(), |input| async {
                stream::iter([self.owner_reply_to(input).await])
            })
            .await
            .map(drop)
    }

    async fn owner_reply_to(
        &self,
        input: meta_signal_lojix::Input,
    ) -> Result<meta_signal_lojix::Output> {
        let input = match input {
            meta_signal_lojix::Input::Deploy(deploy) => {
                let deployment: OwnerDeployment = deploy.lower()?;
                if let memory::DeploySubmission::Host(host) = &deployment.request {
                    self.refresh_held(RecoverySelection::Node(
                        host.cluster_name.clone(),
                        host.node_name.clone(),
                    ))
                    .await?;
                }
                return Ok(self.submit_deploy(deployment).await?.raise()?);
            }
            other => other.lower()?,
        };
        if let Some(selection) = RecoverySelection::owner(&input) {
            self.refresh_held(selection).await?;
        }
        // Deploy and standalone Home retirement decouple from this connection
        // task: the deploy-job actor owns their effects, this task only submits
        // and replies the accepted handle. Pin/Unpin/generation Retire remain
        // fast synchronous writes.
        let reply = match input {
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
                        units: crate::deployment_archive::SystemdUnitLookup {
                            execution: self.configuration.effect_execution().clone(),
                        },
                    })
                    .await
                {
                    Ok(answer) => answer.0,
                    Err(_) => return Err(Error::UnexpectedFrame),
                }
            }
            // A `Reconcile` is answered on this connection's own task: its
            // node read waits on the node, and nothing else waits on it. Its
            // one write is made under the store's write gate, which checks
            // again that no deployment of the node moved during the read.
            memory::MetaIngress::Reconcile(request) => {
                self.store
                    .reconcile_live(request, self.configuration.effect_execution())
                    .await
            }
            other => {
                let output = self
                    .execute_request(ListenerRole::Owner, nexus::SignalInput::MetaInput(other))
                    .await?;
                Self::meta_reply(output)?
            }
        };
        Ok(reply.raise()?)
    }

    /// Submit a `Deploy` to the daemon-owned deploy-job actor and return the
    /// immediate wire reply (up9q surface a). The actor checks the deploy-job
    /// cap, runs the synchronous submit (issue identifier, persist the
    /// `Submitted` job row), spawns the pipeline on the daemon runtime, and
    /// replies the `DeployHandle` handle — all before any pipeline effect
    /// runs. When the cap is full it replies `DeploymentInFlight`. This task's
    /// only remaining work is writing this reply frame; dropping it (a client
    /// disconnect) cannot cancel the spawned pipeline.
    async fn submit_deploy(&self, request: OwnerDeployment) -> Result<memory::MetaEgress> {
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
    /// Reconstruction failed before this process could start a pipeline.
    /// Only these additional jobs can be ended by the owner over Archive.
    failed_resumes: BTreeSet<u64>,
    /// The persisted resumable jobs the start could not launch, because
    /// the cap was full or a node read of their node was in flight, in
    /// deployment order. Each holds its node, as admitted work does, and is
    /// launched when a pipeline or a node read ends.
    waiting: VecDeque<memory::DeployJob>,
    /// The node reads in flight, one entry per read, naming the cluster and
    /// node of the job it settles. Only this actor changes it, as the start
    /// begins a read and the read's end message ends it.
    node_reads: Vec<(memory::ClusterName, memory::NodeName)>,
    activation_recoveries: BTreeMap<u64, PendingActivationRecovery>,
    activation_recovery_ready: bool,
    route_events: Option<RouteEvents>,
}

struct PendingActivationRecovery {
    job: memory::DeployJob,
    unit: DetachedActivationUnit,
    retry: Option<tokio::sync::watch::Sender<u64>>,
    observed: Option<tokio::sync::watch::Receiver<u64>>,
    status: tokio::sync::watch::Sender<ActivationReachability>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActivationReachability {
    Unreadable,
    Working,
    Unreachable,
}

struct ActivationRecoveryFailure {
    detail: String,
    unreachable: bool,
}

impl From<String> for ActivationRecoveryFailure {
    fn from(detail: String) -> Self {
        Self {
            detail,
            unreachable: false,
        }
    }
}

struct ActivationRecovery {
    status: tokio::sync::watch::Sender<ActivationReachability>,
    store: Arc<Store>,
    configuration: Arc<RuntimeConfiguration>,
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
    fn reconcile_persisted_jobs(&mut self, actor: ActorRef<DeployJobs>);
    fn settle_retired_deploy(&self, deployment_identifier: u64) -> Result<()>;
    /// Resume one persisted job as the start does: its pipeline
    /// is launched, its row is dropped when there is nothing to resume, and a
    /// reconstruction that fails leaves the durable cursor for the next start.
    fn resume_job(&mut self, job: memory::DeployJob, actor: ActorRef<DeployJobs>);
    /// Launch the waiting jobs, in deployment order: a job is launched when
    /// the cap has room and no node read of its cluster and node is in flight.
    /// A job that cannot launch keeps its place, and a later job may launch
    /// past it.
    fn launch_waiting(&mut self, actor: ActorRef<DeployJobs>);
    /// A node read settling this job is in flight.
    fn begin_node_read(&mut self, job: &memory::DeployJob);
    /// The node read settling a job of this cluster and node ended.
    fn end_node_read(&mut self, cluster_name: &memory::ClusterName, node_name: &memory::NodeName);
    /// A node read of this job's cluster and node is in flight.
    fn reading_node_of(&self, job: &memory::DeployJob) -> bool;
    fn enqueue_activation(
        &mut self,
        job: memory::DeployJob,
        unit: DetachedActivationUnit,
        actor: &ActorRef<DeployJobs>,
    );
    fn retry_activation(&mut self, deployment: u64, actor: &ActorRef<DeployJobs>);
    /// The jobs in ascending numeric deployment identifier. The store lists
    /// its rows by their decimal keys, which put 10 before 9, and an older
    /// activation is read before a newer one.
    fn in_deployment_order(jobs: Vec<memory::DeployJob>) -> Vec<memory::DeployJob>;
}

impl DeployProcessable for DeployJobs {
    async fn start(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
        cap: usize,
    ) -> ActorRef<Self> {
        let route_events = match RouteEvents::start() {
            Ok(events) => Some(events),
            Err(error) => {
                eprintln!("lojix could not listen for local route changes: {error}");
                None
            }
        };
        let actor = Self::spawn(Self {
            store,
            configuration,
            cap,
            active_count: 0,
            running: BTreeSet::new(),
            failed_resumes: BTreeSet::new(),
            waiting: VecDeque::new(),
            node_reads: Vec::new(),
            activation_recoveries: BTreeMap::new(),
            activation_recovery_ready: false,
            route_events,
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

    /// Read persisted in-flight deploy-job rows on start and settle or resume
    /// each one by its typed `DeployJobResumption` verdict, in two passes over
    /// the jobs in deployment order. First read retained same-host units and
    /// start node reads for other Activating jobs. The second pass drives the
    /// saved cursors, including Activated jobs still needing their ends.
    fn reconcile_persisted_jobs(&mut self, actor: ActorRef<DeployJobs>) {
        // Registered before the jobs are read, so that a retraction after
        // their read wakes the journal read of a settlement and the node read
        // of a settlement.
        let retractions = self.store.deploy_job_retractions();
        let Ok(jobs) = self.store.deploy_jobs() else {
            return;
        };
        let daemon_host = self.configuration.daemon_host().clone();
        let mut resumable = Vec::new();
        for job in Self::in_deployment_order(jobs) {
            let deployment_identifier = *job.deployment_identifier.payload();
            if job.activation_backend == memory::ActivationBackend::HistoricalHomeProfile
                || matches!(
                    &job.optional_deploy_submission,
                    Some(memory::DeploySubmission::HistoricalUserEnvironment(_))
                        | Some(memory::DeploySubmission::Host(memory::HostDeployment {
                            activation_backend: memory::ActivationBackend::HistoricalHomeProfile,
                            ..
                        }))
                )
            {
                if let Err(error) = self.settle_retired_deploy(deployment_identifier) {
                    eprintln!(
                        "lojix could not settle retired deployment {deployment_identifier}: {error}"
                    );
                }
                continue;
            }
            if let Some(unit) = job.detached_activation_unit(&daemon_host) {
                self.begin_node_read(&job);
                self.enqueue_activation(job, unit, &actor);
                continue;
            }
            match job.resumption() {
                crate::schema_runtime::DeployJobResumption::PollActivationUnit { .. } => {
                    // An activation with no unit to follow ended while no
                    // daemon watched. The node is read in a task of its own:
                    // the job holds its node until its settlement commits,
                    // and the node's pre-activation jobs wait for the read.
                    self.begin_node_read(&job);
                    crate::schema_runtime::NodeSettlement {
                        local: job.node_name == daemon_host,
                        store: self.store.clone(),
                        execution: self.configuration.effect_execution().clone(),
                        job,
                        retractions: retractions.clone(),
                        jobs: actor.clone(),
                    }
                    .settle();
                }
                crate::schema_runtime::DeployJobResumption::RestartPipeline
                | crate::schema_runtime::DeployJobResumption::AlreadyTerminal => {
                    resumable.push(job);
                }
            }
        }
        for job in resumable {
            let deployment_identifier = *job.deployment_identifier.payload();
            match job.resumption() {
                crate::schema_runtime::DeployJobResumption::RestartPipeline => {
                    // A job the cap has no room for, or whose node is being
                    // read, waits its turn and keeps its node meanwhile.
                    if self.at_capacity() || self.reading_node_of(&job) {
                        self.waiting.push_back(job);
                        continue;
                    }
                    self.resume_job(job, actor.clone());
                }
                crate::schema_runtime::DeployJobResumption::AlreadyTerminal => {
                    // Terminal correlation is durable; the stale convenience
                    // cursor can be retired without losing the public outcome.
                    let _ = self.store.retract_deploy_job(deployment_identifier);
                }
                // Settled by its node read, in the first pass.
                crate::schema_runtime::DeployJobResumption::PollActivationUnit { .. } => {}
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

    fn settle_retired_deploy(&self, deployment_identifier: u64) -> Result<()> {
        let terminal = self
            .store
            .records::<memory::DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == deployment_identifier)
            .and_then(|record| record.optional_deployment_terminal);
        if terminal.is_some() {
            self.store
                .finish_unacknowledged_terminal(deployment_identifier)?;
            return self.store.retract_deploy_job(deployment_identifier);
        }
        // Only the local receipt changes. Do not launch the pipeline, inspect
        // a retained unit, read the target profile or change generation slots.
        self.store.terminalize_deployment(
            deployment_identifier,
            memory::DeploymentTerminal::Failed(memory::DeploymentFailure::interrupted(
                "user-environment deployment is no longer supported",
                None,
            )),
        )?;
        Ok(())
    }

    fn resume_job(&mut self, job: memory::DeployJob, actor: ActorRef<DeployJobs>) {
        let deployment_identifier = *job.deployment_identifier.payload();
        let mut engine = SchemaRuntime::with_store_and_configuration(
            self.store.clone(),
            self.configuration.clone(),
        );
        match engine.resume_deploy_job(job) {
            Ok(true) => {
                self.failed_resumes.remove(&deployment_identifier);
                self.begin_pipeline(deployment_identifier);
                self.launch_pipeline(engine, deployment_identifier, actor);
            }
            Ok(false) => {
                self.failed_resumes.remove(&deployment_identifier);
                let _ = self.store.retract_deploy_job(deployment_identifier);
            }
            Err(error) => {
                self.failed_resumes.insert(deployment_identifier);
                eprintln!(
                    "lojix deployment {deployment_identifier} remains held: could not resume: {error}"
                );
            }
        }
    }

    fn launch_waiting(&mut self, actor: ActorRef<DeployJobs>) {
        let mut kept = VecDeque::new();
        while let Some(job) = self.waiting.pop_front() {
            if self.at_capacity() || self.reading_node_of(&job) {
                kept.push_back(job);
                continue;
            }
            self.resume_job(job, actor.clone());
        }
        self.waiting = kept;
    }

    fn begin_node_read(&mut self, job: &memory::DeployJob) {
        self.node_reads
            .push((job.cluster_name.clone(), job.node_name.clone()));
    }

    fn end_node_read(&mut self, cluster_name: &memory::ClusterName, node_name: &memory::NodeName) {
        if let Some(position) = self
            .node_reads
            .iter()
            .position(|(cluster, node)| cluster == cluster_name && node == node_name)
        {
            self.node_reads.remove(position);
        }
    }

    fn reading_node_of(&self, job: &memory::DeployJob) -> bool {
        self.node_reads
            .iter()
            .any(|(cluster, node)| *cluster == job.cluster_name && *node == job.node_name)
    }

    fn in_deployment_order(mut jobs: Vec<memory::DeployJob>) -> Vec<memory::DeployJob> {
        jobs.sort_by_key(|job| *job.deployment_identifier.payload());
        jobs
    }

    fn enqueue_activation(
        &mut self,
        job: memory::DeployJob,
        unit: DetachedActivationUnit,
        actor: &ActorRef<Self>,
    ) {
        let deployment = *job.deployment_identifier.payload();
        self.activation_recoveries
            .entry(deployment)
            .or_insert_with(|| PendingActivationRecovery {
                job,
                unit,
                retry: None,
                observed: None,
                status: tokio::sync::watch::Sender::new(ActivationReachability::Unreadable),
            });
        if self.activation_recovery_ready {
            self.retry_activation(deployment, actor);
        }
    }

    fn retry_activation(&mut self, deployment: u64, actor: &ActorRef<Self>) {
        if !self.activation_recovery_ready {
            return;
        }
        let Some(pending) = self.activation_recoveries.get_mut(&deployment) else {
            return;
        };
        if let Some(retry) = &pending.retry {
            if *pending.status.borrow() != ActivationReachability::Working {
                retry.send_modify(|revision| *revision += 1);
            }
            return;
        }
        let (request_retry, retry) = tokio::sync::watch::channel(0);
        let (proof, observed) = tokio::sync::watch::channel(0);
        pending.observed = Some(observed);
        pending.retry = Some(request_retry);
        let recovery = ActivationRecovery {
            status: pending.status.clone(),
            store: self.store.clone(),
            configuration: self.configuration.clone(),
        };
        let job = pending.job.clone();
        let unit = pending.unit.clone();
        let wake = ActivationRecoveryWake {
            owner: retry,
            proof,
            network: if unit.is_remote() {
                self.route_events.as_ref().map(RouteEvents::receiver)
            } else {
                None
            },
        };
        let actor = actor.downgrade();
        tokio::spawn(async move {
            recovery.recover(&job, unit, wake).await;
            if let Some(actor) = actor.upgrade() {
                let _ = actor.tell(ActivationRecoveryRead { deployment }).await;
            }
        });
    }
}

/// Select only the retained activations named by this request. No global
/// refresh is sent for an unfiltered listing.
enum RecoverySelection {
    Node(memory::ClusterName, memory::NodeName),
    Deployment(u64),
    Generation(u64),
    Named(Option<memory::ClusterName>, Vec<memory::NodeName>),
}

trait SelectingHeld {
    fn ordinary(input: &memory::OrdinaryIngress) -> Option<Self>
    where
        Self: Sized;
    fn owner(input: &memory::MetaIngress) -> Option<Self>
    where
        Self: Sized;
    fn addresses(&self, job: &memory::DeployJob) -> bool;
}

impl SelectingHeld for RecoverySelection {
    fn ordinary(input: &memory::OrdinaryIngress) -> Option<Self> {
        use memory::{GenerationSelection as G, OrdinaryIngress as I};
        match input {
            I::QueryGenerations(G::ByNode(q)) => {
                Some(Self::Node(q.cluster_name.clone(), q.node_name.clone()))
            }
            I::QueryGenerations(G::ByDeployment(id)) => {
                Some(Self::Deployment(*id.payload().payload()))
            }
            I::QueryGenerations(G::ByGeneration(id)) => {
                Some(Self::Generation(*id.payload().payload()))
            }
            I::QueryTestRuns(q) => Some(Self::Node(q.cluster_name.clone(), q.node_name.clone())),
            I::WatchDeployments(q) => q
                .optional_deployment_identifier
                .as_ref()
                .map(|id| Self::Deployment(*id.payload()))
                .or_else(|| {
                    q.optional_node_name
                        .clone()
                        .map(|node| Self::Named(q.optional_cluster_name.clone(), vec![node]))
                }),
            I::WatchCacheRetention(q) => q
                .optional_node_name
                .clone()
                .map(|node| Self::Named(q.optional_cluster_name.clone(), vec![node])),
            _ => None,
        }
    }
    fn owner(input: &memory::MetaIngress) -> Option<Self> {
        use memory::MetaIngress as I;
        match input {
            I::Pin(q) => Some(Self::Node(q.cluster_name.clone(), q.node_name.clone())),
            I::Unpin(q) => Some(Self::Node(q.cluster_name.clone(), q.node_name.clone())),
            I::Retire(q) => Some(Self::Node(q.cluster_name.clone(), q.node_name.clone())),
            I::RetireUserEnvironment(q) => {
                Some(Self::Node(q.cluster_name.clone(), q.node_name.clone()))
            }
            I::Archive(q) => Some(Self::Node(q.cluster_name.clone(), q.node_name.clone())),
            I::Reconcile(q) => Some(Self::Node(q.cluster_name.clone(), q.node_name.clone())),
            I::Test(memory::TestRequest::Run(q)) => {
                let mut names = match &q.node_selection {
                    memory::NodeSelection::Nodes(nodes) => nodes.clone(),
                    memory::NodeSelection::All => Vec::new(),
                };
                if let memory::HostSelection::OnHost(host) = &q.host_selection {
                    names.push(host.clone());
                }
                (!names.is_empty()).then(|| Self::Named(Some(q.cluster_name.clone()), names))
            }
            I::Test(memory::TestRequest::Check(q)) => Some(Self::Named(None, q.payload().clone())),
            _ => None,
        }
    }
    fn addresses(&self, job: &memory::DeployJob) -> bool {
        match self {
            Self::Node(c, n) => *c == job.cluster_name && *n == job.node_name,
            Self::Deployment(id) => *id == *job.deployment_identifier.payload(),
            Self::Generation(id) => *id == *job.generation_identifier.payload(),
            Self::Named(cluster, nodes) => {
                cluster.as_ref().is_none_or(|c| *c == job.cluster_name)
                    && nodes.contains(&job.node_name)
            }
        }
    }
}

/// A waiter belongs to the connection, not the actor. A settlement or a
/// withdrawn job drops the observer's last sender and releases every reader.
#[derive(kameo::Reply)]
struct HeldReadBarriers(Vec<(tokio::sync::watch::Receiver<u64>, u64)>);

impl Message<RecoverySelection> for DeployJobs {
    type Reply = HeldReadBarriers;
    async fn handle(
        &mut self,
        request: RecoverySelection,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let mut barriers = Vec::new();
        for pending in self.activation_recoveries.values() {
            if request.addresses(&pending.job)
                && let (Some(retry), Some(observed)) = (&pending.retry, &pending.observed)
            {
                retry.send_modify(|generation| *generation += 1);
                barriers.push((observed.clone(), *retry.borrow()));
            }
        }
        HeldReadBarriers(barriers)
    }
}

trait RefreshingHeld {
    async fn refresh_held(&self, request: RecoverySelection) -> Result<()>;
}
impl RefreshingHeld for RequestWorker {
    async fn refresh_held(&self, request: RecoverySelection) -> Result<()> {
        let readings = self
            .deploy_jobs
            .ask(request)
            .await
            .map_err(|_| Error::UnexpectedFrame)?;
        for (mut observed, requested) in readings.0 {
            let _ = observed.wait_for(|completed| *completed >= requested).await;
        }
        Ok(())
    }
}

struct ActivationRecoveryReady;
struct ActivationRecoveryRead {
    deployment: u64,
}

impl Message<ActivationRecoveryReady> for DeployJobs {
    type Reply = ();

    async fn handle(&mut self, _: ActivationRecoveryReady, context: &mut Context<Self, ()>) {
        self.activation_recovery_ready = true;
        for deployment in self
            .activation_recoveries
            .keys()
            .copied()
            .collect::<Vec<_>>()
        {
            self.retry_activation(deployment, context.actor_ref());
        }
    }
}

impl Message<ActivationRecoveryRead> for DeployJobs {
    type Reply = ();

    async fn handle(&mut self, message: ActivationRecoveryRead, context: &mut Context<Self, ()>) {
        if let Some(pending) = self.activation_recoveries.remove(&message.deployment) {
            self.end_node_read(&pending.job.cluster_name, &pending.job.node_name);
        }
        self.launch_waiting(context.actor_ref().clone());
    }
}

struct ActivationRecoveryWake {
    owner: tokio::sync::watch::Receiver<u64>,
    proof: tokio::sync::watch::Sender<u64>,
    network: Option<tokio::sync::watch::Receiver<()>>,
}

trait WaitingForActivationRetry {
    async fn event(&mut self) -> Option<ActivationRecoveryAttempt>;
}

trait AwaitingRouteChange {
    async fn route_changed(&mut self);
}

impl AwaitingRouteChange for Option<tokio::sync::watch::Receiver<()>> {
    async fn route_changed(&mut self) {
        if let Some(receiver) = self.as_mut()
            && receiver.changed().await.is_ok()
        {
            return;
        }
        std::future::pending::<()>().await;
    }
}

impl WaitingForActivationRetry for ActivationRecoveryWake {
    async fn event(&mut self) -> Option<ActivationRecoveryAttempt> {
        tokio::select! {
            update = self.owner.changed() => update.ok().map(|()| ActivationRecoveryAttempt::OwnerRetry),
            () = self.network.route_changed() => Some(ActivationRecoveryAttempt::RouteRetry),
        }
    }
}

enum ActivationRecoveryAttempt {
    Settled,
    OwnerRetry,
    RouteRetry,
}

enum ActivationRecoveryStep {
    Settled,
    Follow,
    Ended(DetachedActivationOutcome),
}

trait RecoveringActivationJob {
    async fn recover(
        &self,
        job: &memory::DeployJob,
        unit: DetachedActivationUnit,
        wake: ActivationRecoveryWake,
    );
    async fn read_retained_activation(
        &self,
        job: &memory::DeployJob,
        unit: &DetachedActivationUnit,
        observer: &mut DetachedActivationObserver,
    ) -> std::result::Result<ActivationRecoveryStep, String>;
    async fn reserve_for_read(
        &self,
        job: &memory::DeployJob,
        unit: &DetachedActivationUnit,
    ) -> std::result::Result<(), String>;
    async fn settle_activation_from_read(
        &self,
        deployment: u64,
        activation: Option<DetachedActivationRecord>,
        terminal: memory::DeploymentTerminal,
    ) -> Result<()>;
}

impl RecoveringActivationJob for ActivationRecovery {
    async fn recover(
        &self,
        job: &memory::DeployJob,
        unit: DetachedActivationUnit,
        mut wake: ActivationRecoveryWake,
    ) {
        let deployment = *job.deployment_identifier.payload();
        let mut retractions = self.store.deploy_job_retractions();
        let pauses: Vec<_> = include_str!("../data/activation-reconnect-seconds")
            .split_ascii_whitespace()
            .map(|text| text.parse().map(Duration::from_secs))
            .collect::<std::result::Result<_, _>>()
            .expect("authored activation reconnect pauses");
        let route_pause = include_str!("../data/activation-route-pause-seconds")
            .trim()
            .parse()
            .map(Duration::from_secs)
            .expect("route quiet interval");
        let mut next = 0;
        loop {
            // Only receipts started after a request answer it. Requests arriving
            // during discovery stay queued; they never cancel the first read.
            let requested = *wake.owner.borrow_and_update();
            let execution = self.configuration.effect_execution();
            let mut observing = retractions.clone();
            let recovery = async {
                let route = unit.route(execution)?;
                let deadline = match &route {
                    crate::schema_runtime::BusRoute::Remote { deadline, .. } => Some(*deadline),
                    _ => None,
                };
                let setup = async {
                    let (asking, listening) = tokio::try_join!(route.connect(), route.connect())
                        .map_err(|detail| ActivationRecoveryFailure {
                            detail,
                            unreachable: unit.is_remote(),
                        })?;
                    unit.prepare_observer_on_connections(route, asking, listening)
                        .await
                        .map_err(ActivationRecoveryFailure::from)
                };
                let mut observer = if let Some(deadline) = deadline {
                    tokio::time::timeout(deadline, setup).await.map_err(|_| {
                        ActivationRecoveryFailure {
                            detail:
                                "setup of the target activation receipt exceeded its SSH deadline"
                                    .to_string(),
                            unreachable: true,
                        }
                    })??
                } else {
                    setup.await?
                };
                let (outcome, witness) = match self
                    .read_retained_activation(job, &unit, &mut observer)
                    .await
                {
                    Ok(ActivationRecoveryStep::Settled) => {
                        return Ok(ActivationRecoveryAttempt::Settled);
                    }
                    Ok(ActivationRecoveryStep::Ended(outcome)) => {
                        (outcome, ActivationWitness::Found)
                    }
                    Err(detail) => return Err(detail.into()),
                    Ok(ActivationRecoveryStep::Follow) => {
                        wake.proof.send_replace(requested);
                        eprintln!(
                            "lojix detached activation observer attached deployment={deployment} unit={}",
                            unit.name()
                        );
                        // Owner messages do not cancel a handoff/read in
                        // progress. They coalesce and wake this wait instead.
                        let outcome = tokio::select! {
                            outcome = observer.await_completion(&self.store, deployment, &mut observing) => outcome.map_err(|detail| ActivationRecoveryFailure {
                                detail, unreachable: unit.is_remote(),
                            })?,
                            // A new route can displace a stale stream, never
                            // cancel the setup and read that establish it.
                            () = wake.network.route_changed() => {
                                self.status.send_replace(ActivationReachability::Unreadable);
                                return Ok(ActivationRecoveryAttempt::RouteRetry);
                            }
                            update = wake.owner.changed() => return Ok(if update.is_ok() {
                                ActivationRecoveryAttempt::OwnerRetry
                            } else {
                                ActivationRecoveryAttempt::Settled
                            }),
                        };
                        let Some(outcome) = outcome else {
                            return Ok(ActivationRecoveryAttempt::Settled);
                        };
                        eprintln!(
                            "lojix detached activation observer completion deployment={deployment} unit={} outcome={outcome:?}",
                            unit.name()
                        );
                        (outcome, ActivationWitness::Seen)
                    }
                };
                use crate::schema_runtime::Settlement;
                match unit
                    .finish_deployment(crate::schema_runtime::DetachedDeploymentObservation {
                        store: self.store.clone(),
                        deployment_identifier: job.deployment_identifier.clone(),
                        outcome,
                        execution: execution.clone(),
                        witness,
                        retractions: observing,
                        connection: observer.asking_connection(),
                    })
                    .await
                {
                    Settlement::Committed
                    | Settlement::AlreadyTerminal
                    | Settlement::JobRetracted => Ok(ActivationRecoveryAttempt::Settled),
                    Settlement::Retained(detail) => Err(detail.into()),
                    Settlement::NotTerminal => {
                        Err("the retained unit did not give an end".to_string().into())
                    }
                }
            };
            if self.store.lacks_job(deployment) {
                return;
            }
            let result: std::result::Result<ActivationRecoveryAttempt, ActivationRecoveryFailure> = tokio::select! {
                done = recovery => done,
                () = retractions.job_gone(&self.store, deployment) => return,
            };
            match result {
                Ok(ActivationRecoveryAttempt::Settled) => return,
                Ok(ActivationRecoveryAttempt::OwnerRetry) => {
                    continue;
                }
                // Routes that change without end bring one new connection a
                // second, not one a change.
                Ok(ActivationRecoveryAttempt::RouteRetry) => {
                    tokio::select! {
                        () = retractions.job_gone(&self.store, deployment) => return,
                        () = tokio::time::sleep(route_pause) => {
                            if let Some(routes) = wake.network.as_mut() {
                                routes.borrow_and_update();
                            }
                            continue;
                        },
                    }
                }
                Err(fault) => {
                    self.status.send_replace(if fault.unreachable {
                        ActivationReachability::Unreachable
                    } else {
                        ActivationReachability::Unreadable
                    });
                    eprintln!(
                        "lojix activation deployment={deployment} remains held: {}",
                        fault.detail
                    );
                }
            }
            wake.proof.send_replace(requested);
            // Only the initial sequence has a clock. A silent target with no
            // new local route and no interested reader remains held.
            let pause = pauses.get(next).copied();
            tokio::select! {
                again = wake.event() => {
                    let Some(again) = again else { return; };
                    if matches!(again, ActivationRecoveryAttempt::RouteRetry) && let Some(routes) = wake.network.as_mut() {
                        tokio::select! {
                            () = retractions.job_gone(&self.store, deployment) => return,
                            () = tokio::time::sleep(route_pause) => { routes.borrow_and_update(); }
                        }
                    }
                }
                () = retractions.job_gone(&self.store, deployment) => return,
                () = async {
                    match pause {
                        Some(delay) => tokio::time::sleep(delay).await,
                        None => std::future::pending::<()>().await,
                    }
                } => next = (next + 1).min(pauses.len()),
            }
        }
    }

    async fn read_retained_activation(
        &self,
        job: &memory::DeployJob,
        unit: &DetachedActivationUnit,
        observer: &mut DetachedActivationObserver,
    ) -> std::result::Result<ActivationRecoveryStep, String> {
        let deployment = *job.deployment_identifier.payload();
        let execution = self.configuration.effect_execution();
        let mut attempted_reservation = None;
        loop {
            match observer.read_retained().await {
                RetainedRead::Ended(outcome) => return Ok(ActivationRecoveryStep::Ended(outcome)),
                RetainedRead::Follow => {
                    self.status.send_replace(ActivationReachability::Working);
                    return Ok(ActivationRecoveryStep::Follow);
                }
                RetainedRead::Unavailable(detail) => {
                    self.status.send_replace(ActivationReachability::Unreadable);
                    return Err(detail);
                }
                RetainedRead::Absent if attempted_reservation.is_some() => {
                    return Err(format!(
                        "no reservation or activation unit could be confirmed: {attempted_reservation:?}"
                    ));
                }
                RetainedRead::Absent if job.node_read() == Some(ActivationMeasure::BootOnce) => {
                    // Read PID 1 again after binding the name, then take
                    // the profile and selector readings behind that fence.
                    attempted_reservation = Some(self.reserve_for_read(job, unit).await);
                    continue;
                }
                read @ (RetainedRead::Absent | RetainedRead::Reserved) => {
                    self.status.send_replace(ActivationReachability::Unreadable);
                    let (activation, terminal) = match job
                        .read_activation(
                            !unit.is_remote(),
                            read == RetainedRead::Reserved,
                            &self
                                .store
                                .target_tools()
                                .map_err(|error| error.to_string())?,
                            execution,
                        )
                        .await?
                    {
                        ObservedActivationEffect::Working => {
                            self.status.send_replace(ActivationReachability::Working);
                            return Ok(ActivationRecoveryStep::Follow);
                        }
                        ObservedActivationEffect::Matches(activation) => {
                            (activation, memory::DeploymentTerminal::Succeeded)
                        }
                        ObservedActivationEffect::Differs(detail)
                            if read == RetainedRead::Reserved =>
                        {
                            // Read after confirming the fence. If a late real
                            // unit won the name it is followed instead.
                            (
                                None,
                                memory::DeploymentTerminal::Failed(
                                    memory::DeploymentFailure::interrupted(
                                        format!(
                                            "{detail}; activation unit name reserved against late dispatch"
                                        ),
                                        None,
                                    ),
                                ),
                            )
                        }
                        ObservedActivationEffect::Differs(_) => {
                            attempted_reservation = Some(self.reserve_for_read(job, unit).await);
                            continue;
                        }
                    };
                    return self
                        .settle_activation_from_read(deployment, activation, terminal)
                        .await
                        .map(|()| ActivationRecoveryStep::Settled)
                        .map_err(|error| error.to_string());
                }
            }
        }
    }

    async fn reserve_for_read(
        &self,
        job: &memory::DeployJob,
        unit: &DetachedActivationUnit,
    ) -> std::result::Result<(), String> {
        let tools = self
            .store
            .target_tools()
            .map_err(|error| error.to_string())?;
        job.reserve_activation_name(unit, tools, self.configuration.effect_execution())
            .await
    }

    async fn settle_activation_from_read(
        &self,
        deployment: u64,
        activation: Option<DetachedActivationRecord>,
        terminal: memory::DeploymentTerminal,
    ) -> Result<()> {
        let _settling = self.store.settlement_gate().lock().await;
        if self
            .store
            .records::<memory::DeploymentRecord>()?
            .iter()
            .any(|record| {
                *record.deployment_identifier.payload() == deployment
                    && record.optional_deployment_terminal.is_some()
            })
        {
            self.store.finish_unacknowledged_terminal(deployment)?;
        } else {
            self.store.commit_activation(
                deployment,
                activation,
                ActivationWitness::Found,
                terminal,
            )?;
        }
        Ok(())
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
    pub request: OwnerDeployment,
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
        if let memory::DeploySubmission::Host(host) = &message.request.request
            && let Some((&deployment, _)) =
                self.activation_recoveries.iter().find(|(_, pending)| {
                    pending.job.cluster_name == host.cluster_name
                        && pending.job.node_name == host.node_name
                })
        {
            self.retry_activation(deployment, context.actor_ref());
        }
        if self.at_capacity() {
            let engine = SchemaRuntime::with_store_and_configuration(
                self.store.clone(),
                self.configuration.clone(),
            );
            return engine
                .reject_deployment_in_flight(message.request.request)
                .into();
        }
        let mut engine = SchemaRuntime::with_store_and_configuration(
            self.store.clone(),
            self.configuration.clone(),
        );
        match engine.submit_owner_deploy(message.request) {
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

/// One deploy pipeline finished (success or failure). Frees a cap slot, forgets
/// the deployment it was running, and launches the waiting jobs the freed slot
/// has room for.
pub struct DeployCompleted {
    pub deployment_identifier: u64,
}

impl Message<DeployCompleted> for DeployJobs {
    type Reply = ();

    async fn handle(
        &mut self,
        message: DeployCompleted,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.end_pipeline(message.deployment_identifier);
        if self.activation_recovery_ready
            && let Ok(jobs) = self.store.deploy_jobs()
            && let Some(job) = jobs
                .into_iter()
                .find(|job| *job.deployment_identifier.payload() == message.deployment_identifier)
            && let Some(unit) = job.detached_activation_unit(self.configuration.daemon_host())
        {
            self.begin_node_read(&job);
            self.enqueue_activation(job, unit, context.actor_ref());
        }
        self.launch_waiting(context.actor_ref().clone());
    }
}

/// One node read of a start's settlement ended, whether it committed, found a
/// terminal, was retracted or failed. Lowers the count of reads of the cluster
/// and node, and launches the waiting jobs that may now run.
pub struct NodeReadEnded {
    pub cluster_name: memory::ClusterName,
    pub node_name: memory::NodeName,
}

impl Message<NodeReadEnded> for DeployJobs {
    type Reply = ();

    async fn handle(
        &mut self,
        message: NodeReadEnded,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.end_node_read(&message.cluster_name, &message.node_name);
        self.launch_waiting(context.actor_ref().clone());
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
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let deployment = *message.request.deployment_identifier.payload();
        if let Some(pending) = self.activation_recoveries.get(&deployment)
            && pending.job.cluster_name == message.request.cluster_name
            && pending.job.node_name == message.request.node_name
        {
            let reason = match *pending.status.borrow() {
                ActivationReachability::Working => {
                    memory::ArchiveRejectionReason::ActivationUnitHeld
                }
                ActivationReachability::Unreadable => {
                    memory::ArchiveRejectionReason::ActivationUnitUnreadable
                }
                ActivationReachability::Unreachable => {
                    memory::ArchiveRejectionReason::NodeUnreachable
                }
            };
            self.retry_activation(deployment, context.actor_ref());
            return ArchiveAnswer(self.store.archive_rejection(reason));
        }
        let answer = self
            .store
            .archive_deployment(
                message.request,
                self.configuration.daemon_host(),
                &self.running,
                self.failed_resumes.contains(&deployment),
                &message.units,
            )
            .await;
        if matches!(&answer, memory::MetaEgress::Archived(_)) {
            self.failed_resumes.remove(&deployment);
        }
        ArchiveAnswer(answer)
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
        self.reconcile_persisted_jobs(context.actor_ref().clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_model as ordinary;
    use crate::schema_runtime::Settlement;
    use crate::{EventHistory as _, GenerationLedger as _, IdentifierAllocating as _};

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
            horizon_input: None,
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
                witness: ActivationWitness::Seen,
                retractions: store.deploy_job_retractions(),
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
            witness: ActivationWitness::Seen,
            retractions: store.deploy_job_retractions(),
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

    /// PID 1's answer about one unit, fixed for a focused test: the unit's
    /// outcome when PID 1 holds it, and no connection to release it over.
    struct FixedUnitLookup(
        std::result::Result<Option<crate::schema_runtime::DetachedActivationOutcome>, String>,
    );

    impl crate::deployment_archive::ActivationUnitLookup for FixedUnitLookup {
        async fn held(
            &self,
            _unit: &crate::schema_runtime::DetachedActivationUnit,
        ) -> std::result::Result<Option<crate::deployment_archive::HeldUnit>, String> {
            self.0.clone().map(|held| {
                held.map(|outcome| crate::deployment_archive::HeldUnit {
                    outcome,
                    optional_connection: None,
                })
            })
        }
    }

    /// The submission of a host job of the fixture node, for `action`.
    fn host_submission_for(action: ordinary::HostDeployAction) -> memory::DeploySubmission {
        let memory::DeploySubmission::Host(mut host) = self_switch_submission() else {
            unreachable!("the self-switch submission is a host deployment");
        };
        host.host_deploy_action = action;
        memory::DeploySubmission::Host(host)
    }

    /// The submission of a user-environment job of the fixture node.
    fn user_environment_submission_for(
        action: ordinary::HistoricalUserEnvironmentAction,
    ) -> memory::DeploySubmission {
        let memory::DeploySubmission::Host(host) = self_switch_submission() else {
            unreachable!("the self-switch submission is a host deployment");
        };
        memory::DeploySubmission::HistoricalUserEnvironment(
            memory::HistoricalUserEnvironmentDeployment {
                cluster_name: host.cluster_name,
                node_name: host.node_name,
                user_name: ordinary::UserName::from("fixture-user"),
                proposal_source: host.proposal_source,
                secrets_input: host.secrets_input,
                flake_reference: host.flake_reference,
                deployment_transport: host.deployment_transport,
                deployment_input_mode: host.deployment_input_mode,
                horizon_input: host.horizon_input,
                deployment_output_selector: host.deployment_output_selector,
                activation_backend: memory::ActivationBackend::HistoricalHomeProfile,
                user_environment_action: action,
                source_revision_policy: host.source_revision_policy,
                optional_nix_builder_spec: host.optional_nix_builder_spec,
                extra_substituter_vector: host.extra_substituter_vector,
            },
        )
    }

    /// An admission of one action on the fixture node, from the identity and
    /// the job such a request makes.
    fn admit(
        store: &Store,
        submission: memory::DeploySubmission,
    ) -> Result<ordinary::DeploymentRecord> {
        admit_on(store, submission, daemon_host())
    }

    /// The same admission on `node`, whose submission names that node.
    fn admit_on(
        store: &Store,
        submission: memory::DeploySubmission,
        node: ordinary::NodeName,
    ) -> Result<ordinary::DeploymentRecord> {
        let (action, environment, artifact) = match &submission {
            memory::DeploySubmission::Host(host) => (
                ordinary::RequestedDeploymentAction::Host(host.host_deploy_action),
                ordinary::DeploymentEnvironment::HostEnvironment,
                ordinary::GenerationArtifact::CompleteHost,
            ),
            memory::DeploySubmission::HistoricalUserEnvironment(user) => (
                ordinary::RequestedDeploymentAction::HistoricalUserEnvironment(
                    user.user_environment_action,
                ),
                ordinary::DeploymentEnvironment::UserEnvironment(user.user_name.clone()),
                ordinary::GenerationArtifact::UserEnvironment,
            ),
        };
        let mut identity = self_switch_identity();
        identity.requested_deployment_action = action;
        identity.deployment_environment = environment;
        identity.generation_artifact = artifact;
        identity.node_name = node.clone();
        let mut job = self_switch_job();
        job.node_name = node;
        job.optional_deploy_submission = Some(submission);
        store.allocate_deployment_record(identity, job)
    }

    // npdy: an activation holds its node from admission until its terminal is
    // recorded. A second activation of the node, of any activating action, is
    // refused with DeploymentInFlight while the first's job exists without a
    // terminal; 0.26.14 admitted it.
    #[tokio::test]
    async fn a_second_activation_of_a_node_is_refused_while_the_first_has_no_terminal() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
        .expect("the first activation is admitted");
        for action in [
            ordinary::HostDeployAction::ActivateNow,
            ordinary::HostDeployAction::TestActivation,
            ordinary::HostDeployAction::SetBootProfile,
            ordinary::HostDeployAction::ScheduleBootOnce,
        ] {
            assert!(
                matches!(
                    admit(&store, host_submission_for(action)),
                    Err(Error::DeploymentInFlight)
                ),
                "{action:?}"
            );
        }
        assert_eq!(store.deploy_jobs().expect("jobs").len(), 1);
    }

    // npdy: the activation is admitted once the first's terminal is recorded,
    // with the first's job still present: the terminal alone releases the node.
    #[tokio::test]
    async fn an_activation_is_admitted_once_the_first_terminal_is_recorded_with_its_job_present() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let first = admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
        .expect("the first activation is admitted");
        store
            .begin_terminal_transition(
                *first.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("persist the terminal and its intent, then stop");
        assert_eq!(
            store.deploy_jobs().expect("jobs").len(),
            1,
            "the job stays until the acknowledgement"
        );
        admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
        .expect("a recorded terminal releases the node");
    }

    // npdy: Realize and Evaluate never conflict, and another node is free.
    #[tokio::test]
    async fn realize_evaluate_and_another_node_are_admitted_beside_an_activation() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
        .expect("the activation is admitted");
        for action in [
            ordinary::HostDeployAction::Realize,
            ordinary::HostDeployAction::Evaluate,
        ] {
            admit(&store, host_submission_for(action))
                .unwrap_or_else(|error| panic!("{action:?} is admitted: {error}"));
        }
        admit(
            &store,
            user_environment_submission_for(ordinary::HistoricalUserEnvironmentAction::Realize),
        )
        .expect("a user-environment realize is admitted");
        // Another node: the same request aimed elsewhere.
        let mut identity = self_switch_identity();
        identity.node_name = ordinary::NodeName::from("fixture-elsewhere");
        let mut job = self_switch_job();
        job.node_name = ordinary::NodeName::from("fixture-elsewhere");
        let memory::DeploySubmission::Host(mut host) = self_switch_submission() else {
            unreachable!("the self-switch submission is a host deployment");
        };
        host.node_name = ordinary::NodeName::from("fixture-elsewhere");
        job.optional_deploy_submission = Some(memory::DeploySubmission::Host(host));
        store
            .allocate_deployment_record(identity, job)
            .expect("an activation of another node is admitted");
    }

    // npdy: a host activation and a user-environment activation of one node
    // exclude each other, in either order.
    #[tokio::test]
    async fn a_host_activation_and_a_user_environment_activation_exclude_each_other() {
        let host = || host_submission_for(ordinary::HostDeployAction::ActivateNow);
        let user = || {
            user_environment_submission_for(ordinary::HistoricalUserEnvironmentAction::ActivateNow)
        };
        for (first, second) in [(host(), user()), (user(), host())] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            admit(&store, first).expect("the first activation is admitted");
            assert!(matches!(
                admit(&store, second),
                Err(Error::DeploymentInFlight)
            ));
        }
    }

    // A deploy job of the node holds a Home retirement until its terminal is
    // recorded, whatever PID 1 says of its unit: a request reads the store and
    // nothing else. 0.26.14 asked PID 1 and admitted past a job whose unit
    // had ended.
    #[tokio::test]
    async fn a_retirement_is_refused_by_a_deploy_job_without_a_terminal() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let (identity, retirement) = user_environment_retirement();
        assert!(matches!(
            store.allocate_user_environment_retirement(identity, retirement),
            Err(Error::DeploymentInFlight)
        ));
    }

    // A job whose terminal is recorded, bound by a commit whose
    // acknowledgement did not follow, does no activation work and does not
    // hold the node against a retirement. The job and the half-written
    // terminal are left as they are.
    #[tokio::test]
    async fn a_retirement_is_admitted_once_the_deploy_jobs_terminal_is_recorded() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let deployment_identifier = *job.deployment_identifier.payload();
        let (identity, retirement) = user_environment_retirement();
        assert!(matches!(
            store.allocate_user_environment_retirement(identity.clone(), retirement.clone()),
            Err(Error::DeploymentInFlight)
        ));
        store
            .begin_terminal_transition(
                deployment_identifier,
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("persist the terminal and its intent, then stop");
        let jobs = store.deploy_jobs().expect("jobs");
        assert_eq!(jobs.len(), 1, "the job stays until the acknowledgement");
        store
            .allocate_user_environment_retirement(identity, retirement)
            .expect("a recorded terminal does not hold the node");
        assert_eq!(store.deploy_jobs().expect("jobs"), jobs);
    }

    const UNIT_GONE: FixedUnitLookup = FixedUnitLookup(Ok(None));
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

    // k5jm: the observer and the start can both read the same ended unit, at
    // the same moment. One commits; the other finds the terminal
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
                witness: ActivationWitness::Seen,
                retractions: store.deploy_job_retractions(),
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

    // k5jm: binding a terminal writes its marker before dispatch, journal and
    // acknowledgement, moves the job out of Activating, and only the
    // acknowledgement retracts the job. The next settlement finds such a
    // terminal and finishes it, at whichever boundary the first stopped. A
    // settlement after it only finds the deployment settled.
    #[tokio::test]
    async fn a_terminal_bound_and_not_acknowledged_is_finished_by_the_next_settlement() {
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
                    witness: ActivationWitness::Seen,
                    retractions: store.deploy_job_retractions(),
                    connection: None,
                })
            };
            // The settlement finishes the terminal the first one left, at
            // whichever boundary it stopped.
            assert_eq!(settle().await, Settlement::Committed, "{crash_after}");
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
            memory::MetaEgress::ArchiveRejected(memory::RejectedArchive::Marked(rejected)) => {
                rejected.archive_rejection_reason
            }
            other => panic!("expected an archive rejection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn archive_does_not_guess_the_end_of_a_missing_own_unit() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = interrupted_self_switch(&store, memory::DeployJobPhase::Activating);
        let before = store_state(&store);
        let reply = store
            .archive_deployment(
                archive_request(&job),
                &daemon_host(),
                &NO_PIPELINES,
                false,
                &UNIT_GONE,
            )
            .await;
        assert_eq!(
            rejection(reply),
            memory::ArchiveRejectionReason::ActivationUnitUnreadable
        );
        assert_eq!(store_state(&store), before);
    }

    fn failed_unit_for(job: &memory::DeployJob) -> FixedUnitLookup {
        let unit = DetachedActivationUnit::for_deployment(&job.deployment_identifier);
        FixedUnitLookup(Ok(Some(
            crate::schema_runtime::DetachedActivationOutcome::Failed(unit.vanished()),
        )))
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
                    false,
                    &failed_unit_for(&job)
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
                        false,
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
        let held = FixedUnitLookup(Ok(Some(
            crate::schema_runtime::DetachedActivationOutcome::Running,
        )));
        let unreadable = FixedUnitLookup(Err(String::new()));
        for (case, reason) in [
            (0, memory::ArchiveRejectionReason::ActivationUnitHeld),
            (1, memory::ArchiveRejectionReason::ActivationUnitUnreadable),
            (2, memory::ArchiveRejectionReason::DeploymentUnknown),
            (3, memory::ArchiveRejectionReason::NodeMismatch),
            (4, memory::ArchiveRejectionReason::NoDurableJob),
            (5, memory::ArchiveRejectionReason::NotSameHostActivation),
            (6, memory::ArchiveRejectionReason::DeploymentPipelineRunning),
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
            let mut running = NO_PIPELINES;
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
                // A remote activation a pipeline of this daemon runs.
                6 => {
                    host = ordinary::NodeName::from("fixture-other-daemon");
                    running = BTreeSet::from([*job.deployment_identifier.payload()]);
                }
                7 => request.node_name = ordinary::NodeName::from("fixture-unknown"),
                _ => {}
            }
            let before = store_state(&store);
            let reply = store
                .archive_deployment(request, &host, &running, false, lookup)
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
                    false,
                    &failed_unit_for(&job)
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
                    false,
                    &failed_unit_for(&job)
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
        let configuration =
            Arc::new(RuntimeConfiguration::test_default().with_daemon_host(daemon_host()));
        let wire_identifier =
            i64::try_from(*job.deployment_identifier.payload()).expect("wire identifier");
        let query = signal_lojix::Input::QueryGenerations(
            signal_lojix::GenerationSelection::ByDeployment(signal_lojix::DeploymentLookup {
                deployment_identifier: signal_lojix::DeploymentIdentifier(wire_identifier),
            }),
        );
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
        let signal_lojix::Output::GenerationsQueried(listing) = reply else {
            panic!("expected a listing, got {reply:?}");
        };
        let record = listing
            .deployment_record_vector
            .iter()
            .find(|record| record.deployment_identifier.0 == wire_identifier)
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
            failed_resumes: BTreeSet::new(),
            waiting: VecDeque::new(),
            node_reads: Vec::new(),
            activation_recoveries: BTreeMap::new(),
            activation_recovery_ready: false,
            route_events: None,
        });
        jobs.wait_for_startup().await;

        let before = store_state(&store);
        let refused = jobs
            .ask(ArchiveDeployment {
                request: archive_request(&job),
                units: FixedUnitLookup(Ok(None)),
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
                units: failed_unit_for(&job),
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

    /// An admitted activation of the fixture node whose cursor is Activating,
    /// for the submission given.
    fn activating(store: &Store, submission: memory::DeploySubmission) -> memory::DeployJob {
        let record = admit(store, submission.clone()).expect("admit the activation");
        let mut job = self_switch_job();
        job.deployment_identifier = record.deployment_identifier.clone();
        job.generation_identifier = record.generation_identifier.clone();
        job.boot_once_unit = None;
        job.deploy_job_phase = memory::DeployJobPhase::Activating;
        job.deploy_resume_stage = memory::DeployResumeStage::RecordGenerationActivated;
        if matches!(
            submission,
            memory::DeploySubmission::HistoricalUserEnvironment(_)
        ) {
            job.activation_backend = memory::ActivationBackend::HistoricalHomeProfile;
        }
        job.optional_deploy_submission = Some(submission);
        store
            .upsert_deploy_job(job.clone())
            .expect("persist the activating cursor");
        job
    }

    struct TestPipelineCapacity;

    impl Message<TestPipelineCapacity> for DeployJobs {
        type Reply = bool;

        async fn handle(&mut self, _: TestPipelineCapacity, _: &mut Context<Self, bool>) -> bool {
            self.at_capacity()
        }
    }

    #[tokio::test]
    async fn an_unreachable_retained_unit_refuses_archive_and_holds_only_its_node() {
        let directory = tempfile::tempdir().expect("private store");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("private SSH fixture");
        fake_ssh(&programs, "", 255);
        let submission = host_submission_for(ordinary::HostDeployAction::ActivateNow);
        let mut job = activating(&store, submission.clone());
        let deployment = *job.deployment_identifier.payload();
        job.boot_once_unit = Some(DetachedActivationUnit::canonical_name(
            &job.deployment_identifier,
        ));
        store
            .upsert_deploy_job(job.clone())
            .expect("exact retained unit cursor");

        let jobs = DeployJobs::spawn(DeployJobs {
            store: store.clone(),
            configuration: remote_configuration(&directory, &programs),
            cap: 1,
            active_count: 1,
            running: BTreeSet::from([deployment]),
            failed_resumes: BTreeSet::new(),
            waiting: VecDeque::new(),
            node_reads: Vec::new(),
            activation_recoveries: BTreeMap::new(),
            activation_recovery_ready: true,
            route_events: None,
        });
        jobs.wait_for_startup().await;
        jobs.ask(DeployCompleted {
            deployment_identifier: deployment,
        })
        .await
        .unwrap();
        assert!(!jobs.ask(TestPipelineCapacity).await.unwrap());

        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let response = jobs
                    .ask(ArchiveDeployment {
                        request: archive_request(&job),
                        units: UNIT_GONE,
                    })
                    .await
                    .unwrap()
                    .0;
                if rejection(response) == memory::ArchiveRejectionReason::NodeUnreachable {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the authorized SSH route becomes known unreachable");
        assert!(terminal_now(&store, &job.deployment_identifier).is_none());
        assert!(matches!(
            admit(&store, submission.clone()),
            Err(Error::DeploymentInFlight)
        ));
        let memory::DeploySubmission::Host(mut other) = submission else {
            panic!("fixture host")
        };
        other.node_name = ordinary::NodeName::from("fixture-free-node");
        let other_node = other.node_name.clone();
        admit_on(
            &store,
            memory::DeploySubmission::Host(other),
            other_node.clone(),
        )
        .expect("another node is free");

        use super::{RecoverySelection, SelectingHeld as _};
        let lookup =
            memory::OrdinaryIngress::QueryGenerations(memory::GenerationSelection::ByDeployment(
                memory::DeploymentLookup::new(job.deployment_identifier.clone()),
            ));
        let selected =
            RecoverySelection::ordinary(&lookup).expect("deployment lookup wakes the held job");
        assert!(selected.addresses(&job));
        let barrier = jobs.ask(selected).await.unwrap();
        assert_eq!(barrier.0.len(), 1);
        for (mut observed, requested) in barrier.0 {
            tokio::time::timeout(
                Duration::from_secs(6),
                observed.wait_for(|done| *done >= requested),
            )
            .await
            .expect("the read is not waiting for the retry clock")
            .expect("the unreachable job is still retained");
        }
        let unrelated = RecoverySelection::Node(job.cluster_name.clone(), other_node);
        assert!(jobs.ask(unrelated).await.unwrap().0.is_empty());
    }

    /// The configuration of a daemon running on another node than the
    /// fixture's, resolving programs from `programs`.
    fn remote_configuration(
        directory: &tempfile::TempDir,
        programs: &tempfile::TempDir,
    ) -> Arc<RuntimeConfiguration> {
        Arc::new(
            RuntimeConfiguration::test_with_effect_program_directory(
                directory.path().join("generated"),
                programs.path().to_path_buf(),
            )
            .with_daemon_host(ordinary::NodeName::from("fixture-other-daemon")),
        )
    }

    /// A fake `ssh` that logs its arguments beside itself, answers a
    /// `readlink` with `answer`, and exits with `status`.
    fn fake_ssh(programs: &tempfile::TempDir, answer: &str, status: i32) {
        fake_ssh_links(programs, answer, answer, status);
    }

    fn fake_ssh_links(programs: &tempfile::TempDir, running: &str, profile: &str, status: i32) {
        use std::os::unix::fs::PermissionsExt as _;
        let ssh = programs.path().join("ssh");
        std::fs::write(
            &ssh,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$(dirname \"$0\")/commands\"\ncase \"$*\" in *readlink*) printf 'RUNNING\\t%s\\nPROFILE\\t%s\\nPERSISTENT\\t%s\\nOVERRIDES-CLEARED\\tyes\\nSERVICES-FINISHED\\tyes\\n' '{running}' '{profile}' '{running}' ;; esac\nexit {status}\n"
            ),
        )
        .expect("write the fake ssh");
        std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755))
            .expect("make the fake ssh executable");
    }

    /// What the fake `ssh` was asked.
    fn ssh_commands(programs: &tempfile::TempDir) -> Option<String> {
        std::fs::read_to_string(programs.path().join("commands")).ok()
    }

    /// The deployment's terminal, once its job's row is gone with it: the
    /// start's settlement runs in a task of its own.
    async fn settled_terminal(
        store: &Store,
        job: &memory::DeployJob,
    ) -> ordinary::DeploymentTerminal {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let terminal = store
                    .records::<ordinary::DeploymentRecord>()
                    .expect("records")
                    .into_iter()
                    .find(|record| record.deployment_identifier == job.deployment_identifier)
                    .and_then(|record| record.optional_deployment_terminal);
                if let Some(terminal) = terminal
                    && store.deploy_jobs().expect("jobs").is_empty()
                {
                    return terminal;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the start settled the activation")
    }

    /// The evidence of an interrupted terminal: its detail and its command.
    fn interrupted_evidence(
        terminal: ordinary::DeploymentTerminal,
    ) -> (String, Option<ordinary::FailedCommand>) {
        let ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
            deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
            deployment_terminal_reason: ordinary::DeploymentTerminalReason::ActivationFailed,
            optional_failure_evidence: Some(evidence),
        }) = terminal
        else {
            panic!("expected an Activate failure with evidence, got {terminal:?}");
        };
        (
            evidence.failure_detail.payload().clone(),
            evidence.optional_failed_command,
        )
    }

    /// An actor with nothing to launch, for a settlement that tells it.
    async fn idle_jobs(
        store: &Arc<Store>,
        directory: &tempfile::TempDir,
        programs: &tempfile::TempDir,
    ) -> ActorRef<DeployJobs> {
        DeployJobs::start(store.clone(), remote_configuration(directory, programs), 1).await
    }

    async fn start_on(store: &Arc<Store>, configuration: Arc<RuntimeConfiguration>) {
        let jobs = DeployJobs::start(store.clone(), configuration, 1).await;
        jobs.ask(ReconcilePersistedJobs)
            .await
            .expect("start reconcile");
    }

    fn live_generation(store: &Store, job: &memory::DeployJob) -> Option<ordinary::LiveGeneration> {
        store
            .records::<ordinary::LiveGeneration>()
            .expect("live rows")
            .into_iter()
            .find(|generation| generation.generation_identifier == job.generation_identifier)
    }

    #[tokio::test]
    async fn startup_finishes_a_remote_activated_job_on_both_sides_of_the_generation_write() {
        for generation_written in [false, true] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let programs = tempfile::tempdir().expect("program directory");
            fake_ssh(&programs, "", 1);
            let store = open_store(&directory);
            let mut job = activating(
                &store,
                host_submission_for(ordinary::HostDeployAction::ActivateNow),
            );
            job.deploy_job_phase = memory::DeployJobPhase::Activated;
            let deployment = *job.deployment_identifier.payload();
            let position = store.allocate_event_log_position().expect("event position");
            store
                .advance_deployment_phase_with_job(
                    deployment,
                    ordinary::DeploymentLifecycle::Activated,
                    job.clone(),
                    ordinary::DeploymentPhaseEvent {
                        deployment_identifier: job.deployment_identifier.clone(),
                        generation_identifier: job.generation_identifier.clone(),
                        cluster_name: job.cluster_name.clone(),
                        node_name: job.node_name.clone(),
                        deployment_phase: ordinary::DeploymentPhase::Activated,
                        event_log_position: ordinary::EventLogPosition::new(position),
                        state_marker: ordinary::StateMarker::from(0),
                        optional_immutable_revision: Some(ordinary::ImmutableRevision::from(
                            REVISION,
                        )),
                        optional_deployment_terminal: None,
                    },
                )
                .expect("commit Activated without a terminal");
            if generation_written {
                let activated = job.activation_record().expect("the observed activation");
                store
                    .record_activation(
                        activated.generation,
                        activated.root,
                        ActivationWitness::Seen,
                    )
                    .expect("commit generation, without advancing the job cursor");
            }
            drop(store);

            let store = open_store(&directory);
            start_on(&store, remote_configuration(&directory, &programs)).await;
            assert_eq!(
                settled_terminal(&store, &job).await,
                ordinary::DeploymentTerminal::Succeeded
            );
            assert!(live_generation(&store, &job).is_some());
            assert_eq!(
                store.records::<ordinary::LiveGeneration>().unwrap().len(),
                1
            );
            let events = store.event_log_in_range(0, u64::MAX).expect("journal");
            assert_eq!(
                events
                    .iter()
                    .filter(|entry| matches!(
                        &entry.logged_event,
                        ordinary::LoggedEvent::Deployment(event)
                            if event.deployment_identifier == job.deployment_identifier
                                && event.optional_deployment_terminal.is_some()
                    ))
                    .count(),
                1
            );
            assert!(ssh_commands(&programs).is_none(), "never replay activation");
        }
    }

    // k5jm: a remote host ActivateNow left Activating, whose node runs its
    // closure, is settled by the start as Succeeded with its generation
    // recorded.
    #[tokio::test]
    async fn a_remote_activation_whose_node_runs_its_closure_succeeds_at_the_start() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        fake_ssh(&programs, CLOSURE, 0);
        let job = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        start_on(&store, remote_configuration(&directory, &programs)).await;
        assert_eq!(
            settled_terminal(&store, &job).await,
            ordinary::DeploymentTerminal::Succeeded
        );
        let generation = live_generation(&store, &job).expect("the generation is recorded");
        assert_eq!(
            generation.generation_slot,
            ordinary::GenerationSlot::Current
        );
        assert!(
            ssh_commands(&programs)
                .expect("the node was read")
                .contains("readlink -e /run/current-system")
        );
    }

    #[tokio::test]
    async fn archive_can_release_only_the_job_whose_reconstruction_failed() {
        let directory = tempfile::tempdir().expect("temporary store");
        let programs = tempfile::tempdir().expect("effect fixtures");
        let store = open_store(&directory);
        let mut job = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        job.deploy_job_phase = memory::DeployJobPhase::Building;
        job.deploy_resume_stage = memory::DeployResumeStage::NixEval;
        store.upsert_deploy_job(job.clone()).unwrap();
        let jobs = idle_jobs(&store, &directory, &programs).await;
        let before = jobs
            .ask(ArchiveDeployment {
                request: archive_request(&job),
                units: FixedUnitLookup(Err("there is no lookup for this cursor".into())),
            })
            .await
            .unwrap();
        assert_eq!(
            rejection(before.0),
            memory::ArchiveRejectionReason::NotSameHostActivation
        );
        jobs.ask(ReconcilePersistedJobs).await.unwrap();
        assert_eq!(store.deploy_jobs().unwrap().len(), 1, "still held");
        let after = jobs
            .ask(ArchiveDeployment {
                request: archive_request(&job),
                units: FixedUnitLookup(Err("there is no lookup for this cursor".into())),
            })
            .await
            .unwrap();
        let memory::MetaEgress::Archived(archived) = after.0 else {
            panic!("owner should be able to end the failed reconstruction");
        };
        assert!(
            archived
                .deployment_record
                .optional_terminal_marker
                .is_some()
        );
        assert!(store.deploy_jobs().unwrap().is_empty());
        assert!(ssh_commands(&programs).is_none());
    }

    // The end the start found is recorded by generation order: a generation
    // older than a Current of its node is Recent and demotes nothing.
    #[tokio::test]
    async fn a_node_read_older_than_a_current_is_recorded_recent() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        fake_ssh(&programs, CLOSURE, 0);
        let job = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        let mut newer = job.clone();
        newer.deployment_identifier =
            ordinary::DeploymentIdentifier::new(*job.deployment_identifier.payload() + 100);
        newer.generation_identifier =
            ordinary::GenerationIdentifier::new(*job.generation_identifier.payload() + 100);
        newer.optional_closure_path = Some(ordinary::ClosurePath::from(
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-newer",
        ));
        let record = newer.activation_record().expect("the newer generation");
        store
            .record_activation(record.generation, record.root, ActivationWitness::Seen)
            .expect("the newer generation is Current");
        start_on(&store, remote_configuration(&directory, &programs)).await;
        assert_eq!(
            settled_terminal(&store, &job).await,
            ordinary::DeploymentTerminal::Succeeded
        );
        assert_eq!(
            live_generation(&store, &job)
                .expect("recorded")
                .generation_slot,
            ordinary::GenerationSlot::Recent
        );
        assert_eq!(
            live_generation(&store, &newer)
                .expect("the newer generation")
                .generation_slot,
            ordinary::GenerationSlot::Current
        );
    }

    // A node that runs another path leaves the job Interrupted, with the read
    // as its evidence, and the node is free: a fresh activation is admitted.
    #[tokio::test]
    async fn a_remote_activation_whose_node_runs_another_path_is_interrupted_and_frees_its_node() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        let other = "/nix/store/cccccccccccccccccccccccccccccccc-other-system";
        fake_ssh(&programs, other, 0);
        let job = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        assert!(matches!(
            admit(
                &store,
                host_submission_for(ordinary::HostDeployAction::ActivateNow)
            ),
            Err(Error::DeploymentInFlight)
        ));
        start_on(&store, remote_configuration(&directory, &programs)).await;
        let (detail, command) = interrupted_evidence(settled_terminal(&store, &job).await);
        assert!(detail.starts_with("interrupted:"), "{detail}");
        assert!(detail.contains(other), "{detail}");
        assert!(detail.contains(CLOSURE), "{detail}");
        let command = command.expect("the read is the command");
        assert_eq!(command.command_program.payload(), "ssh");
        assert_eq!(command.optional_exit_code, Some(ordinary::ExitCode::new(0)));
        assert!(live_generation(&store, &job).is_none());
        admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
        .expect("the node is free for a fresh activation");
    }

    #[tokio::test]
    async fn a_remote_switch_reads_both_links_once_and_test_needs_only_the_running_link() {
        for (action, wanted) in [
            (ordinary::HostDeployAction::ActivateNow, false),
            (ordinary::HostDeployAction::TestActivation, true),
        ] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            let programs = tempfile::tempdir().expect("program directory");
            let other = "/nix/store/cccccccccccccccccccccccccccccccc-prior-profile";
            fake_ssh_links(&programs, CLOSURE, other, 0);
            let job = activating(&store, host_submission_for(action));
            start_on(&store, remote_configuration(&directory, &programs)).await;
            let terminal = settled_terminal(&store, &job).await;
            if wanted {
                assert_eq!(terminal, ordinary::DeploymentTerminal::Succeeded);
                assert_eq!(
                    live_generation(&store, &job).unwrap().generation_slot,
                    ordinary::GenerationSlot::Recent
                );
            } else {
                let (detail, _) = interrupted_evidence(terminal);
                assert!(detail.contains(&format!("PROFILE is {other}")), "{detail}");
                assert!(live_generation(&store, &job).is_none());
            }
            let invocation = ssh_commands(&programs).expect("read command");
            assert_eq!(invocation.matches("BatchMode=yes").count(), 1);
            assert!(invocation.contains("readlink -e /run/current-system"));
            assert_eq!(
                invocation.contains("readlink -e /nix/var/nix/profiles/system"),
                !wanted
            );
        }
    }

    #[tokio::test]
    async fn unreadable_legacy_activation_stays_held_until_the_owner_archives_it() {
        let directory = tempfile::tempdir().expect("temporary store");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        fake_ssh(&programs, "", 255);
        let job = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        let settlement = crate::schema_runtime::NodeSettlement {
            local: false,
            store: store.clone(),
            execution: remote_configuration(&directory, &programs)
                .effect_execution()
                .clone(),
            job: job.clone(),
            retractions: store.deploy_job_retractions(),
            jobs: idle_jobs(&store, &directory, &programs).await,
        };
        let verdict = settlement.read().await;
        assert!(
            matches!(&verdict, crate::schema_runtime::NodeVerdict::Unverified(detail) if detail.contains("could not be read"))
        );
        assert!(matches!(
            settlement.commit(verdict).await,
            crate::schema_runtime::Settlement::Retained(_)
        ));
        assert!(terminal_now(&store, &job.deployment_identifier).is_none());
        assert!(matches!(
            store
                .archive_deployment(
                    archive_request(&job),
                    &ordinary::NodeName::from("fixture-other-daemon"),
                    &NO_PIPELINES,
                    false,
                    &UNIT_GONE,
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
    }

    #[tokio::test]
    async fn a_boot_action_is_not_proved_by_matching_the_running_link_and_profile() {
        for action in [
            ordinary::HostDeployAction::SetBootProfile,
            ordinary::HostDeployAction::ScheduleBootOnce,
        ] {
            let directory = tempfile::tempdir().expect("temporary store");
            let store = open_store(&directory);
            let programs = tempfile::tempdir().expect("program directory");
            let ssh = programs.path().join("ssh");
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::write(
                &ssh,
                format!(
                    "#!/bin/sh\nprintf 'RUNNING\\t%s\\nPROFILE\\t%s\\n' '{CLOSURE}' '{CLOSURE}'\n"
                ),
            )
            .unwrap();
            std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
            let job = activating(&store, host_submission_for(action));
            let settlement = crate::schema_runtime::NodeSettlement {
                local: false,
                store: store.clone(),
                execution: remote_configuration(&directory, &programs)
                    .effect_execution()
                    .clone(),
                job: job.clone(),
                retractions: store.deploy_job_retractions(),
                jobs: idle_jobs(&store, &directory, &programs).await,
            };
            assert!(matches!(
                settlement.read().await,
                crate::schema_runtime::NodeVerdict::Unverified(_)
            ));
            assert!(terminal_now(&store, &job.deployment_identifier).is_none());
        }
    }

    #[tokio::test]
    async fn retired_deploy_cursors_settle_locally_without_starting_or_probing() {
        for phase in [
            memory::DeployJobPhase::Submitted,
            memory::DeployJobPhase::Activating,
        ] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            let programs = tempfile::tempdir().expect("program directory");
            fake_ssh(&programs, CLOSURE, 0);
            let job = activating(
                &store,
                user_environment_submission_for(
                    ordinary::HistoricalUserEnvironmentAction::ActivateNow,
                ),
            );
            let mut job = job;
            job.deploy_job_phase = phase;
            store
                .upsert_deploy_job(job.clone())
                .expect("persist retired cursor");
            start_on(&store, remote_configuration(&directory, &programs)).await;
            let (detail, command) = interrupted_evidence(settled_terminal(&store, &job).await);
            assert!(detail.contains("no longer supported"), "{detail}");
            assert_eq!(command, None);
            assert_eq!(ssh_commands(&programs), None);
            assert!(live_generation(&store, &job).is_none());
            assert!(store.deploy_jobs().expect("jobs").is_empty());
        }
    }

    #[tokio::test]
    async fn a_stale_retired_deploy_cursor_does_not_overwrite_its_completed_history() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        fake_ssh(&programs, CLOSURE, 0);
        let job = activating(
            &store,
            user_environment_submission_for(ordinary::HistoricalUserEnvironmentAction::ActivateNow),
        );
        store
            .terminalize_deployment(
                *job.deployment_identifier.payload(),
                ordinary::DeploymentTerminal::Succeeded,
            )
            .expect("record old completion");
        store
            .upsert_deploy_job(job.clone())
            .expect("persist stale cursor");
        start_on(&store, remote_configuration(&directory, &programs)).await;
        assert_eq!(
            settled_terminal(&store, &job).await,
            ordinary::DeploymentTerminal::Succeeded
        );
        assert_eq!(ssh_commands(&programs), None);
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    // Archive may end the deployment while the node is being read: the
    // settlement then commits nothing, neither a generation nor a terminal.
    #[tokio::test]
    async fn a_deployment_archived_before_the_settlement_commits_gets_nothing_more() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        fake_ssh(&programs, CLOSURE, 0);
        let job = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        let settlement = crate::schema_runtime::NodeSettlement {
            local: false,
            store: store.clone(),
            execution: remote_configuration(&directory, &programs)
                .effect_execution()
                .clone(),
            job: job.clone(),
            retractions: store.deploy_job_retractions(),
            jobs: idle_jobs(&store, &directory, &programs).await,
        };
        let verdict = settlement.read().await;
        assert!(matches!(
            verdict,
            crate::schema_runtime::NodeVerdict::Runs(_)
        ));
        assert!(matches!(
            store
                .archive_deployment(
                    archive_request(&job),
                    &ordinary::NodeName::from("fixture-other-daemon"),
                    &NO_PIPELINES,
                    false,
                    &FixedUnitLookup(Err("never asked".to_string())),
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
        assert_eq!(
            settlement.commit(verdict).await,
            Settlement::AlreadyTerminal
        );
        assert!(live_generation(&store, &job).is_none());
        let (detail, _) = interrupted_evidence(settled_terminal(&store, &job).await);
        assert_eq!(detail, "interrupted: archived by the owner");
    }

    // The owner's word ends an Activating job that is not a same-host unit
    // and that no pipeline of this daemon runs, with no read of anything: the
    // interrupted terminal, its detail naming the owner, and no command.
    #[tokio::test]
    async fn archive_ends_an_activation_that_has_no_unit_as_the_owners_word() {
        let remote = ordinary::NodeName::from("fixture-other-daemon");
        for (case, submission, host) in [
            (
                "remote host ActivateNow",
                host_submission_for(ordinary::HostDeployAction::ActivateNow),
                remote.clone(),
            ),
            (
                "same-host SetBootProfile",
                host_submission_for(ordinary::HostDeployAction::SetBootProfile),
                daemon_host(),
            ),
            (
                "user-environment ActivateNow",
                user_environment_submission_for(
                    ordinary::HistoricalUserEnvironmentAction::ActivateNow,
                ),
                daemon_host(),
            ),
        ] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            let job = activating(&store, submission);
            let reply = store
                .archive_deployment(
                    archive_request(&job),
                    &host,
                    &NO_PIPELINES,
                    false,
                    &FixedUnitLookup(Err("never asked".to_string())),
                )
                .await;
            let memory::MetaEgress::Archived(applied) = reply else {
                panic!("{case}: expected Archived, got {reply:?}");
            };
            let terminal = ordinary::DeploymentTerminal::Failed(
                ordinary::DeploymentFailure::interrupted("archived by the owner", None),
            );
            assert_eq!(
                applied.deployment_record.optional_deployment_terminal,
                Some(terminal.clone()),
                "{case}"
            );
            let (detail, command) = interrupted_evidence(terminal);
            assert_eq!(detail, "interrupted: archived by the owner", "{case}");
            assert_eq!(command, None, "{case}");
            assert!(store.deploy_jobs().expect("jobs").is_empty(), "{case}");
        }
    }

    // A job the start could not launch at the cap waits in the actor, and is
    // launched when a pipeline ends.
    #[tokio::test]
    async fn a_job_the_start_could_not_launch_at_the_cap_is_launched_when_a_pipeline_ends() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("an empty program directory");
        let record = admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
        .expect("admit the activation");
        assert_eq!(store.deploy_jobs().expect("jobs").len(), 1);
        let running_elsewhere = 7_777;
        let jobs = DeployJobs::spawn(DeployJobs {
            store: store.clone(),
            configuration: remote_configuration(&directory, &programs),
            cap: 1,
            active_count: 1,
            running: BTreeSet::from([running_elsewhere]),
            failed_resumes: BTreeSet::new(),
            waiting: VecDeque::new(),
            node_reads: Vec::new(),
            activation_recoveries: BTreeMap::new(),
            activation_recovery_ready: false,
            route_events: None,
        });
        jobs.wait_for_startup().await;
        jobs.ask(ReconcilePersistedJobs)
            .await
            .expect("start reconcile");
        tokio::time::sleep(Duration::from_millis(300)).await;
        let terminal_of = || {
            store
                .records::<ordinary::DeploymentRecord>()
                .expect("records")
                .into_iter()
                .find(|stored| stored.deployment_identifier == record.deployment_identifier)
                .and_then(|stored| stored.optional_deployment_terminal)
        };
        assert_eq!(terminal_of(), None, "the cap is full: nothing is launched");
        assert_eq!(
            store.deploy_jobs().expect("jobs").len(),
            1,
            "it holds its node"
        );
        jobs.ask(DeployCompleted {
            deployment_identifier: running_elsewhere,
        })
        .await
        .expect("a pipeline ends");
        tokio::time::timeout(Duration::from_secs(10), async {
            while terminal_of().is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the waiting job was launched, and its pipeline ended");
    }

    /// A fake `ssh` that logs its arguments, and answers a `readlink` with
    /// `answer` only once the test creates the file `release` beside it. It
    /// records its process in `pid` before it waits.
    fn gated_ssh(programs: &tempfile::TempDir, answer: &str) {
        use std::os::unix::fs::PermissionsExt as _;
        let ssh = programs.path().join("ssh");
        std::fs::write(
            &ssh,
            format!(
                "#!/bin/sh\ndir=$(dirname \"$0\")\nprintf '%s\\n' \"$*\" >> \"$dir/commands\"\ncase \"$*\" in *readlink*)\necho $$ > \"$dir/pid\"\nwhile [ ! -e \"$dir/release\" ]; do sleep 0.05; done\nprintf 'RUNNING\\t%s\\nPROFILE\\t%s\\nPERSISTENT\\t%s\\nOVERRIDES-CLEARED\\tyes\\nSERVICES-FINISHED\\tyes\\n' '{answer}' '{answer}' '{answer}' ;; esac\nexit 0\n"
            ),
        )
        .expect("write the gated ssh");
        std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o755))
            .expect("make the gated ssh executable");
    }

    /// The deployment's terminal, when it has one.
    fn terminal_now(
        store: &Store,
        deployment: &ordinary::DeploymentIdentifier,
    ) -> Option<ordinary::DeploymentTerminal> {
        store
            .records::<ordinary::DeploymentRecord>()
            .expect("records")
            .into_iter()
            .find(|stored| stored.deployment_identifier == *deployment)
            .and_then(|stored| stored.optional_deployment_terminal)
    }

    /// Wait for the deployment's terminal.
    async fn terminal_within(
        store: &Store,
        deployment: &ordinary::DeploymentIdentifier,
    ) -> ordinary::DeploymentTerminal {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(terminal) = terminal_now(store, deployment) {
                    return terminal;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the deployment reached a terminal")
    }

    /// The process the gated ssh recorded, once it runs.
    async fn gated_ssh_process(programs: &tempfile::TempDir) -> u32 {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(text) = std::fs::read_to_string(programs.path().join("pid"))
                    && let Ok(pid) = text.trim().parse::<u32>()
                {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the node read runs over the gated ssh")
    }

    // k5jm: a node's resumed jobs wait for its node read. One node has an
    // Activating job whose read blocks and a pre-activation job: the
    // pre-activation job is not launched while the read blocks, and is
    // launched once the read commits. A pre-activation job of another node
    // is launched at once. 0.26.16 launched the node's job beside its read.
    #[tokio::test]
    async fn a_pre_activation_job_waits_for_the_node_read_of_its_node() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        gated_ssh(&programs, CLOSURE);
        let other = ordinary::NodeName::from("fixture-elsewhere");
        let memory::DeploySubmission::Host(mut elsewhere_host) =
            host_submission_for(ordinary::HostDeployAction::Realize)
        else {
            unreachable!("a host submission");
        };
        elsewhere_host.node_name = other.clone();
        let waiting = admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::Realize),
        )
        .expect("the pre-activation job of the node");
        let reading = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        let elsewhere = admit_on(
            &store,
            memory::DeploySubmission::Host(elsewhere_host),
            other,
        )
        .expect("the pre-activation job of another node");
        // The cap has room for all three: the node read alone holds the first
        // job back.
        let jobs = DeployJobs::start(
            store.clone(),
            remote_configuration(&directory, &programs),
            3,
        )
        .await;
        jobs.ask(ReconcilePersistedJobs)
            .await
            .expect("start reconcile");
        terminal_within(&store, &elsewhere.deployment_identifier).await;
        gated_ssh_process(&programs).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            terminal_now(&store, &waiting.deployment_identifier),
            None,
            "the node's read blocks: its job is not launched"
        );
        std::fs::write(programs.path().join("release"), "").expect("let the node read go");
        assert_eq!(
            terminal_within(&store, &reading.deployment_identifier).await,
            ordinary::DeploymentTerminal::Succeeded
        );
        terminal_within(&store, &waiting.deployment_identifier).await;
    }

    // k5jm: a node read ends when its job does. Archive ends the job of a
    // read that blocks: the read's process is killed, the settlement commits
    // nothing, and the waiting job of the node is then launched. 0.26.16
    // left the read running.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_node_read_ends_when_its_job_is_archived() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let programs = tempfile::tempdir().expect("program directory");
        gated_ssh(&programs, CLOSURE);
        let waiting = admit(
            &store,
            host_submission_for(ordinary::HostDeployAction::Realize),
        )
        .expect("the pre-activation job of the node");
        let reading = activating(
            &store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        );
        let jobs = DeployJobs::start(
            store.clone(),
            remote_configuration(&directory, &programs),
            2,
        )
        .await;
        jobs.ask(ReconcilePersistedJobs)
            .await
            .expect("start reconcile");
        let pid = gated_ssh_process(&programs).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(terminal_now(&store, &waiting.deployment_identifier), None);
        assert!(matches!(
            store
                .archive_deployment(
                    archive_request(&reading),
                    &ordinary::NodeName::from("fixture-other-daemon"),
                    &NO_PIPELINES,
                    false,
                    &UNIT_GONE,
                )
                .await,
            memory::MetaEgress::Archived(_)
        ));
        // The process is gone, or a zombie its parent has yet to reap.
        let alive = || {
            std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .ok()
                .and_then(|stat| {
                    stat.rsplit(')')
                        .next()
                        .map(|rest| rest.trim_start().to_string())
                })
                .is_some_and(|rest| !rest.starts_with('Z'))
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while alive() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the node read's process was killed"));
        terminal_within(&store, &waiting.deployment_identifier).await;
        let (detail, _) = interrupted_evidence(
            terminal_now(&store, &reading.deployment_identifier).expect("the archived terminal"),
        );
        assert_eq!(detail, "interrupted: archived by the owner");
        assert!(
            live_generation(&store, &reading).is_none(),
            "the retracted settlement committed nothing"
        );
    }

    /// An Activating host ActivateNow of this daemon's own node: its unit is
    /// the one PID 1 may hold.
    fn held_unit_job(store: &Store) -> memory::DeployJob {
        activating(
            store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
        )
    }

    async fn archive_with(
        store: &Store,
        job: &memory::DeployJob,
        lookup: &FixedUnitLookup,
    ) -> memory::MetaEgress {
        store
            .archive_deployment(
                archive_request(job),
                &daemon_host(),
                &NO_PIPELINES,
                false,
                lookup,
            )
            .await
    }

    // k5jm: Archive settles a held unit that ended Succeeded by its result:
    // the terminal is Succeeded and the generation is recorded by generation
    // order, Recent under a newer Current. 0.26.16 refused it as held.
    #[tokio::test]
    async fn archive_settles_a_held_unit_that_ended_succeeded() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = held_unit_job(&store);
        let mut newer = job.clone();
        newer.deployment_identifier =
            ordinary::DeploymentIdentifier::new(*job.deployment_identifier.payload() + 100);
        newer.generation_identifier =
            ordinary::GenerationIdentifier::new(*job.generation_identifier.payload() + 100);
        newer.optional_closure_path = Some(ordinary::ClosurePath::from(
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-newer",
        ));
        let record = newer.activation_record().expect("the newer generation");
        store
            .record_activation(record.generation, record.root, ActivationWitness::Seen)
            .expect("the newer generation is Current");
        let reply = archive_with(
            &store,
            &job,
            &FixedUnitLookup(Ok(Some(
                crate::schema_runtime::DetachedActivationOutcome::Succeeded,
            ))),
        )
        .await;
        let memory::MetaEgress::Archived(applied) = reply else {
            panic!("expected Archived, got {reply:?}");
        };
        assert_eq!(
            applied.deployment_record.optional_deployment_terminal,
            Some(ordinary::DeploymentTerminal::Succeeded)
        );
        assert_eq!(
            live_generation(&store, &job)
                .expect("the generation is recorded")
                .generation_slot,
            ordinary::GenerationSlot::Recent
        );
        assert_eq!(
            live_generation(&store, &newer)
                .expect("the newer generation")
                .generation_slot,
            ordinary::GenerationSlot::Current
        );
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    // k5jm: Archive settles a held unit that ended Failed with the unit's own
    // failure, and records no generation.
    #[tokio::test]
    async fn archive_settles_a_held_unit_that_ended_failed_with_its_failure() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = open_store(&directory);
        let job = held_unit_job(&store);
        let failure = crate::schema_runtime::DetachedActivationUnit::for_deployment(
            &job.deployment_identifier,
        )
        .vanished();
        let expected = crate::schema_runtime::DetachedActivationUnit::terminal_outcome(Some(
            crate::schema_runtime::DetachedActivationOutcome::Failed(failure.clone()),
        ));
        let reply = archive_with(
            &store,
            &job,
            &FixedUnitLookup(Ok(Some(
                crate::schema_runtime::DetachedActivationOutcome::Failed(failure),
            ))),
        )
        .await;
        let memory::MetaEgress::Archived(applied) = reply else {
            panic!("expected Archived, got {reply:?}");
        };
        assert_eq!(
            applied.deployment_record.optional_deployment_terminal,
            expected
        );
        assert!(live_generation(&store, &job).is_none());
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    // k5jm: a unit PID 1 holds and that still runs, or whose state cannot be
    // read, stays held; absence and failure to ask are not a terminal.
    #[tokio::test]
    async fn archive_of_a_held_unit_depends_on_what_pid_1_holds_of_it() {
        use crate::schema_runtime::DetachedActivationOutcome as Outcome;
        for (case, lookup, reason) in [
            (
                "running",
                FixedUnitLookup(Ok(Some(Outcome::Running))),
                Some(memory::ArchiveRejectionReason::ActivationUnitHeld),
            ),
            (
                "missing",
                FixedUnitLookup(Ok(Some(Outcome::Missing))),
                Some(memory::ArchiveRejectionReason::ActivationUnitHeld),
            ),
            (
                "unreadable",
                FixedUnitLookup(Ok(Some(Outcome::Unreadable))),
                Some(memory::ArchiveRejectionReason::ActivationUnitHeld),
            ),
            (
                "not held",
                FixedUnitLookup(Ok(None)),
                Some(memory::ArchiveRejectionReason::ActivationUnitUnreadable),
            ),
            (
                "unaskable",
                FixedUnitLookup(Err("no bus".to_string())),
                Some(memory::ArchiveRejectionReason::ActivationUnitUnreadable),
            ),
        ] {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = open_store(&directory);
            let job = held_unit_job(&store);
            let before = store_state(&store);
            let reply = archive_with(&store, &job, &lookup).await;
            match reason {
                Some(reason) => {
                    assert_eq!(rejection(reply), reason, "{case}");
                    assert_eq!(store_state(&store), before, "{case}");
                }
                None => {
                    let memory::MetaEgress::Archived(applied) = reply else {
                        panic!("{case}: expected Archived, got {reply:?}");
                    };
                    assert_eq!(
                        applied.deployment_record.optional_deployment_terminal,
                        Some(vanished_terminal(&job)),
                        "{case}"
                    );
                }
            }
        }
    }

    // ---- Reconcile: the owner's word that a failed activation left its
    // closure on the node ----

    /// A node as a reconciliation reads it, built in directories of the test.
    ///
    /// The closure a request names must be a canonical store-item root, which
    /// only `/nix/store/<hash>-<name>` is, and a test cannot create one there.
    /// So the node is a directory tree with its own `nix/store`, and its
    /// `readlink` is a wrapper that answers every resolved path as the node
    /// itself would: with the tree's root taken off, as under a chroot. The
    /// links, the boot directory and the firmware variables are real files
    /// read by the real script, `awk`, `tail`, `tr` and `grep`; only the
    /// store prefix is mapped, and `nix-store` lists what the test chooses.
    struct ReconcileNode {
        directory: tempfile::TempDir,
        programs: tempfile::TempDir,
        _node: tempfile::TempDir,
        root: std::path::PathBuf,
        store: Arc<Store>,
    }

    const ONE_SHOT: &str = "LoaderEntryOneShot-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f";
    const FIRMWARE_DEFAULT: &str = "LoaderEntryDefault-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f";
    const FIRMWARE_PREFERRED: &str = "LoaderEntryPreferred-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f";

    impl ReconcileNode {
        fn new() -> Self {
            let directory = tempfile::tempdir().expect("temporary store directory");
            let node = tempfile::tempdir().expect("node directory");
            let root = std::fs::canonicalize(node.path()).expect("canonical node root");
            for place in ["nix/store", "links", "boot/entries", "efivars"] {
                std::fs::create_dir_all(root.join(place)).expect("node place");
            }
            std::fs::write(
                root.join("efivars")
                    .join("LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f"),
                b"\x06\x00\x00\x00s\x00d\x00\x00\x00",
            )
            .expect("the boot loader's LoaderInfo");
            let this = Self {
                store: open_store(&directory),
                programs: tempfile::tempdir().expect("program directory"),
                directory,
                _node: node,
                root,
            };
            this.reachable();
            this.program(
                "readlink",
                &format!(
                    "resolved=$(PATH='{}' readlink \"$@\") || exit $?\nprintf '%s\\n' \"${{resolved#{}}}\"\n",
                    std::env::var("PATH").expect("PATH"),
                    this.root.display(),
                ),
            );
            this.requisites(&[]);
            this
        }

        fn program(&self, name: &str, body: &str) {
            use std::os::unix::fs::PermissionsExt as _;
            let path = self.programs.path().join(name);
            std::fs::write(&path, format!("#!/bin/sh\n{body}")).expect("write the program");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                .expect("make the program executable");
        }

        /// An `ssh` that runs its last argument here, as the node would, with
        /// the test's programs first on `PATH`.
        fn reachable(&self) {
            let programs = self.programs.path().display();
            self.program(
                "ssh",
                &format!(
                    "echo call >> '{programs}/calls'\nfor argument in \"$@\"; do command=\"$argument\"; done\nPATH='{programs}':\"$PATH\" exec /bin/sh -c \"$command\"\n"
                ),
            );
        }

        fn unreachable(&self) {
            let programs = self.programs.path().display();
            self.program(
                "ssh",
                &format!("echo call >> '{programs}/calls'\nexit 255\n"),
            );
        }

        /// How many times the node was reached.
        fn calls(&self) -> usize {
            std::fs::read_to_string(self.programs.path().join("calls"))
                .map(|text| text.lines().count())
                .unwrap_or(0)
        }

        /// The store items `nix-store --query --requisites` lists.
        fn requisites(&self, items: &[&str]) {
            let lines: Vec<String> = items.iter().map(|item| format!("'{item}'")).collect();
            self.program(
                "nix-store",
                &format!("printf '%s\\n' {}\n", lines.join(" ")),
            );
        }

        /// A store item of the node, as the node names it.
        fn item(letter: char, name: &str) -> String {
            format!("/nix/store/{}-{name}", letter.to_string().repeat(32))
        }

        fn make_item(&self, item: &str) {
            std::fs::create_dir_all(self.root.join(item.trim_start_matches('/')))
                .expect("make the store item");
        }

        /// A link of the node resolving to `item`, made if it is not there.
        fn link(&self, name: &str, item: &str) -> String {
            self.make_item(item);
            let link = self.root.join("links").join(name);
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(self.root.join(item.trim_start_matches('/')), &link)
                .expect("make the link");
            link.display().to_string()
        }

        fn boot_entry(&self, name: &str, system: &str) {
            self.generation_entry(name, system, 1);
        }

        fn generation_entry(&self, name: &str, system: &str, generation: u32) {
            std::fs::write(
                self.root.join("boot/entries").join(name),
                format!(
                    "title fixture\nversion Generation {generation} NixOS\nsort-key nixos\noptions init={system}/init loglevel=4\n"
                ),
            )
            .expect("write the boot entry");
        }

        fn loader_default(&self, entry: &str) {
            std::fs::write(
                self.root.join("boot/loader.conf"),
                format!("timeout 3\ndefault {entry}\n"),
            )
            .expect("write loader.conf");
        }

        /// A firmware variable: four attribute bytes, then the entry's name
        /// in UTF-16LE, NUL-ended.
        fn firmware_variable(&self, variable: &str, entry: &str) {
            let mut bytes = vec![7u8, 0, 0, 0];
            for unit in entry.encode_utf16().chain([0]) {
                bytes.extend(unit.to_le_bytes());
            }
            std::fs::write(self.root.join("efivars").join(variable), bytes)
                .expect("write the firmware variable");
        }

        /// The node as an activation that ended in a failed switch left it:
        /// everything reads `closure`, the entry `loader.conf` names boots it.
        fn running_the(&self, closure: &str) {
            self.link("running", closure);
            self.link("profile", closure);
            self.boot_entry("generation-9.conf", closure);
            self.loader_default("generation-9.conf");
        }

        fn source(&self) -> memory::NodeObservationSource {
            let path = |name: &str| self.root.join(name).display().to_string();
            memory::NodeObservationSource {
                running_system_link: memory::RunningSystemLink::from(path("links/running")),
                system_profile_link: memory::SystemProfileLink::from(path("links/profile")),
                boot_loader_directory: memory::BootLoaderDirectory::from(path("boot")),
                firmware_variable_directory: memory::FirmwareVariableDirectory::from(path(
                    "efivars",
                )),
                home_link_vector: Vec::new(),
            }
        }

        fn request(
            &self,
            record: &ordinary::DeploymentRecord,
            closure: &str,
        ) -> memory::ReconcileRequest {
            memory::ReconcileRequest {
                cluster_name: ordinary::ClusterName::from("fixture-cluster"),
                node_name: daemon_host(),
                deployment_identifier: record.deployment_identifier.clone(),
                closure_path: ordinary::ClosurePath::from(closure),
                deployment_transport: memory::DeploymentTransport {
                    nix_store_uri: memory::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
                    ssh_destination: memory::SshDestination::from("root@fixture-daemon.invalid"),
                },
                node_observation_source: self.source(),
            }
        }

        async fn reconcile(&self, request: memory::ReconcileRequest) -> memory::MetaEgress {
            use crate::live_reconciliation::LiveReconciling as _;
            let configuration = remote_configuration(&self.directory, &self.programs);
            self.store
                .reconcile_live(request, configuration.effect_execution())
                .await
        }

        /// A deployment of `action` on the fixture node, admitted and ended
        /// in `terminal`.
        fn ended(
            &self,
            identity: ordinary::DeploymentRequestIdentity,
            terminal: ordinary::DeploymentTerminal,
        ) -> ordinary::DeploymentRecord {
            let record = self
                .store
                .allocate_deployment_record(identity, self_switch_job())
                .expect("admit the deployment");
            self.store
                .terminalize_deployment(*record.deployment_identifier.payload(), terminal)
                .expect("end the deployment");
            self.store
                .records::<ordinary::DeploymentRecord>()
                .expect("records")
                .into_iter()
                .find(|stored| stored.deployment_identifier == record.deployment_identifier)
                .expect("the ended record")
        }

        /// A host `ActivateNow` whose detached switch failed at activation,
        /// its receipt naming the switch of the closure most tests reconcile.
        fn failed_activation(&self) -> ordinary::DeploymentRecord {
            self.failed_activation_naming(&Self::item('a', "reconciled"))
        }

        /// The same, its receipt naming the switch of `closure`, as 0.26.17
        /// wrote it.
        fn failed_activation_naming(&self, closure: &str) -> ordinary::DeploymentRecord {
            self.ended(self_switch_identity(), failed_naming_the_switch_of(closure))
        }

        /// A generation of the fixture node recorded before, in `slot`.
        fn prior_generation(
            &self,
            slot: ordinary::GenerationSlot,
            letter: char,
        ) -> ordinary::GenerationIdentifier {
            let record = self.ended(
                self_switch_identity(),
                ordinary::DeploymentTerminal::Succeeded,
            );
            let closure = ordinary::ClosurePath::from(Self::item(letter, "prior"));
            let identity = self_switch_identity();
            self.store
                .append_live_generation(ordinary::LiveGeneration {
                    deployment_identifier: record.deployment_identifier.clone(),
                    generation_identifier: record.generation_identifier.clone(),
                    cluster_name: identity.cluster_name.clone(),
                    node_name: identity.node_name.clone(),
                    deployment_environment: identity.deployment_environment,
                    generation_artifact: identity.generation_artifact,
                    activation_effect: identity.activation_effect,
                    generation_slot: slot,
                    closure_path: closure.clone(),
                    source_revision_record: ordinary::SourceRevisionRecord {
                        source_revision_policy: identity.source_revision_policy,
                        requested_ref: ordinary::FlakeReference::from(""),
                        resolved_ref: ordinary::FlakeReference::from(""),
                        string: REVISION.to_string(),
                    },
                })
                .expect("seed the live row");
            self.store
                .append_gc_root(ordinary::GcRoot {
                    generation_identifier: record.generation_identifier.clone(),
                    cluster_name: identity.cluster_name,
                    node_name: identity.node_name,
                    generation_slot: slot,
                    closure_path: closure,
                    optional_pin_label: None,
                })
                .expect("seed the root");
            record.generation_identifier
        }

        /// The slots of a generation's live row and GC root, when it has them.
        fn slots(
            &self,
            generation: &ordinary::GenerationIdentifier,
        ) -> Option<(ordinary::GenerationSlot, ordinary::GenerationSlot)> {
            let live = self
                .store
                .records::<ordinary::LiveGeneration>()
                .expect("live rows")
                .into_iter()
                .find(|row| row.generation_identifier == *generation)?
                .generation_slot;
            let root = self
                .store
                .records::<ordinary::GcRoot>()
                .expect("roots")
                .into_iter()
                .find(|row| row.generation_identifier == *generation)?
                .generation_slot;
            Some((live, root))
        }

        /// Everything a reconciliation could write.
        fn written(
            &self,
        ) -> (
            u64,
            Vec<ordinary::DeploymentRecord>,
            Vec<ordinary::LiveGeneration>,
            Vec<ordinary::GcRoot>,
            Vec<ordinary::EventLogEntry>,
        ) {
            (
                self.store.commit_sequence().expect("commit sequence"),
                self.store
                    .records::<ordinary::DeploymentRecord>()
                    .expect("records"),
                self.store
                    .records::<ordinary::LiveGeneration>()
                    .expect("live rows"),
                self.store.records::<ordinary::GcRoot>().expect("roots"),
                self.store
                    .event_log_in_range(0, u64::MAX)
                    .expect("event log"),
            )
        }
    }

    /// One alteration of a good request.
    type RequestChange = Box<dyn Fn(&mut memory::ReconcileRequest)>;

    /// One alteration of the node a good request reads.
    type NodeChange = Box<dyn Fn(&ReconcileNode)>;

    fn failed_at(stage: ordinary::DeploymentFailureStage) -> ordinary::DeploymentTerminal {
        ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
            deployment_failure_stage: stage,
            deployment_terminal_reason: ordinary::DeploymentTerminalReason::ActivationFailed,
            optional_failure_evidence: None,
        })
    }

    /// A failed activation whose evidence says what the detached unit's
    /// journal said of the switch of `closure`.
    fn failed_naming_the_switch_of(closure: &str) -> ordinary::DeploymentTerminal {
        ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
            deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
            deployment_terminal_reason: ordinary::DeploymentTerminalReason::ActivationFailed,
            optional_failure_evidence: Some(ordinary::FailureEvidence {
                optional_failed_command: None,
                failure_detail: ordinary::FailureDetail::new(format!(
                    "activation step failed command={closure}/bin/switch-to-configuration switch exit=4"
                )),
                detail_truncated: false,
            }),
        })
    }

    /// The live generation and GC root a reconciliation of `record` commits
    /// for `closure`, as the owner's `Reconcile` builds them.
    fn reconciled_rows(
        record: &ordinary::DeploymentRecord,
        closure: &str,
    ) -> (ordinary::LiveGeneration, ordinary::GcRoot) {
        let identity = self_switch_identity();
        let closure = ordinary::ClosurePath::from(closure);
        (
            ordinary::LiveGeneration {
                deployment_identifier: record.deployment_identifier.clone(),
                generation_identifier: record.generation_identifier.clone(),
                cluster_name: identity.cluster_name.clone(),
                node_name: identity.node_name.clone(),
                deployment_environment: identity.deployment_environment,
                generation_artifact: identity.generation_artifact,
                activation_effect: identity.activation_effect,
                generation_slot: ordinary::GenerationSlot::Current,
                closure_path: closure.clone(),
                source_revision_record: ordinary::SourceRevisionRecord {
                    source_revision_policy: identity.source_revision_policy,
                    requested_ref: ordinary::FlakeReference::from(""),
                    resolved_ref: ordinary::FlakeReference::from(""),
                    string: REVISION.to_string(),
                },
            },
            ordinary::GcRoot {
                generation_identifier: record.generation_identifier.clone(),
                cluster_name: identity.cluster_name,
                node_name: identity.node_name,
                generation_slot: ordinary::GenerationSlot::Current,
                closure_path: closure,
                optional_pin_label: None,
            },
        )
    }

    fn reconciled(reply: memory::MetaEgress) -> memory::AppliedReconciliation {
        match reply {
            memory::MetaEgress::Reconciled(applied) => applied,
            other => panic!("expected Reconciled, got {other:?}"),
        }
    }

    fn reconcile_rejection(
        reply: memory::MetaEgress,
    ) -> (
        memory::ReconcileRejectionReason,
        Option<memory::NodeObservation>,
    ) {
        match reply {
            memory::MetaEgress::ReconcileRejected(memory::RejectedReconciliation::Marked(
                rejected,
            )) => (
                rejected.reconcile_rejection_reason,
                rejected.optional_node_observation,
            ),
            other => panic!("expected a reconcile rejection, got {other:?}"),
        }
    }

    fn unreadable(reading: &memory::LinkReading) -> bool {
        matches!(reading, memory::LinkReading::Unreadable(_))
    }

    // k5jm: a host ActivateNow that failed late is recorded as what the node
    // runs. The record, its terminal and its markers stay as they were; the
    // prior Current and the BootPending go Recent, live row and root.
    #[tokio::test]
    async fn reconcile_records_the_generation_a_failed_activation_left_running() {
        use ordinary::GenerationSlot as Slot;
        let node = ReconcileNode::new();
        let prior_current = node.prior_generation(Slot::Current, 'b');
        let prior_pending = node.prior_generation(Slot::BootPending, 'c');
        let record = node.failed_activation();
        assert!(matches!(
            &record.optional_deployment_terminal,
            Some(ordinary::DeploymentTerminal::Failed(
                ordinary::DeploymentFailure {
                    deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                    deployment_terminal_reason:
                        ordinary::DeploymentTerminalReason::ActivationFailed,
                    ..
                }
            ))
        ));
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        let embedded = ReconcileNode::item('d', "home-embedded");
        let separate = ReconcileNode::item('f', "home-separate");
        node.requisites(&[&closure, &embedded]);
        let mut request = node.request(&record, &closure);
        request.node_observation_source.home_link_vector = vec![
            memory::HomeLink {
                user_name: ordinary::UserName::from("ada"),
                home_link_path: memory::HomeLinkPath::from(node.link("ada", &embedded)),
            },
            memory::HomeLink {
                user_name: ordinary::UserName::from("bob"),
                home_link_path: memory::HomeLinkPath::from(node.link("bob", &separate)),
            },
        ];
        let before = node
            .store
            .records::<ordinary::DeploymentRecord>()
            .expect("records");

        let reply = node.reconcile(request).await;
        let applied = reconciled(reply.clone());

        assert_eq!(applied.deployment_record, record, "the record as it was");
        assert_eq!(
            applied.state_marker,
            memory::StateMarker::from(node.store.commit_sequence().expect("reconcile commit")),
            "Reconcile names the generation commit, not the failed activation"
        );
        let stored = node
            .store
            .records::<ordinary::DeploymentRecord>()
            .expect("records");
        assert_eq!(stored, before, "no deployment record was written");
        assert_eq!(
            applied.generation.generation_identifier,
            record.generation_identifier
        );
        assert_eq!(applied.generation.closure_path.payload(), &closure);
        assert_eq!(applied.generation.generation_slot, Slot::Current);
        assert_eq!(
            node.slots(&record.generation_identifier),
            Some((Slot::Current, Slot::Current))
        );
        let live = node
            .store
            .records::<ordinary::LiveGeneration>()
            .expect("live rows")
            .into_iter()
            .find(|row| row.generation_identifier == record.generation_identifier)
            .expect("the recorded live row");
        assert_eq!(live.closure_path.payload(), &closure);
        assert_eq!(live.deployment_identifier, record.deployment_identifier);
        let mut demoted = applied.demoted_generation_vector.clone();
        demoted.sort_by_key(|identifier| *identifier.payload());
        assert_eq!(demoted, vec![prior_current.clone(), prior_pending.clone()]);
        assert_eq!(
            node.slots(&prior_current),
            Some((Slot::Recent, Slot::Recent))
        );
        assert_eq!(
            node.slots(&prior_pending),
            Some((Slot::Recent, Slot::Recent))
        );

        let observation = applied.node_observation;
        assert_eq!(observation.running_system, memory::LinkReading::Closure);
        assert_eq!(observation.system_profile, memory::LinkReading::Closure);
        assert_eq!(
            observation.boot_selection.selected_system,
            memory::LinkReading::Closure
        );
        assert_eq!(
            observation.boot_selection.optional_loader_default_entry,
            Some(memory::LoaderDefaultEntry::from("generation-9.conf"))
        );
        assert_eq!(
            observation.boot_selection.optional_firmware_default_entry,
            None
        );
        assert_eq!(
            observation.boot_selection.optional_firmware_one_shot_entry,
            None
        );
        assert_eq!(
            observation.home_observation_vector,
            vec![
                memory::HomeObservation {
                    user_name: ordinary::UserName::from("ada"),
                    home_reading: memory::HomeReading::Embedded(memory::ObservedPath::from(
                        embedded.as_str()
                    )),
                },
                memory::HomeObservation {
                    user_name: ordinary::UserName::from("bob"),
                    home_reading: memory::HomeReading::NotEmbedded(memory::ObservedPath::from(
                        separate.as_str()
                    )),
                },
            ]
        );
        assert_eq!(node.calls(), 1, "one read of the node");
        assert!(reply.raise().is_ok(), "the owner's reply is expressible");
    }

    // k5jm: the next boot takes the one-shot entry, else the firmware
    // default, else loader.conf's. Each entry boots a different system, so
    // the system read says which entry was taken.
    #[tokio::test]
    async fn reconcile_reads_the_boot_selection_one_shot_then_firmware_default_then_loader() {
        let closure = ReconcileNode::item('a', "reconciled");
        let loader_system = ReconcileNode::item('b', "loader-system");
        let default_system = ReconcileNode::item('c', "firmware-default-system");
        let one_shot_system = ReconcileNode::item('d', "one-shot-system");
        let cases: [(&[&str], &str); 4] = [
            (&["one-shot", "default", "loader"], &one_shot_system),
            (&["default", "loader"], &default_system),
            (&["loader"], &loader_system),
            (&["one-shot", "loader"], &one_shot_system),
        ];
        for (present, expected) in cases {
            let node = ReconcileNode::new();
            let record = node.failed_activation();
            node.running_the(&closure);
            node.boot_entry("loader-entry.conf", &loader_system);
            node.loader_default("loader-entry.conf");
            node.boot_entry("firmware-default-entry.conf", &default_system);
            node.boot_entry("one-shot-entry.conf", &one_shot_system);
            if present.contains(&"default") {
                node.firmware_variable(FIRMWARE_DEFAULT, "firmware-default-entry.conf");
            }
            if present.contains(&"one-shot") {
                node.firmware_variable(ONE_SHOT, "one-shot-entry.conf");
            }
            let applied = reconciled(node.reconcile(node.request(&record, &closure)).await);
            let selection = applied.node_observation.boot_selection;
            assert_eq!(
                selection.selected_system,
                memory::LinkReading::Other(memory::ObservedPath::from(expected)),
                "{present:?}"
            );
            assert_eq!(
                selection.optional_loader_default_entry,
                Some(memory::LoaderDefaultEntry::from("loader-entry.conf")),
                "{present:?}"
            );
            assert_eq!(
                selection.optional_firmware_default_entry,
                present
                    .contains(&"default")
                    .then(|| memory::FirmwareDefaultEntry::from("firmware-default-entry.conf")),
                "{present:?}"
            );
            assert_eq!(
                selection.optional_firmware_one_shot_entry,
                present
                    .contains(&"one-shot")
                    .then(|| memory::FirmwareOneShotEntry::from("one-shot-entry.conf")),
                "{present:?}"
            );
        }
    }

    #[tokio::test]
    async fn reconcile_counted_boot_order_reads_the_counter_and_generation_version() {
        let closure = ReconcileNode::item('a', "reconciled");
        let preferred = ReconcileNode::item('b', "preferred");
        let survivor = ReconcileNode::item('c', "generation-10");
        let older = ReconcileNode::item('d', "generation-9");
        let exhausted = ReconcileNode::item('e', "generation-99");
        // The hashes deliberately run in the opposite order to the versions.
        for (suffix, one_shot, firmware_preferred, firmware_default, expected) in [
            ("+2", None, None, Some("nixos-z.conf"), &preferred),
            ("+1-1", None, None, None, &preferred),
            ("", None, None, None, &preferred),
            ("+0-2", None, None, None, &survivor),
            ("+0-2", None, None, Some("nixos-z.conf"), &older),
            ("+0-2", None, None, Some("nixos-expired.conf"), &exhausted),
            ("+2", None, Some("nixos-z.conf"), None, &older),
            ("+2", None, Some("nixos-expired.conf"), None, &preferred),
            (
                "+2",
                Some("nixos-expired.conf"),
                Some("nixos-z.conf"),
                None,
                &exhausted,
            ),
        ] {
            let node = ReconcileNode::new();
            node.running_the(&closure);
            std::fs::write(
                node.root.join("boot/loader.conf"),
                "preferred nixos-stale.conf\npreferred nixos-trial.conf\ndefault nixos-*\n",
            )
            .expect("write counted loader order");
            node.generation_entry(&format!("nixos-trial{suffix}.conf"), &preferred, 11);
            node.generation_entry("nixos-a+1-1.conf", &survivor, 10);
            node.generation_entry("nixos-z.conf", &older, 9);
            node.generation_entry("nixos-expired+0-2.conf", &exhausted, 99);
            for (key, entry) in [
                (ONE_SHOT, one_shot),
                (FIRMWARE_PREFERRED, firmware_preferred),
                (FIRMWARE_DEFAULT, firmware_default),
            ] {
                if let Some(entry) = entry {
                    node.firmware_variable(key, entry);
                }
            }
            let record = node.failed_activation();
            let selected = reconciled(node.reconcile(node.request(&record, &closure)).await)
                .node_observation
                .boot_selection;
            assert_eq!(
                selected.selected_system,
                memory::LinkReading::Other(memory::ObservedPath::from(expected.as_str())),
                "{suffix} {one_shot:?} {firmware_preferred:?} {firmware_default:?}"
            );
            assert_eq!(
                selected.optional_loader_default_entry,
                Some(memory::LoaderDefaultEntry::from("nixos-*"))
            );
        }
    }

    // k5jm: a node that does not run the closure, or whose system profile
    // does not hold it, is reported with what it does hold, and nothing is
    // written.
    #[tokio::test]
    async fn reconcile_refuses_a_node_that_does_not_run_the_closure_and_writes_nothing() {
        let closure = ReconcileNode::item('a', "reconciled");
        let elsewhere = ReconcileNode::item('b', "elsewhere");
        for (running, profile) in [
            (&elsewhere, &closure),
            (&closure, &elsewhere),
            (&elsewhere, &elsewhere),
        ] {
            let node = ReconcileNode::new();
            node.prior_generation(ordinary::GenerationSlot::Current, 'c');
            let record = node.failed_activation();
            node.running_the(&closure);
            node.link("running", running);
            node.link("profile", profile);
            let before = node.written();
            let (reason, observation) =
                reconcile_rejection(node.reconcile(node.request(&record, &closure)).await);
            assert_eq!(reason, memory::ReconcileRejectionReason::ClosureNotLive);
            let observation = observation.expect("the observation the refusal rests on");
            let reading = |link: &String| {
                if *link == closure {
                    memory::LinkReading::Closure
                } else {
                    memory::LinkReading::Other(memory::ObservedPath::from(link.as_str()))
                }
            };
            assert_eq!(observation.running_system, reading(running));
            assert_eq!(observation.system_profile, reading(profile));
            assert_eq!(node.written(), before, "nothing was written");
            assert_eq!(node.calls(), 1);
        }
    }

    // k5jm: a deployment reconciled once has its generation Current with the
    // closure, and a second Reconcile of it is the same answer with nothing to
    // demote: it writes nothing.
    #[tokio::test]
    async fn a_second_reconcile_of_the_same_deployment_demotes_nothing_and_writes_nothing() {
        let node = ReconcileNode::new();
        let record = node.failed_activation();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        reconciled(node.reconcile(node.request(&record, &closure)).await);
        let after_first = node.written();
        let again = reconciled(node.reconcile(node.request(&record, &closure)).await);
        assert_eq!(again.demoted_generation_vector, Vec::new());
        assert_eq!(node.written(), after_first);
        assert_eq!(node.calls(), 2, "the second request read the node again");
    }

    // k5jm: a deployment whose generation is recorded otherwise than as the
    // Current generation of the closure is refused before the node is read.
    #[tokio::test]
    async fn reconcile_refuses_a_deployment_whose_generation_is_recorded_otherwise() {
        use ordinary::GenerationSlot as Slot;
        let closure = ReconcileNode::item('a', "reconciled");
        let other = ReconcileNode::item('b', "other");
        for (case, slot, recorded_closure) in [
            ("recorded BootPending", Slot::BootPending, &closure),
            ("recorded Recent", Slot::Recent, &closure),
            ("recorded Current of another closure", Slot::Current, &other),
        ] {
            let node = ReconcileNode::new();
            let record = node.failed_activation();
            node.running_the(&closure);
            let (mut generation, mut root) = reconciled_rows(&record, recorded_closure);
            generation.generation_slot = slot;
            root.generation_slot = slot;
            node.store
                .append_live_generation(generation)
                .expect("seed the live row");
            node.store.append_gc_root(root).expect("seed the root");
            let before = node.written();
            let (reason, observation) =
                reconcile_rejection(node.reconcile(node.request(&record, &closure)).await);
            assert_eq!(
                reason,
                memory::ReconcileRejectionReason::GenerationRecorded,
                "{case}"
            );
            assert_eq!(observation, None, "{case}");
            assert_eq!(node.written(), before, "{case}");
            assert_eq!(node.calls(), 0, "{case}");
        }
    }

    // k5jm: a job that holds the node may be changing it: its generation is
    // not recorded until it ends. A holder that does not activate (a later
    // Realize) is a job in flight; one that activates is a later deployment.
    #[tokio::test]
    async fn reconcile_is_refused_while_a_job_holds_the_node() {
        let node = ReconcileNode::new();
        let record = node.failed_activation();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        let holding = admit(
            &node.store,
            host_submission_for(ordinary::HostDeployAction::Realize),
        )
        .expect("a later Realize is admitted");
        assert!(!node.store.deploy_jobs().expect("jobs").is_empty());
        let before = node.written();
        let (reason, observation) =
            reconcile_rejection(node.reconcile(node.request(&record, &closure)).await);
        assert_eq!(reason, memory::ReconcileRejectionReason::DeploymentInFlight);
        assert_eq!(observation, None);
        assert_eq!(node.written(), before);
        assert_eq!(node.calls(), 0);
        // The holder's own record is no failed activation to reconcile.
        let (reason, _) =
            reconcile_rejection(node.reconcile(node.request(&holding, &closure)).await);
        assert_eq!(reason, memory::ReconcileRejectionReason::NotLiveActivation);
    }

    // qlo8: a later deployment of the node that activates, in flight or ended,
    // may have changed the node: it is refused before any read.
    #[tokio::test]
    async fn reconcile_is_refused_before_any_read_when_a_later_deployment_activates() {
        for ended in [false, true] {
            let node = ReconcileNode::new();
            let record = node.failed_activation();
            let closure = ReconcileNode::item('a', "reconciled");
            node.running_the(&closure);
            if ended {
                node.failed_activation();
            } else {
                admit(
                    &node.store,
                    host_submission_for(ordinary::HostDeployAction::ActivateNow),
                )
                .expect("a later activation is admitted");
            }
            let before = node.written();
            let (reason, observation) =
                reconcile_rejection(node.reconcile(node.request(&record, &closure)).await);
            assert_eq!(
                reason,
                memory::ReconcileRejectionReason::DeploymentSuperseded,
                "ended: {ended}"
            );
            assert_eq!(observation, None, "ended: {ended}");
            assert_eq!(node.written(), before, "ended: {ended}");
            assert_eq!(node.calls(), 0, "no read was made, ended: {ended}");
        }
    }

    // qlo8: a deployment of the node admitted while the node was read may have
    // changed it and ended already, holding no job by the commit: the write
    // gate refuses the reconciliation from the store, and writes nothing. A
    // later deployment that does not activate does not.
    #[test]
    fn a_reconciliation_is_refused_by_the_store_when_a_later_activating_deployment_ended() {
        let closure = ReconcileNode::item('a', "reconciled");
        let node = ReconcileNode::new();
        let record = node.failed_activation();
        let later = node.failed_activation();
        assert!(later.deployment_identifier.payload() > record.deployment_identifier.payload());
        assert!(node.store.deploy_jobs().expect("jobs").is_empty());
        let (generation, root) = reconciled_rows(&record, &closure);
        let before = node.written();
        assert_eq!(
            node.store
                .record_reconciliation(generation, root, crate::NextBoot::TheClosure)
                .expect("the gated check"),
            crate::ReconciliationCommit::DeploymentSuperseded
        );
        assert_eq!(node.written(), before);

        let node = ReconcileNode::new();
        let record = node.failed_activation();
        let mut identity = self_switch_identity();
        identity.requested_deployment_action =
            ordinary::RequestedDeploymentAction::Host(ordinary::HostDeployAction::Realize);
        let later = node.ended(identity, ordinary::DeploymentTerminal::Succeeded);
        assert!(later.deployment_identifier.payload() > record.deployment_identifier.payload());
        let (generation, root) = reconciled_rows(&record, &closure);
        assert!(matches!(
            node.store
                .record_reconciliation(generation, root, crate::NextBoot::TheClosure)
                .expect("the gated commit"),
            crate::ReconciliationCommit::Recorded(_)
        ));
    }

    // k5jm: a node that cannot be reached is not a node that runs something
    // else: every reading says unreadable, and nothing is written.
    #[tokio::test]
    async fn reconcile_reports_an_unreachable_node_with_every_reading_unreadable() {
        let node = ReconcileNode::new();
        let record = node.failed_activation();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        node.unreachable();
        let mut request = node.request(&record, &closure);
        request.node_observation_source.home_link_vector = vec![memory::HomeLink {
            user_name: ordinary::UserName::from("ada"),
            home_link_path: memory::HomeLinkPath::from(node.link("ada", &closure)),
        }];
        let before = node.written();
        let (reason, observation) = reconcile_rejection(node.reconcile(request).await);
        assert_eq!(reason, memory::ReconcileRejectionReason::NodeUnreadable);
        let observation = observation.expect("the readings of the unreached node");
        assert!(unreadable(&observation.running_system));
        assert!(unreadable(&observation.system_profile));
        assert!(unreadable(&observation.boot_selection.selected_system));
        assert_eq!(
            observation.boot_selection.optional_loader_default_entry,
            None
        );
        assert_eq!(
            observation.boot_selection.optional_firmware_default_entry,
            None
        );
        assert_eq!(
            observation.boot_selection.optional_firmware_one_shot_entry,
            None
        );
        assert_eq!(observation.home_observation_vector.len(), 1);
        assert!(matches!(
            observation.home_observation_vector[0].home_reading,
            memory::HomeReading::Unreadable(_)
        ));
        assert_eq!(node.written(), before);
        assert_eq!(node.calls(), 1);
    }

    // k5jm: places that cannot be read as given, and a closure that is not a
    // store-item root, are refused before the node is reached.
    #[tokio::test]
    async fn reconcile_refuses_an_observation_source_it_cannot_read_as_given() {
        let closure = ReconcileNode::item('a', "reconciled");
        let place = |text: &str| text.to_string();
        // Each case is a node of its own, whose failed receipt names the
        // closure the request asks about, so that the closure is bound to the
        // deployment and only the place or the shape of the closure is wrong.
        let cases: Vec<(&str, Option<String>, RequestChange)> = vec![
            (
                "relative running link",
                None,
                Box::new(|request| {
                    request.node_observation_source.running_system_link =
                        memory::RunningSystemLink::from("links/running");
                }),
            ),
            (
                "relative system profile",
                None,
                Box::new(|request| {
                    request.node_observation_source.system_profile_link =
                        memory::SystemProfileLink::from("links/profile");
                }),
            ),
            (
                "parent step in the boot directory",
                None,
                Box::new(move |request| {
                    request.node_observation_source.boot_loader_directory =
                        memory::BootLoaderDirectory::from(place("/boot/../etc"));
                }),
            ),
            (
                "control character in the firmware directory",
                None,
                Box::new(|request| {
                    request.node_observation_source.firmware_variable_directory =
                        memory::FirmwareVariableDirectory::from("/efivars\n/x");
                }),
            ),
            (
                "relative Home link",
                None,
                Box::new(|request| {
                    request.node_observation_source.home_link_vector = vec![memory::HomeLink {
                        user_name: ordinary::UserName::from("ada"),
                        home_link_path: memory::HomeLinkPath::from("home/ada"),
                    }];
                }),
            ),
            (
                "closure that is a directory, not a store item",
                Some("/tmp/reconciled".to_string()),
                Box::new(|request| {
                    request.closure_path = ordinary::ClosurePath::from("/tmp/reconciled");
                }),
            ),
            (
                "closure that is a store path below an item",
                Some(format!("{}/bin", ReconcileNode::item('a', "reconciled"))),
                Box::new(|request| {
                    request.closure_path = ordinary::ClosurePath::from(format!(
                        "{}/bin",
                        ReconcileNode::item('a', "reconciled")
                    ));
                }),
            ),
            (
                "transport that is no route",
                None,
                Box::new(|request| {
                    request.deployment_transport.nix_store_uri =
                        memory::NixStoreUri::from("http://fixture-copy.invalid");
                }),
            ),
        ];
        for (case, named, change) in cases {
            let node = ReconcileNode::new();
            let named = named.unwrap_or_else(|| closure.clone());
            let record = node.failed_activation_naming(&named);
            node.running_the(&closure);
            let before = node.written();
            let mut request = node.request(&record, &closure);
            change(&mut request);
            let (reason, observation) = reconcile_rejection(node.reconcile(request).await);
            assert_eq!(
                reason,
                memory::ReconcileRejectionReason::ObservationSourceInvalid,
                "{case}"
            );
            assert_eq!(observation, None, "{case}");
            assert_eq!(node.written(), before, "{case}");
            assert_eq!(node.calls(), 0, "{case}");
        }
    }

    // k5jm: only a host ActivateNow that failed at its activation has a
    // generation to reconcile.
    #[tokio::test]
    async fn reconcile_refuses_a_deployment_that_is_not_a_failed_live_activation() {
        let node = ReconcileNode::new();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        let identity_of = |action: ordinary::HostDeployAction,
                           effect: ordinary::ActivationEffect| {
            let mut identity = self_switch_identity();
            identity.requested_deployment_action =
                ordinary::RequestedDeploymentAction::Host(action);
            identity.activation_effect = effect;
            identity
        };
        let active = ordinary::DeploymentFailureStage::Activate;
        let records = [
            (
                "a succeeded boot profile",
                node.ended(
                    identity_of(
                        ordinary::HostDeployAction::SetBootProfile,
                        ordinary::ActivationEffect::BootProfile,
                    ),
                    ordinary::DeploymentTerminal::Succeeded,
                ),
            ),
            (
                "failed at Build",
                node.ended(
                    self_switch_identity(),
                    failed_at(ordinary::DeploymentFailureStage::Build),
                ),
            ),
            (
                "failed at CopyClosure",
                node.ended(
                    self_switch_identity(),
                    failed_at(ordinary::DeploymentFailureStage::CopyClosure),
                ),
            ),
            (
                "a test activation",
                node.ended(
                    identity_of(
                        ordinary::HostDeployAction::TestActivation,
                        ordinary::ActivationEffect::TestActivation,
                    ),
                    failed_at(active),
                ),
            ),
            (
                "a boot profile",
                node.ended(
                    identity_of(
                        ordinary::HostDeployAction::SetBootProfile,
                        ordinary::ActivationEffect::BootProfile,
                    ),
                    failed_at(active),
                ),
            ),
            (
                "an ActivateNow whose effect is not live",
                node.ended(
                    identity_of(
                        ordinary::HostDeployAction::ActivateNow,
                        ordinary::ActivationEffect::TestActivation,
                    ),
                    failed_at(active),
                ),
            ),
        ];
        let before = node.written();
        for (case, record) in &records {
            let (reason, observation) =
                reconcile_rejection(node.reconcile(node.request(record, &closure)).await);
            assert_eq!(
                reason,
                memory::ReconcileRejectionReason::NotLiveActivation,
                "{case}"
            );
            assert_eq!(observation, None, "{case}");
        }
        assert_eq!(node.written(), before);
        assert_eq!(node.calls(), 0);
    }

    // k5jm: the answer names which of its words was wrong: an unknown node,
    // an unknown deployment, or a deployment of another node.
    #[tokio::test]
    async fn reconcile_names_an_unknown_node_an_unknown_deployment_and_a_node_mismatch() {
        let node = ReconcileNode::new();
        let record = node.failed_activation();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        let elsewhere = admit_on(
            &node.store,
            host_submission_for(ordinary::HostDeployAction::ActivateNow),
            ordinary::NodeName::from("fixture-neighbour"),
        )
        .expect("a deployment of another node");
        node.store
            .terminalize_deployment(
                *elsewhere.deployment_identifier.payload(),
                failed_at(ordinary::DeploymentFailureStage::Activate),
            )
            .expect("end the neighbour's deployment");

        let mut unknown_node = node.request(&record, &closure);
        unknown_node.node_name = ordinary::NodeName::from("fixture-nowhere");
        let mut unknown_cluster = node.request(&record, &closure);
        unknown_cluster.cluster_name = ordinary::ClusterName::from("fixture-other-cluster");
        let mut unknown_deployment = node.request(&record, &closure);
        unknown_deployment.deployment_identifier = ordinary::DeploymentIdentifier::new(9_999);
        let mut mismatch = node.request(&record, &closure);
        mismatch.node_name = ordinary::NodeName::from("fixture-neighbour");
        let mut mismatch_the_other_way = node.request(&elsewhere, &closure);
        mismatch_the_other_way.node_name = daemon_host();

        let before = node.written();
        for (case, request, expected) in [
            (
                "unknown node",
                unknown_node,
                memory::ReconcileRejectionReason::NodeUnknown,
            ),
            (
                "unknown cluster",
                unknown_cluster,
                memory::ReconcileRejectionReason::NodeUnknown,
            ),
            (
                "unknown deployment",
                unknown_deployment,
                memory::ReconcileRejectionReason::DeploymentUnknown,
            ),
            (
                "node mismatch",
                mismatch,
                memory::ReconcileRejectionReason::NodeMismatch,
            ),
            (
                "node mismatch, the other way",
                mismatch_the_other_way,
                memory::ReconcileRejectionReason::NodeMismatch,
            ),
        ] {
            let (reason, observation) = reconcile_rejection(node.reconcile(request).await);
            assert_eq!(reason, expected, "{case}");
            assert_eq!(observation, None, "{case}");
        }
        assert_eq!(node.written(), before);
        assert_eq!(node.calls(), 0);
    }

    // The closure a reconciliation takes is the deployment's by Lojix's own
    // record: the failed receipt names that closure's switch, or the
    // deployment's recorded generation is it. Anything else is refused before
    // the node is read.
    #[tokio::test]
    async fn reconcile_refuses_a_closure_that_the_deployments_records_do_not_bind() {
        let closure = ReconcileNode::item('a', "reconciled");
        let other = ReconcileNode::item('b', "other");
        let node = ReconcileNode::new();
        node.running_the(&closure);
        let cases = [
            (
                "a receipt that names another closure's switch",
                node.failed_activation_naming(&other),
            ),
            (
                "a receipt that names this closure's boot, not its switch",
                node.ended(
                    self_switch_identity(),
                    ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
                        deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                        deployment_terminal_reason:
                            ordinary::DeploymentTerminalReason::ActivationFailed,
                        optional_failure_evidence: Some(ordinary::FailureEvidence {
                            optional_failed_command: None,
                            failure_detail: ordinary::FailureDetail::new(format!(
                                "activation step failed command={closure}/bin/switch-to-configuration boot exit=4"
                            )),
                            detail_truncated: false,
                        }),
                    }),
                ),
            ),
            (
                "a receipt with no evidence",
                node.ended(
                    self_switch_identity(),
                    failed_at(ordinary::DeploymentFailureStage::Activate),
                ),
            ),
            (
                "a succeeded deployment with no recorded generation",
                node.ended(
                    self_switch_identity(),
                    ordinary::DeploymentTerminal::Succeeded,
                ),
            ),
        ];
        let before = node.written();
        for (case, record) in &cases {
            let (reason, observation) =
                reconcile_rejection(node.reconcile(node.request(record, &closure)).await);
            assert_eq!(
                reason,
                memory::ReconcileRejectionReason::ClosureUnbound,
                "{case}"
            );
            assert_eq!(observation, None, "{case}");
        }
        assert_eq!(node.written(), before, "nothing was written");
        assert_eq!(node.calls(), 0, "no read of the node was made");
    }

    // The receipt's failed command, when the failure came from a command,
    // names the switch as its argument.
    #[tokio::test]
    async fn reconcile_takes_a_closure_a_failed_commands_argument_names() {
        let node = ReconcileNode::new();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        let record = node.ended(
            self_switch_identity(),
            ordinary::DeploymentTerminal::Failed(ordinary::DeploymentFailure {
                deployment_failure_stage: ordinary::DeploymentFailureStage::Activate,
                deployment_terminal_reason: ordinary::DeploymentTerminalReason::ActivationFailed,
                optional_failure_evidence: Some(ordinary::FailureEvidence {
                    optional_failed_command: Some(ordinary::FailedCommand {
                        command_program: ordinary::CommandProgram::from("ssh"),
                        command_argument_vector: vec![ordinary::CommandArgument::from(format!(
                            "nix-env --set {closure} && {closure}/bin/switch-to-configuration switch"
                        ))],
                        optional_exit_code: Some(ordinary::ExitCode::new(4)),
                    }),
                    failure_detail: ordinary::FailureDetail::new("the activation failed".to_string()),
                    detail_truncated: false,
                }),
            }),
        );
        reconciled(node.reconcile(node.request(&record, &closure)).await);
        assert_eq!(
            node.slots(&record.generation_identifier),
            Some((
                ordinary::GenerationSlot::Current,
                ordinary::GenerationSlot::Current
            ))
        );
    }

    /// A node whose Current generation is the reconciled closure of a
    /// succeeded `ActivateNow`, recorded as an end the start found, with an
    /// older BootPending still waiting.
    struct SucceededActivation {
        node: ReconcileNode,
        record: ordinary::DeploymentRecord,
        pending: ordinary::GenerationIdentifier,
        closure: String,
    }

    impl SucceededActivation {
        fn new() -> Self {
            let node = ReconcileNode::new();
            let pending = node.prior_generation(ordinary::GenerationSlot::BootPending, 'c');
            let record = node.ended(
                self_switch_identity(),
                ordinary::DeploymentTerminal::Succeeded,
            );
            let closure = ReconcileNode::item('a', "reconciled");
            let (generation, root) = reconciled_rows(&record, &closure);
            node.store
                .record_activation(generation, root, ActivationWitness::Found)
                .expect("record the generation the start found");
            node.running_the(&closure);
            Self {
                node,
                record,
                pending,
                closure,
            }
        }
    }

    // A succeeded ActivateNow whose generation is already Current is
    // reconciled for what the boot loader starts: the closure ends the
    // BootPendings staged before it, and adds no row.
    #[tokio::test]
    async fn reconcile_of_a_succeeded_activation_demotes_the_older_boot_pending_when_the_closure_boots_next()
     {
        use ordinary::GenerationSlot as Slot;
        let SucceededActivation {
            node,
            record,
            pending,
            closure,
        } = SucceededActivation::new();
        assert_eq!(
            node.slots(&pending),
            Some((Slot::BootPending, Slot::BootPending))
        );
        let rows = node
            .store
            .records::<ordinary::LiveGeneration>()
            .expect("live rows")
            .len();
        let applied = reconciled(node.reconcile(node.request(&record, &closure)).await);
        assert_eq!(applied.demoted_generation_vector, vec![pending.clone()]);
        assert_eq!(applied.generation.generation_slot, Slot::Current);
        assert_eq!(
            applied.node_observation.boot_selection.selected_system,
            memory::LinkReading::Closure
        );
        assert_eq!(node.slots(&pending), Some((Slot::Recent, Slot::Recent)));
        assert_eq!(
            node.slots(&record.generation_identifier),
            Some((Slot::Current, Slot::Current))
        );
        assert_eq!(
            node.store
                .records::<ordinary::LiveGeneration>()
                .expect("live rows")
                .len(),
            rows,
            "no row was added"
        );
    }

    // A boot loader that starts another system leaves the BootPending
    // waiting, and the reconciliation of a recorded generation writes nothing.
    #[tokio::test]
    async fn reconcile_of_a_succeeded_activation_demotes_nothing_when_the_boot_entry_starts_another_system()
     {
        use ordinary::GenerationSlot as Slot;
        let SucceededActivation {
            node,
            record,
            pending,
            closure,
        } = SucceededActivation::new();
        let elsewhere = ReconcileNode::item('b', "elsewhere");
        node.boot_entry("generation-9.conf", &elsewhere);
        let before = node.written();
        let applied = reconciled(node.reconcile(node.request(&record, &closure)).await);
        assert_eq!(applied.demoted_generation_vector, Vec::new());
        assert_eq!(
            applied.node_observation.boot_selection.selected_system,
            memory::LinkReading::Other(memory::ObservedPath::from(elsewhere.as_str()))
        );
        assert_eq!(
            node.slots(&pending),
            Some((Slot::BootPending, Slot::BootPending))
        );
        assert_eq!(node.written(), before, "nothing was written");
    }

    // A node's report whose lines cannot be told apart from a value that held
    // a line break or a tab is no reading at all: every reading is
    // unreadable, the answer is NodeUnreadable, and nothing is written.
    #[tokio::test]
    async fn reconcile_reports_a_malformed_node_report_as_unreadable_and_writes_nothing() {
        let closure = ReconcileNode::item('a', "reconciled");
        let elsewhere = format!("/nix/store/{}-else\twhere", "b".repeat(32));
        let cases: [(&str, NodeChange); 2] = [
            (
                "a firmware entry name that holds a second PROFILE line",
                Box::new(|node| {
                    node.firmware_variable(FIRMWARE_DEFAULT, "entry\nPROFILE\t/elsewhere");
                }),
            ),
            (
                "a RUNNING value that holds a tab",
                Box::new(move |node| {
                    node.link("running", &elsewhere);
                }),
            ),
        ];
        for (case, malform) in cases {
            let node = ReconcileNode::new();
            node.prior_generation(ordinary::GenerationSlot::Current, 'c');
            let record = node.failed_activation();
            node.running_the(&closure);
            malform(&node);
            let before = node.written();
            let (reason, observation) =
                reconcile_rejection(node.reconcile(node.request(&record, &closure)).await);
            assert_eq!(
                reason,
                memory::ReconcileRejectionReason::NodeUnreadable,
                "{case}"
            );
            let observation = observation.expect("the readings of the malformed report");
            for reading in [
                &observation.running_system,
                &observation.system_profile,
                &observation.boot_selection.selected_system,
            ] {
                let memory::LinkReading::Unreadable(failure) = reading else {
                    panic!("{case}: expected unreadable, got {reading:?}");
                };
                assert!(
                    failure
                        .payload()
                        .starts_with("the node's report is malformed at the line: "),
                    "{case}: {failure:?}"
                );
            }
            assert_eq!(node.written(), before, "{case}: nothing was written");
            assert_eq!(node.calls(), 1, "{case}");
        }
    }

    /// A node whose Current generation is the reconciled closure of a failed
    /// activation, an older BootPending waiting, and `arrange` applied to what
    /// the node was left with. The reply is a Reconciled one: the boot
    /// selection did not confirm the closure, so nothing was demoted but the
    /// Current.
    async fn reconcile_leaving_the_boot_pending_when(
        case: &str,
        arrange: impl Fn(&ReconcileNode, &str),
    ) {
        use ordinary::GenerationSlot as Slot;
        let node = ReconcileNode::new();
        let pending = node.prior_generation(Slot::BootPending, 'c');
        let record = node.failed_activation();
        let closure = ReconcileNode::item('a', "reconciled");
        node.running_the(&closure);
        arrange(&node, &closure);
        let applied = reconciled(node.reconcile(node.request(&record, &closure)).await);
        let selection = applied.node_observation.boot_selection;
        assert!(
            unreadable(&selection.selected_system),
            "{case}: {selection:?}"
        );
        assert_eq!(applied.demoted_generation_vector, Vec::new(), "{case}");
        assert_eq!(
            node.slots(&pending),
            Some((Slot::BootPending, Slot::BootPending)),
            "{case}"
        );
        assert_eq!(
            node.slots(&record.generation_identifier),
            Some((Slot::Current, Slot::Current)),
            "{case}"
        );
    }

    // An entry's `init=` is a system's `init`: one that does not end in
    // `/init` names no system, and the selection is unreadable, never the
    // closure.
    #[tokio::test]
    async fn reconcile_reads_an_entry_whose_init_is_no_system_init_as_unreadable() {
        for init in [
            "{closure}",
            "{closure}/initrd",
            "{closure}/bin/switch",
            "/init-not",
        ] {
            reconcile_leaving_the_boot_pending_when(init, |node, closure| {
                std::fs::write(
                    node.root.join("boot/entries/generation-9.conf"),
                    format!(
                        "title fixture\noptions init={} loglevel=4\n",
                        init.replace("{closure}", closure)
                    ),
                )
                .expect("write the boot entry");
            })
            .await;
        }
    }

    // Firmware variables that are not visible, no LoaderInfo among them, are
    // not unset ones: the one-shot may be armed where the read cannot see it.
    #[tokio::test]
    async fn reconcile_reads_the_selection_as_unreadable_where_no_loader_info_is_visible() {
        reconcile_leaving_the_boot_pending_when("no LoaderInfo", |node, _| {
            std::fs::remove_file(
                node.root
                    .join("efivars")
                    .join("LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f"),
            )
            .expect("hide the boot loader's variables");
        })
        .await;
    }

    // systemd-boot takes loader.conf's last `default`: an earlier one that
    // starts the closure does not confirm the next boot.
    #[tokio::test]
    async fn reconcile_takes_the_last_loader_default_as_systemd_boot_does() {
        use ordinary::GenerationSlot as Slot;
        let node = ReconcileNode::new();
        let pending = node.prior_generation(Slot::BootPending, 'c');
        let record = node.failed_activation();
        let closure = ReconcileNode::item('a', "reconciled");
        let staged = ReconcileNode::item('c', "staged");
        node.running_the(&closure);
        node.boot_entry("generation-8.conf", &staged);
        std::fs::write(
            node.root.join("boot/loader.conf"),
            "default generation-9.conf\ntimeout 3\ndefault generation-8.conf\n",
        )
        .expect("write loader.conf");
        let applied = reconciled(node.reconcile(node.request(&record, &closure)).await);
        let selection = applied.node_observation.boot_selection;
        assert_eq!(
            selection.optional_loader_default_entry,
            Some(memory::LoaderDefaultEntry::from("generation-8.conf"))
        );
        assert_eq!(
            selection.selected_system,
            memory::LinkReading::Other(memory::ObservedPath::from(staged.as_str()))
        );
        assert_eq!(applied.demoted_generation_vector, Vec::new());
        assert_eq!(
            node.slots(&pending),
            Some((Slot::BootPending, Slot::BootPending))
        );
    }

    // A firmware variable that cannot be read is an entry that cannot be
    // known, never a fall-through to loader.conf's default, even when that
    // default starts the closure.
    #[tokio::test]
    async fn reconcile_reads_the_selection_as_unreadable_when_a_firmware_variable_cannot_be_read() {
        for variable in [ONE_SHOT, FIRMWARE_DEFAULT, FIRMWARE_PREFERRED] {
            reconcile_leaving_the_boot_pending_when(variable, |node, _| {
                // A directory is there, and cannot be read as a file.
                std::fs::create_dir(node.root.join("efivars").join(variable))
                    .expect("make the variable unreadable");
            })
            .await;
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
    use super::ServiceManagerNotifying as _;
    use crate::ingress::{ReadinessEndpoint, ReadinessSocketName, ReadinessSocketPath};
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
        ReadinessEndpoint::UnixPath(ReadinessSocketPath(path.display().to_string()))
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
        ReadinessEndpoint::Abstract(ReadinessSocketName(name))
            .ready()
            .expect("send readiness");
        assert_eq!(received(&socket), b"READY=1");
    }

    #[test]
    fn a_notice_to_no_socket_reports_its_failure() {
        let directory = tempfile::tempdir().expect("notify directory");
        assert!(
            ReadinessEndpoint::UnixPath(ReadinessSocketPath(
                directory.path().join("absent").display().to_string()
            ))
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
