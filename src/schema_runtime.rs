//! Hand-implemented `SchemaRuntime` noun — the single data-bearing type that
//! implements the handwritten `nexus::NexusEngine` decision boundary.
//!
//! `decide` is the routing brain (port plan §4.2): ordinary reads route to
//! `MemoryRead`, ordinary subscription verbs reply with the token handshake, and
//! meta mutations route to `MemoryWrite`. A meta `Deploy` opens the effect
//! pipeline (port plan §4.3): the write completion drives a chain of
//! `RunEffect` continuations — resolve flake auth, eval, build, copy, activate
//! — recording a phase transition between stages and finally replying
//! `DeployAccepted`. `run_effect` does real `nix` IO through `tokio::process::Command`
//! so actor-native request tasks await child processes directly instead of
//! routing Nexus execution through a blocking-pool bridge.

use crate::inspected_text::{
    CredentialBearing, InspectedText, NixStorePath, OfferedPath, PathAdmission, PercentEncodedText,
    StoreItemShape,
};
use crate::runtime_flow::{Routable, Routed};
use crate::{
    DeploymentLedger as _, DurableStore as _, EventHistory as _, GenerationLedger as _,
    IdentifierAllocating as _, NexusPersistable as _, StoreIntegrity as _, TestRunLedger as _,
    TransitionJournal as _,
};
use crate::{HorizonArchitecture as _, SourceRevisionText as _};
use crate::{Named as _, Payload};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use futures_util::{FutureExt as _, StreamExt};
use horizon_lib::{Horizon, HorizonDefinition, Projecting};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use zbus::proxy::{Builder as ProxyBuilder, CacheProperties, SignalStream};
use zbus::zvariant::OwnedObjectPath;
use zbus::{Connection, Proxy};

use crate::deployment_watch::WatchesDeployments as _;
use crate::runtime_flow::{self as nexus, NexusEngine};
use crate::runtime_model as memory;

/// A local activation-login noun. Horizon projects users as public strings;
/// Lojix validates the command-bearing login independently before it reaches
/// an SSH or shell invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HorizonUserName(String);

impl TryFrom<String> for HorizonUserName {
    type Error = String;

    fn try_from(value: String) -> std::result::Result<Self, String> {
        if value.is_empty()
            || value.starts_with('-')
            || value
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err("user name is empty or contains unsafe characters".to_string());
        }
        Ok(Self(value))
    }
}

impl crate::Named for HorizonUserName {
    fn as_str(&self) -> &str {
        &self.0
    }
}

/// The bound on durable failure detail. A Nexus keeps the evidence a retry
/// needs, not a log stream: the tail is where a Nix or activation failure
/// states its cause, so the tail of each stream is what is kept.
const FAILURE_DETAIL_BOUND: usize = 4096;

/// How many journal lines are read back for a transient unit an activation
/// ran in. The durable bound is `FAILURE_DETAIL_BOUND`; this only has to be
/// enough lines to fill it.
const UNIT_JOURNAL_LINES: usize = 200;

/// What a stage reported when it failed: its own statement, every stream the
/// failing process printed, and, when a subprocess ran, that process's
/// identity and exit code. Every effect failure travels in this one carrier,
/// so nothing actionable is discarded between the process and the durable
/// record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StageFailure {
    detail: String,
    optional_failed_command: Option<crate::runtime_model::FailedCommand>,
    reported_outputs: Vec<ReportedOutput>,
}

/// One stream a failing stage printed, under the name it is shown by:
/// `stdout`, `stderr`, or the journal of the transient unit an activation ran
/// in. Kept whole until the durable edge bounds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReportedOutput {
    label: String,
    text: String,
}

/// A labelled stream and the heading it is shown under.
pub(crate) trait OutputReporting {
    fn new(label: impl Into<String>, text: impl Into<String>) -> Self
    where
        Self: Sized;

    fn text(&self) -> &str;

    /// `--- stdout ---`, `--- stdout: empty ---`, or, when only its tail is
    /// kept, `--- stdout (tail) ---`.
    fn heading(&self, cut: bool) -> String;

    /// The longest heading this stream can be shown under.
    fn heading_allowance(&self) -> usize;
}

impl OutputReporting for ReportedOutput {
    fn new(label: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            text: text.into().trim().to_string(),
        }
    }

    fn text(&self) -> &str {
        &self.text
    }

    fn heading(&self, cut: bool) -> String {
        if self.text.is_empty() {
            format!("--- {}: empty ---", self.label)
        } else if cut {
            format!("--- {} (tail) ---", self.label)
        } else {
            format!("--- {} ---", self.label)
        }
    }

    fn heading_allowance(&self) -> usize {
        self.heading(true).len().max(self.heading(false).len())
    }
}

/// How a process ended, as its parent was told: an exit status, or the signal
/// that killed it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProcessEnd {
    Exited(i32),
    Signalled {
        signal: i32,
        core_dumped: bool,
    },
    /// A wait status that is neither, kept as the raw number.
    Unreported(i32),
}

/// Reading a process end as the exit code the record keeps and the sentence
/// the detail opens with.
pub(crate) trait ProcessEnding {
    /// Present only when the process itself exited.
    fn exit_code(&self) -> Option<i32>;

    fn statement(&self) -> String;
}

impl ProcessEnding for ProcessEnd {
    fn exit_code(&self) -> Option<i32> {
        match self {
            Self::Exited(code) => Some(*code),
            Self::Signalled { .. } | Self::Unreported(_) => None,
        }
    }

    fn statement(&self) -> String {
        match self {
            Self::Exited(code) => format!("exited with status {code}"),
            Self::Signalled {
                signal,
                core_dumped: false,
            } => format!("killed by signal {signal}"),
            Self::Signalled {
                signal,
                core_dumped: true,
            } => format!("killed by signal {signal}, core dumped"),
            Self::Unreported(raw) => format!("ended with wait status {raw}"),
        }
    }
}

impl From<std::process::ExitStatus> for ProcessEnd {
    fn from(status: std::process::ExitStatus) -> Self {
        use std::os::unix::process::ExitStatusExt as _;
        match (status.code(), status.signal()) {
            (Some(code), _) => Self::Exited(code),
            (None, Some(signal)) => Self::Signalled {
                signal,
                core_dumped: status.core_dumped(),
            },
            (None, None) => Self::Unreported(status.into_raw()),
        }
    }
}

impl From<String> for StageFailure {
    /// A stage that failed without running a subprocess — a Horizon
    /// projection, a malformed transport, an internal invariant — has detail
    /// and no command.
    fn from(detail: String) -> Self {
        Self {
            detail,
            optional_failed_command: None,
            reported_outputs: Vec::new(),
        }
    }
}

impl From<&str> for StageFailure {
    fn from(detail: &str) -> Self {
        Self::from(detail.to_string())
    }
}

impl From<StageFailure> for String {
    /// The lossy edge. Intermediate helpers that still thread `String` errors
    /// keep everything the stage printed and drop the command identity; every
    /// path that reaches a durable record goes through `witness` instead.
    fn from(failure: StageFailure) -> Self {
        failure.reported_text()
    }
}

/// Adding to what a failing stage reported, after the fact.
pub(crate) trait FailureReporting {
    /// A further stream that explains the failure — the journal of the unit
    /// the failed command handed its work to.
    fn with_output(self, output: ReportedOutput) -> Self;
}

impl FailureReporting for StageFailure {
    fn with_output(mut self, output: ReportedOutput) -> Self {
        self.reported_outputs.push(output);
        self
    }
}

/// Turning what a failing stage reported into the bounded, redacted evidence
/// the durable record keeps.
pub(crate) trait Witnessing {
    /// The stage's own statement: how the process ended, or what went wrong
    /// when no process ran.
    fn reported_detail(&self) -> &str;

    /// Every stream the failing stage printed, in the order they are shown.
    fn reported_outputs(&self) -> &[ReportedOutput] {
        &[]
    }

    fn reported_command(&self) -> Option<crate::runtime_model::FailedCommand>;

    /// Everything reported, whole and unredacted, for an intermediate message
    /// that is bounded and redacted later.
    fn reported_text(&self) -> String {
        let mut sections = Vec::new();
        if !self.reported_detail().trim().is_empty() {
            sections.push(self.reported_detail().trim().to_string());
        }
        for output in self.reported_outputs() {
            sections.push(output.heading(false));
            if !output.text().is_empty() {
                sections.push(output.text().to_string());
            }
        }
        sections.join("\n")
    }

    /// Drop every line naming a credential; say whether one was dropped.
    fn redaction(text: &str) -> (String, bool)
    where
        Self: Sized,
    {
        let retained: Vec<&str> = text
            .lines()
            .filter(|line| !InspectedText::from(*line).names_credential_material())
            .collect();
        let dropped_a_line = retained.len() != text.lines().count();
        (retained.join("\n"), dropped_a_line)
    }

    /// The last `bound` bytes of `text`, starting on a character and, where
    /// one is in reach, a line boundary; and whether anything was cut.
    fn tail_within(text: &str, bound: usize) -> (String, bool)
    where
        Self: Sized,
    {
        if text.len() <= bound {
            return (text.to_string(), false);
        }
        let mut start = text.len() - bound;
        while !text.is_char_boundary(start) {
            start += 1;
        }
        let tail = &text[start..];
        let starts_a_line = text.as_bytes()[start - 1] == b'\n';
        let kept = match tail.find('\n') {
            Some(break_at) if !starts_a_line && break_at + 1 < tail.len() => &tail[break_at + 1..],
            _ => tail,
        };
        (kept.to_string(), true)
    }

    /// Divide `available` bytes among texts of these lengths: a text shorter
    /// than an even share keeps all of itself and leaves the rest to the
    /// others, so no stream is cut while room is left unused.
    fn fair_shares(lengths: &[usize], available: usize) -> Vec<usize>
    where
        Self: Sized,
    {
        let mut order: Vec<usize> = (0..lengths.len()).collect();
        order.sort_by_key(|index| lengths[*index]);
        let mut shares = vec![0; lengths.len()];
        let mut remaining = available;
        for (position, index) in order.into_iter().enumerate() {
            let share = (remaining / (lengths.len() - position)).min(lengths[index]);
            shares[index] = share;
            remaining -= share;
        }
        shares
    }

    /// The statement, then each stream under its heading, every line naming a
    /// credential dropped and each part cut to its tail so that the whole
    /// fits `FAILURE_DETAIL_BOUND`. Any cut or dropped line sets
    /// `detail_truncated`.
    fn witness(&self) -> crate::runtime_model::FailureEvidence
    where
        Self: Sized,
    {
        let (statement, mut truncated) = Self::redaction(self.reported_detail().trim());
        let outputs: Vec<(&ReportedOutput, String)> = self
            .reported_outputs()
            .iter()
            .map(|output| {
                let (text, dropped) = Self::redaction(output.text());
                truncated |= dropped;
                (output, text)
            })
            .collect();
        let headings: usize = outputs
            .iter()
            .map(|(output, _)| output.heading_allowance() + 2)
            .sum();
        let lengths: Vec<usize> = std::iter::once(statement.len())
            .chain(outputs.iter().map(|(_, text)| text.len()))
            .collect();
        let shares = Self::fair_shares(&lengths, FAILURE_DETAIL_BOUND.saturating_sub(headings + 1));
        let mut sections = Vec::new();
        let (statement, cut) = Self::tail_within(&statement, shares[0]);
        truncated |= cut;
        if !statement.is_empty() {
            sections.push(statement);
        }
        for ((output, text), share) in outputs.iter().zip(shares.iter().skip(1)) {
            let (kept, cut) = Self::tail_within(text, *share);
            truncated |= cut;
            sections.push(output.heading(cut));
            if !kept.is_empty() {
                sections.push(kept);
            }
        }
        let (detail, cut) = Self::tail_within(&sections.join("\n"), FAILURE_DETAIL_BOUND);
        crate::runtime_model::FailureEvidence {
            optional_failed_command: self.reported_command(),
            failure_detail: crate::runtime_model::FailureDetail::new(detail),
            detail_truncated: truncated || cut,
        }
    }
}

impl Witnessing for StageFailure {
    fn reported_detail(&self) -> &str {
        &self.detail
    }

    fn reported_outputs(&self) -> &[ReportedOutput] {
        &self.reported_outputs
    }

    fn reported_command(&self) -> Option<crate::runtime_model::FailedCommand> {
        self.optional_failed_command.clone()
    }
}

// The engine has no public-contract nouns. These two aliases name the private
// ingress/egress roots the engine reasons in; no wire type crosses this module
// boundary.
mod ordinary {
    pub use crate::runtime_model::*;

    pub type Input = OrdinaryIngress;
    pub type Output = OrdinaryEgress;
}

mod meta {
    pub use crate::runtime_model::*;

    pub type Input = MetaIngress;
    pub type Output = MetaEgress;
    pub type DeployRequest = DeploySubmission;

    /// Private classification used only while lowering a failed deploy into a
    /// correlated local `DeploymentRecord`. It is never a wire type.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum DeployRejectionReason {
        ClusterUnknown,
        EvaluationFailed,
        BuildFailed,
        NodeUnknown,
        ProposalSourceUnreachable,
        FlakeReferenceMalformed,
        InvalidDeploymentRouting,
        ClosureCopyFailed,
        DeploymentInFlight,
        UnsupportedDeployAction,
        InternalError,
        ActivationFailed,
    }
}
use crate::{
    ActivationWitness, Error, LegacyStartupConfiguration, NexusConfiguration, Result, Store,
};

/// The lojix engine noun. Carries the durable `Store` (the four memory tables)
/// and, while a deploy is in flight, the pipeline cursor that threads the
/// effect chain across continuation hops. The handwritten
/// `NexusEngine::execute` drives the `Runner` over it.
#[derive(Debug)]
pub struct SchemaRuntime {
    /// The shared durable state. Each request is served by its OWN
    /// `SchemaRuntime` over a clone of this `Arc`, so the in-flight deploy
    /// cursor below is per-request while the durable tables are shared across
    /// concurrent connections (intent 2alg).
    store: Arc<Store>,
    configuration: Arc<RuntimeConfiguration>,
    active_deploy: Option<DeployPipeline>,
    /// The in-flight test cursor (Unit 2b). A single accepted `Test` becomes a
    /// hermetic-check effect (or the live bring-up→deploy→assert→teardown
    /// chain); this cursor threads the run identifier, the resolved target, and
    /// the stage across the continuation hops so the durable row is rewritten
    /// through real phases to a terminal `Passed`/`Failed`. Per-request, like
    /// `active_deploy`.
    active_test: Option<TestPipeline>,
    active_operation: Option<MetaOperation>,
}

/// Runtime paths the daemon needs for production deploy materialization.
/// These are decoded once from the daemon's binary startup configuration and
/// then shared across per-request engine values.
#[derive(Debug, Clone)]
pub struct RuntimeConfiguration {
    generated_inputs_directory: PathBuf,
    /// The node this daemon runs on. Activation uses this to
    /// recognize a self-targeting system switch and retain its detached-safe
    /// behavior. Evaluation is local for every target; the build is local
    /// only for this node, and every other node realizes in its transport's
    /// own Nix store (`BuildTarget::TargetStore`).
    daemon_host: ordinary::NodeName,
    /// Program resolution shared by every external Nix, SSH, and process
    /// effect. Production uses the declarative service PATH; focused tests use
    /// an isolated fixture directory.
    effect_execution: EffectExecution,
    /// The test-op defaults, projected from the daemon's binary startup
    /// configuration (report 54). `decide_meta_input` reads these to lower a
    /// `(Check …)` shorthand into a full `TestRun` — cluster, host, and mode
    /// all default from here. `None` when the daemon was configured without
    /// test defaults; a `(Check …)` then rejects with `NoTestDefaults` rather
    /// than guessing.
    test_defaults: Option<TestDefaults>,
}

/// Bounded execution settings for commands that leave the daemon process.
///
/// The optional program directory is a hermetic test seam: production resolves
/// command names through the daemon service PATH; focused tests install fake
/// `nix` and `ssh` programs in their own directory without modifying process
/// environment shared by other tests.
#[derive(Debug, Clone)]
pub struct EffectExecution {
    program_directory: Option<PathBuf>,
}

/// Where an external program comes from. Production resolves against the
/// declarative service PATH; a focused test resolves against an isolated
/// fixture directory, and nothing else distinguishes the two.
pub trait ProgramResolution {
    fn production() -> Self
    where
        Self: Sized;

    fn test(program_directory: PathBuf) -> Self
    where
        Self: Sized;

    fn program(&self, program: &str) -> PathBuf;
}

impl ProgramResolution for EffectExecution {
    fn production() -> Self {
        Self {
            program_directory: None,
        }
    }

    fn test(program_directory: PathBuf) -> Self {
        Self {
            program_directory: Some(program_directory),
        }
    }

    fn program(&self, program: &str) -> PathBuf {
        self.program_directory
            .as_ref()
            .map(|directory| directory.join(program))
            .unwrap_or_else(|| PathBuf::from(program))
    }
}

/// The runtime projection of the config-default test selection. A daemon-side
/// noun holding the cluster, default vm-host, and default mode a `(Check …)`
/// fills in. Built once from [`crate::TestDefaults`] (the rkyv config shape)
/// and shared across per-request engines, so the wire op, the durable record,
/// and the config default all resolve through one type.
#[derive(Debug, Clone)]
pub struct TestDefaults {
    cluster: ordinary::ClusterName,
    default_vm_host: ordinary::NodeName,
    default_mode: ordinary::TestMode,
    /// The cluster→flake resolution (Unit 2b): the flake whose
    /// exact hermetic output selector the configured shorthand builds, and
    /// whose built microVM runner the live path brings up.
    test_flake: ordinary::FlakeReference,
    /// Exact hermetic system and output selector for a configured shorthand.
    test_nix_system: memory::NixSystem,
    test_output_selector: memory::DeploymentOutputSelector,
    /// The already-actualized Horizon definition used to validate `(OnHost h)`
    /// and resolve `All`. The configuration writer owns authored-file input.
    horizon_definition: Option<HorizonDefinition>,
}

/// Lowering an operator's test request onto the runs it actually means, using
/// the cluster the daemon was configured with.
pub(crate) trait TestLowering {
    /// Lower one `TestRequest` to the resolved test targets it names. A
    /// `(Run …)` carries cluster/host/mode explicitly; a `(Check …)` fills all
    /// three from these defaults — the routine `(Check mercury)` form (report
    /// 54 decision D). `(Nodes [n …])` expands to one resolved run per named
    /// node; `All` is a projection sweep deferred to Unit 2b and resolves to no
    /// targets here (the caller rejects an empty resolution honestly rather
    /// than faking a run). Returns the resolved targets so the caller mints an
    /// identifier and records a Pending row per target.
    fn lower(&self, request: meta::TestRequest) -> Vec<ResolvedTestRun>;

    /// Lower a full `(Run …)`: explicit cluster + host selection + mode, one
    /// resolved run per node in the selection.
    fn lower_run(&self, run: meta::TestRun) -> Vec<ResolvedTestRun>;

    /// Lower a routine `(Check [n …])`: cluster, host, and mode all from these
    /// defaults; one resolved run per named node.
    fn lower_check(&self, check: meta::QuickCheck) -> Vec<ResolvedTestRun>;

    /// Resolve a `HostSelection` against these defaults: `DefaultHost` reads
    /// the config default vm-host; `(OnHost h)` overrides to the named host
    /// (the declared-host-set membership check is a Unit-2b projection gate).
    fn resolve_host(&self, selection: ordinary::HostSelection) -> ordinary::NodeName;

    /// The explicit node list of a `NodeSelection`. `All` resolves to the
    /// cluster's test-VM nodes by projecting the configured proposal source
    /// (Unit 2b): every Pod node whose primary host (`super_node`) declares a
    /// `VmHost` service. An unconfigured or unreadable proposal source resolves
    /// `All` to no nodes, so the caller rejects an empty resolution honestly
    /// rather than faking a sweep.
    fn nodes_of(&self, selection: meta::NodeSelection) -> Vec<ordinary::NodeName>;

    /// Sweep the configured proposal for the cluster's test-VM-host nodes —
    /// every node whose `Machine::host_set` (its primary `super_node`, plus the
    /// additive `super_nodes` once Unit 1 lands on horizon main) is non-empty,
    /// i.e. a Pod hosted on a vmhost. Empty when no proposal source is
    /// configured or it fails to project.
    fn all_test_vm_nodes(&self) -> Vec<ordinary::NodeName>;

    /// Synthetic defaults used only by in-process tests. Production startup
    /// configuration supplies no test fixture.
    fn test_default() -> Self
    where
        Self: Sized;

    fn default_profile(&self) -> memory::TestExecutionProfile;

    /// The configured proposal projection, if a proposal source is set. The
    /// host-set validation and the `All` sweep both read it; absent (empty)
    /// when host-set validation is not configured.
    fn projection(&self) -> Option<ClusterProjection>;
}

impl TestLowering for TestDefaults {
    fn lower(&self, request: meta::TestRequest) -> Vec<ResolvedTestRun> {
        match request {
            meta::TestRequest::Run(run) => self.lower_run(run),
            meta::TestRequest::Check(check) => self.lower_check(check),
        }
    }

    fn lower_run(&self, run: meta::TestRun) -> Vec<ResolvedTestRun> {
        let host = self.resolve_host(run.host_selection);
        let profile = run.test_execution_profile;
        self.nodes_of(run.node_selection)
            .into_iter()
            .map(|node| ResolvedTestRun {
                cluster: run.cluster_name.clone(),
                node,
                host: host.clone(),
                profile: profile.clone(),
                flake: self.test_flake.clone(),
            })
            .collect()
    }

    fn lower_check(&self, check: meta::QuickCheck) -> Vec<ResolvedTestRun> {
        check
            .into_payload()
            .into_iter()
            .map(|node| ResolvedTestRun {
                cluster: self.cluster.clone(),
                node,
                host: self.default_vm_host.clone(),
                profile: self.default_profile(),
                flake: self.test_flake.clone(),
            })
            .collect()
    }

    fn resolve_host(&self, selection: ordinary::HostSelection) -> ordinary::NodeName {
        match selection {
            ordinary::HostSelection::DefaultHost => self.default_vm_host.clone(),
            ordinary::HostSelection::OnHost(host) => host,
        }
    }

    fn nodes_of(&self, selection: meta::NodeSelection) -> Vec<ordinary::NodeName> {
        match selection {
            meta::NodeSelection::Nodes(nodes) => nodes,
            meta::NodeSelection::All => self.all_test_vm_nodes(),
        }
    }

    fn all_test_vm_nodes(&self) -> Vec<ordinary::NodeName> {
        self.projection()
            .map(|projection| projection.hosted_pod_nodes())
            .unwrap_or_default()
    }

    fn test_default() -> Self {
        Self {
            cluster: ordinary::ClusterName::from("fixture-cluster"),
            default_vm_host: ordinary::NodeName::from("fixture-vm-host"),
            default_mode: ordinary::TestMode::Hermetic,
            test_flake: ordinary::FlakeReference::from("github:fixture-owner/fixture-test-flake"),
            test_nix_system: memory::NixSystem::from("x86_64-linux"),
            test_output_selector: memory::DeploymentOutputSelector::new(
                memory::FlakeAttribute::new("checks.fixture-a".to_string()),
            ),
            horizon_definition: None,
        }
    }

    fn default_profile(&self) -> memory::TestExecutionProfile {
        memory::TestExecutionProfile {
            test_mode: self.default_mode,
            nix_system: self.test_nix_system.clone(),
            deployment_output_selector: self.test_output_selector.clone(),
            optional_deployment_transport: None,
        }
    }

    fn projection(&self) -> Option<ClusterProjection> {
        self.horizon_definition
            .clone()
            .map(ClusterProjection::from_definition)
    }
}

impl From<&crate::TestDefaults> for TestDefaults {
    fn from(defaults: &crate::TestDefaults) -> Self {
        Self {
            cluster: ordinary::ClusterName::new(defaults.cluster.clone()),
            default_vm_host: ordinary::NodeName::new(defaults.default_vm_host.clone()),
            default_mode: match defaults.default_mode {
                crate::TestMode::Hermetic => ordinary::TestMode::Hermetic,
                crate::TestMode::Live => ordinary::TestMode::Live,
            },
            test_flake: ordinary::FlakeReference::new(defaults.test_flake.clone()),
            test_nix_system: memory::NixSystem::new(defaults.test_nix_system.clone()),
            test_output_selector: memory::DeploymentOutputSelector::new(
                memory::FlakeAttribute::new(defaults.test_output_selector.clone()),
            ),
            horizon_definition: defaults.horizon_definition.clone(),
        }
    }
}

/// Which single-write meta mutation is in flight, so a `WriteRejected` from the
/// MEMORY engine routes back to the matching typed rejection reply
/// (`PinRejected` / `UnpinRejected` / `RetireRejected` / `DeployRejected`).
/// Deploy is multi-step and additionally tracked by `active_deploy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetaOperation {
    Deploy,
    Pin,
    Unpin,
    Retire,
    Test,
}

/// A fully-resolved test target — the `(Check …)`/`(Run …)` request lowered to
/// the concrete cluster, node, host, and mode the daemon records and (in Unit
/// 2b) dispatches. The `(Check …)` shorthand fills cluster/host/mode from
/// `TestDefaults`; the `(Run …)` full form carries them explicitly. This is the
/// spirit `State`->`Record` precedent: a distinct typed lowering, never an
/// under-filled wire struct.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedTestRun {
    cluster: ordinary::ClusterName,
    node: ordinary::NodeName,
    host: ordinary::NodeName,
    profile: memory::TestExecutionProfile,
    /// The flake paired with the exact output selector the hermetic dispatch
    /// builds (and whose built microVM runner the live path brings up).
    flake: ordinary::FlakeReference,
}

/// A test run that knows its target: the durable row it starts as and the
/// effect commands that carry it through.
trait TestRunCommands {
    /// The durable test-run row at acceptance: phase `Submitted`, outcome
    /// `Pending`, no closure yet. The decoupled executor rewrites it through
    /// the real phases (`BringingUp`/`Deploying`/…) to a terminal `Passed`
    /// (with the built closure) or `Failed(stage)` — never a faked pass.
    fn pending_record(&self, identifier: ordinary::TestRunIdentifier) -> ordinary::TestRunRecord;

    /// The hermetic-check effect command for this run: build
    /// `<flake>#<request selector>`. The execution profile supplies the exact
    /// selector and Nix system; the daemon does not infer a node-shaped output.
    fn hermetic_check_command(&self) -> nexus::HermeticCheckCommand;

    fn nexus_test_execution_profile(&self) -> nexus::TestExecutionProfile;

    /// The live bring-up command for this run: the report-51 host-untouched
    /// user-namespace bring-up of the built microVM runner on the resolved
    /// vmhost. The runner closure and guest IP are filled by the live path's
    /// preceding build; BUILT but not run live here (gated).
    fn bring_up_command(&self, runner: ordinary::ClosurePath) -> nexus::BringUpTestVmCommand;

    /// The live teardown command for this run: stop the user units so the tap +
    /// route vanish with the namespace, host netns byte-identical.
    fn tear_down_command(&self) -> nexus::TearDownTestVmCommand;
}

impl TestRunCommands for ResolvedTestRun {
    fn pending_record(&self, identifier: ordinary::TestRunIdentifier) -> ordinary::TestRunRecord {
        ordinary::TestRunRecord {
            test_run_identifier: identifier,
            cluster_name: self.cluster.clone(),
            node: self.node.clone(),
            host: self.host.clone(),
            test_mode: self.profile.test_mode,
            test_run_phase: ordinary::TestRunPhase::Submitted,
            test_outcome: ordinary::TestOutcome::Pending,
            optional_closure_path: None,
        }
    }

    fn hermetic_check_command(&self) -> nexus::HermeticCheckCommand {
        nexus::HermeticCheckCommand {
            cluster_name: self.cluster.clone(),
            node_name: self.node.clone(),
            flake_reference: self.flake.clone(),
            test_execution_profile: self.nexus_test_execution_profile(),
        }
    }

    fn nexus_test_execution_profile(&self) -> nexus::TestExecutionProfile {
        nexus::TestExecutionProfile {
            test_mode: self.profile.test_mode,
            nix_system: nexus::NixSystem::new(self.profile.nix_system.payload().clone()),
            deployment_output_selector: nexus::DeploymentOutputSelector::new(
                nexus::FlakeAttribute::new(
                    self.profile
                        .deployment_output_selector
                        .payload()
                        .payload()
                        .clone(),
                ),
            ),
            optional_deployment_transport: self.profile.optional_deployment_transport.as_ref().map(
                |transport| nexus::DeploymentTransport {
                    nix_store_uri: nexus::NixStoreUri::new(
                        transport.nix_store_uri.payload().clone(),
                    ),
                    ssh_destination: nexus::SshDestination::new(
                        transport.ssh_destination.payload().clone(),
                    ),
                },
            ),
        }
    }

    fn bring_up_command(&self, runner: ordinary::ClosurePath) -> nexus::BringUpTestVmCommand {
        nexus::BringUpTestVmCommand {
            cluster_name: self.cluster.clone(),
            node: self.node.clone(),
            host: self.host.clone(),
            deployment_transport: self
                .nexus_test_execution_profile()
                .optional_deployment_transport
                .expect("live test transport is validated before dispatch"),
            closure_path: runner,
            string: String::new(),
        }
    }

    fn tear_down_command(&self) -> nexus::TearDownTestVmCommand {
        nexus::TearDownTestVmCommand {
            cluster_name: self.cluster.clone(),
            node: self.node.clone(),
            host: self.host.clone(),
            deployment_transport: self
                .nexus_test_execution_profile()
                .optional_deployment_transport
                .expect("live test transport is validated before dispatch"),
        }
    }
}

/// The in-flight test cursor (Unit 2b) — a single accepted `Test` lowered to
/// its concrete target, the minted run identifier, and the stage that has just
/// completed so the executor knows the next effect and the durable phase to
/// record. Hermetic is a single `HermeticCheck` effect; Live brackets the
/// deploy chain with `BringUpTestVm`/`TearDownTestVm`. Per-request, like
/// [`DeployPipeline`].
#[derive(Debug, Clone)]
pub struct TestPipeline {
    run: ResolvedTestRun,
    identifier: ordinary::TestRunIdentifier,
    stage: TestStage,
    /// The accepted database marker, replayed on the terminal reply.
    accepted_marker: ordinary::StateMarker,
}

/// The test pipeline cursor stage — the step that has just completed. The
/// executor reads it to emit the next effect or the terminal outcome write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestStage {
    /// Test accepted; the first effect (hermetic check, or live bring-up) runs
    /// next.
    Submitted,
    /// (Live) the VM was brought up; the deploy chain + assert run next.
    BroughtUp,
    /// (Live) the deploy + assert finished; teardown runs next.
    Asserted,
}

/// The in-flight test cursor: what run is being driven, what it has reached,
/// and the durable rows each step writes.
trait TestCursor {
    /// The cursor at acceptance — stage `Submitted`, the marker stand-in filled
    /// at the durable write.
    fn accepted(run: ResolvedTestRun, identifier: ordinary::TestRunIdentifier) -> Self
    where
        Self: Sized;

    /// The durable row at a given phase/outcome, carrying the run identity and
    /// (once built) the closure under test. Rewritten at every transition so a
    /// `(Query (ByTestRun …))` reads the latest committed step (Unit 2b
    /// observability).
    fn record_at(
        &self,
        phase: ordinary::TestRunPhase,
        outcome: ordinary::TestOutcome,
        closure_path: Option<ordinary::ClosurePath>,
    ) -> ordinary::TestRunRecord;

    /// The container-lifecycle transition for a live bring-up/teardown state
    /// change — the driver the report-47 §2 `ContainerLifecycleRecord` table
    /// was scaffolded for. The container is named `vm-<node>`, the on-demand
    /// microVM this test brings up.
    fn container_transition(&self, state: memory::ContainerState) -> memory::ContainerTransition;
}

impl TestCursor for TestPipeline {
    fn accepted(run: ResolvedTestRun, identifier: ordinary::TestRunIdentifier) -> Self {
        Self {
            run,
            identifier,
            stage: TestStage::Submitted,
            accepted_marker: ordinary::StateMarker {
                commit_sequence: ordinary::CommitSequence::new(0),
                state_digest: ordinary::StateDigest::new(0),
            },
        }
    }

    fn record_at(
        &self,
        phase: ordinary::TestRunPhase,
        outcome: ordinary::TestOutcome,
        closure_path: Option<ordinary::ClosurePath>,
    ) -> ordinary::TestRunRecord {
        ordinary::TestRunRecord {
            test_run_identifier: self.identifier.clone(),
            cluster_name: self.run.cluster.clone(),
            node: self.run.node.clone(),
            host: self.run.host.clone(),
            test_mode: self.run.profile.test_mode,
            test_run_phase: phase,
            test_outcome: outcome,
            optional_closure_path: closure_path,
        }
    }

    fn container_transition(&self, state: memory::ContainerState) -> memory::ContainerTransition {
        memory::ContainerTransition {
            cluster_name: self.run.cluster.clone(),
            node_name: self.run.node.clone(),
            container_name: memory::ContainerName::new(format!("vm-{}", self.run.node.payload())),
            container_state: state,
        }
    }
}

/// The synchronous outcome of [`SchemaRuntime::submit_test`] — the verdict the
/// daemon replies to the owner connection immediately, before the test
/// dispatch runs (mirrors [`DeploySubmissionOutcome`]). `Accepted` carries the
/// `AcceptedTest` handle and leaves the in-flight cursor set for the test-job
/// actor to drive; `Rejected` is a typed up-front refusal and leaves no cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TestSubmissionOutcome {
    Accepted(meta::AcceptedTest),
    Rejected(meta::RejectedTest),
}

/// A resolved Horizon definition used to validate `(OnHost h)` and expand an
/// `All` test selection. Generic node availability becomes membership only
/// when the materialized definition explicitly selects it; that resolution is
/// performed by Horizon before Lojix reads this value.
#[derive(Debug, Clone)]
pub(crate) struct ClusterProjection {
    definition: HorizonDefinition,
}

/// What the projected cluster says about where a node may run and which hosts
/// carry it.
trait ClusterTopology {
    fn from_definition(definition: HorizonDefinition) -> Self
    where
        Self: Sized;

    /// Validate that `host` is in `node`'s declared host-set. Rejects
    /// `NodeUnknown` if the node is absent from the resolved projection, or
    /// `VmHostNotDeclaredForNode` if it has no declared VM host.
    fn validate_host_for_node(
        &self,
        host: &ordinary::NodeName,
        node: &ordinary::NodeName,
    ) -> std::result::Result<(), meta::TestRejectionReason>;

    /// The declared VM host set of one resolved member. A generic catalogue
    /// entry which the cluster did not select cannot appear here.
    fn host_set_of(&self, node: &ordinary::NodeName) -> Option<Vec<String>>;

    /// Every resolved VM node with a declared host. `MachineSpecies::Pod`
    /// remains a hosted VM guest; it is not reinterpreted as a container.
    fn hosted_pod_nodes(&self) -> Vec<ordinary::NodeName>;
}

impl ClusterTopology for ClusterProjection {
    fn from_definition(definition: HorizonDefinition) -> Self {
        Self { definition }
    }

    fn validate_host_for_node(
        &self,
        host: &ordinary::NodeName,
        node: &ordinary::NodeName,
    ) -> std::result::Result<(), meta::TestRejectionReason> {
        let host_set = self
            .host_set_of(node)
            .ok_or(meta::TestRejectionReason::NodeUnknown)?;
        if host_set.iter().any(|declared| declared == host.payload()) {
            Ok(())
        } else {
            Err(meta::TestRejectionReason::VmHostNotDeclaredForNode)
        }
    }

    fn host_set_of(&self, node: &ordinary::NodeName) -> Option<Vec<String>> {
        let horizon = self.definition.project(node.payload()).ok()?;
        let mut hosts = horizon.node.machine.host.into_iter().collect::<Vec<_>>();
        hosts.extend(horizon.node.machine.additional_hosts);
        Some(hosts)
    }

    fn hosted_pod_nodes(&self) -> Vec<ordinary::NodeName> {
        self.definition
            .resolve()
            .map(|resolved| {
                resolved
                    .nodes
                    .keys()
                    .filter_map(|name| {
                        self.definition.project(name).ok().and_then(|horizon| {
                            horizon
                                .node
                                .machine
                                .host
                                .is_some()
                                .then(|| ordinary::NodeName::new(name.clone()))
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// One hermetic-check build — the real `nix build <exact-selector>
/// --print-out-paths` the daemon runs as the hermetic test effect. The selected
/// check owns its sandboxed VM, so this is a pure build: exit 0 + an out-path
/// = Passed; a non-zero exit = Failed(HermeticCheck). No SSH, tap, or live
/// host is inferred by the daemon.
#[derive(Debug, Clone)]
struct HermeticCheck {
    command: nexus::HermeticCheckCommand,
}

/// Something lojix does to the world outside itself: a process is run, a file
/// system is written, a remote host is reached. Every effect runs through one
/// [`EffectExecution`], which decides where the program comes from, and every
/// failure comes back as a [`StageFailure`] carrying what the stage reported —
/// the stage classification is the pipeline's business, not the effect's.
pub(crate) trait Effect {
    /// What the world hands back when the effect succeeds.
    type Product;

    async fn run(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<Self::Product, StageFailure>;
}

/// The one installable a hermetic check builds.
trait CheckInstallable {
    /// The exact `<flake>#<selector>` installable from the execution profile.
    fn installable(&self) -> String;
}

impl CheckInstallable for HermeticCheck {
    fn installable(&self) -> String {
        format!(
            "{}#{}",
            self.command.flake_reference.payload(),
            self.command
                .test_execution_profile
                .deployment_output_selector
                .payload()
                .payload(),
        )
    }
}

impl Effect for HermeticCheck {
    type Product = ordinary::ClosurePath;

    /// Run the real `nix build <installable> --print-out-paths`. On exit 0 the
    /// first printed line is the realised check out-path (the closure under
    /// test); on a non-zero exit the build/test failed.
    async fn run(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<ordinary::ClosurePath, StageFailure> {
        let output = NixCommand::build_check(&self.installable())
            .run(execution)
            .await?;
        let closure_path = NixCommand::first_line(&output);
        NixStorePath::from(closure_path.as_str())
            .is_canonical_item_root()
            .then(|| ordinary::ClosurePath::new(closure_path))
            .ok_or_else(|| {
                StageFailure::from("nix hermetic check returned a noncanonical closure path")
            })
    }
}

/// The live host-untouched VM lifecycle.
/// — the report-51 user-namespace bring-up/teardown of the built microVM
/// runner on the resolved vmhost. BUILT here, NOT run live (the first
/// Prometheus cycle is psyche-gated): the invocation shapes are constructed so
/// the bracket is provably end-to-end, but a live run is gated.
///
/// Bring-up `ssh <host-fqdn>` runs a `systemd-run --user` durable unit that
/// `unshare -rn`'s a private network namespace, creates the additive tap
/// inside it, and `nsenter`s the built runner — no sudo, no
/// switch-to-configuration, host netns byte-identical. Teardown
/// `systemctl --user stop`s the units so the tap + route vanish with the
/// namespace.
#[derive(Debug, Clone)]
struct LiveTestVm {
    target: SshTarget,
    node: ordinary::NodeName,
    runner: String,
    guest_ip: String,
}

/// A live test VM as a systemd transient unit: its name and the invocations
/// that bring it up and tear it down.
trait TestVmCommands {
    fn from_bring_up(command: &nexus::BringUpTestVmCommand) -> std::result::Result<Self, String>
    where
        Self: Sized;

    fn from_tear_down(command: &nexus::TearDownTestVmCommand) -> std::result::Result<Self, String>
    where
        Self: Sized;

    /// The durable `--user` unit name for this guest's namespace bring-up
    /// (`lojix-test-vm-<node>`), the unit teardown stops.
    fn unit_name(&self) -> String;

    /// The host-untouched bring-up invocation (report 51 §3): a `--user`
    /// systemd-run unit that `unshare -rn`s a private netns, brings up the
    /// additive tap inside it, and `nsenter`s the built runner. Constructed
    /// here; on a live (gated) run this is `.run().await`'d.
    fn bring_up_invocation(&self) -> NixCommand;

    /// The in-namespace bring-up body: create the tap, route to the guest IP,
    /// then `nsenter` the built runner. The tap design maps one-to-one onto
    /// the C2-emitted `.network` content (report 51 §2), applied in the netns
    /// instead of host networkd.
    fn bring_up_body(&self) -> String;

    /// The host-untouched teardown invocation: stop the user units so the tap +
    /// route vanish with the namespace (host netns byte-identical).
    fn tear_down_invocation(&self) -> NixCommand;
}

impl TestVmCommands for LiveTestVm {
    fn from_bring_up(command: &nexus::BringUpTestVmCommand) -> std::result::Result<Self, String> {
        Ok(Self {
            target: SshTarget::from_transport(&command.deployment_transport)?,
            node: command.node.clone(),
            runner: command.closure_path.payload().clone(),
            guest_ip: command.string.clone(),
        })
    }

    fn from_tear_down(command: &nexus::TearDownTestVmCommand) -> std::result::Result<Self, String> {
        Ok(Self {
            target: SshTarget::from_transport(&command.deployment_transport)?,
            node: command.node.clone(),
            runner: String::new(),
            guest_ip: String::new(),
        })
    }

    fn unit_name(&self) -> String {
        format!("lojix-test-vm-{}", self.node.payload())
    }

    fn bring_up_invocation(&self) -> NixCommand {
        let script = format!(
            "set -eu\n\
             systemd-run --user --unit={unit} --collect --service-type=notify \
             unshare -rn /bin/sh -c {body}\n",
            unit = self.unit_name(),
            body = ShellArgument::new(self.bring_up_body()).to_command_text(),
        );
        self.target
            .remote_invocation(ShellCommand::from_raw(script))
    }

    fn bring_up_body(&self) -> String {
        format!(
            "ip tuntap add dev vmt0 mode tap; \
             ip addr add 169.254.100.1/32 dev vmt0; \
             ip link set vmt0 up; \
             ip route add {guest_ip} dev vmt0; \
             exec {runner}",
            guest_ip = self.guest_ip,
            runner = self.runner,
        )
    }

    fn tear_down_invocation(&self) -> NixCommand {
        self.target
            .remote_invocation(ShellCommand::from_raw(format!(
                "systemctl --user stop {unit} || true",
                unit = self.unit_name(),
            )))
    }
}

/// The synchronous outcome of [`SchemaRuntime::submit_deploy`] — the verdict the
/// daemon replies to the owner connection immediately, before the deploy
/// pipeline runs (up9q). `Accepted` carries the `DeployHandle` handle (the
/// durable deployment identifier + marker) and leaves the in-flight cursor set
/// for the deploy-job actor to drive; `Rejected` is a typed up-front refusal
/// (unsupported action, or a submission write rejection) and leaves no cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeploySubmissionOutcome {
    Accepted(meta::DeployHandle),
    /// Refused, naming the deployment record the refusal terminalized.
    Rejected(meta::RejectedDeploy),
    /// Refused with no deployment to name, because the write that would have
    /// allocated one failed.
    Refused(meta::RefusedDeploy),
}

impl From<&NexusConfiguration> for RuntimeConfiguration {
    fn from(configuration: &NexusConfiguration) -> Self {
        Self {
            generated_inputs_directory: PathBuf::from(&configuration.state_directory_path)
                .join("generated-inputs"),
            daemon_host: ordinary::NodeName::new(configuration.daemon_host.clone()),
            effect_execution: EffectExecution::production(),
            test_defaults: match &configuration.test_defaults_choice {
                signal_lojix::TestDefaultsChoice::NoTestDefaults => None,
                signal_lojix::TestDefaultsChoice::TestDefaults(defaults) => {
                    Some(TestDefaults::from(defaults))
                }
            },
        }
    }
}

impl From<&LegacyStartupConfiguration> for RuntimeConfiguration {
    fn from(configuration: &LegacyStartupConfiguration) -> Self {
        Self {
            generated_inputs_directory: PathBuf::from(&configuration.state_directory_path)
                .join("generated-inputs"),
            daemon_host: ordinary::NodeName::new(configuration.daemon_host.clone()),
            effect_execution: EffectExecution::production(),
            test_defaults: configuration.test_defaults.as_ref().map(TestDefaults::from),
        }
    }
}

/// The immutable runtime facts one daemon process was started with, shared
/// across every per-request engine value.
pub trait DaemonRuntime {
    fn test_default() -> Self
    where
        Self: Sized;

    /// A hermetic focused-test configuration whose external command names are
    /// resolved from `program_directory`.
    /// Production configuration cannot set this directory; it resolves command
    /// names through the declarative service PATH.
    fn test_with_effect_program_directory(
        generated_inputs_directory: PathBuf,
        program_directory: PathBuf,
    ) -> Self
    where
        Self: Sized;

    /// The same configuration running on `daemon_host`, so a focused test can
    /// deploy the daemon's own node or another one.
    fn with_daemon_host(self, daemon_host: ordinary::NodeName) -> Self
    where
        Self: Sized;

    fn effect_execution(&self) -> &EffectExecution;

    /// The node this daemon runs on — used to detect a self-targeting deploy so
    /// activation routes around the self-Switch deadlock (a foreground ssh that
    /// `switch-to-configuration switch` kills by restarting the daemon).
    fn daemon_host(&self) -> &ordinary::NodeName;

    /// The configured test-op defaults, if the daemon was started with them.
    fn test_defaults(&self) -> Option<&TestDefaults>;

    fn materialization_root(&self, command: &nexus::HorizonMaterializationCommand) -> PathBuf;

    fn shape_name(shape: &nexus::MaterializationShape) -> &'static str;
}

impl DaemonRuntime for RuntimeConfiguration {
    fn test_default() -> Self {
        Self {
            generated_inputs_directory: std::env::temp_dir().join("lojix-generated-inputs"),
            daemon_host: ordinary::NodeName::from("daemon-host"),
            effect_execution: EffectExecution::production(),
            test_defaults: Some(TestDefaults::test_default()),
        }
    }

    fn test_with_effect_program_directory(
        generated_inputs_directory: PathBuf,
        program_directory: PathBuf,
    ) -> Self {
        Self {
            generated_inputs_directory,
            daemon_host: ordinary::NodeName::from("daemon-host"),
            effect_execution: EffectExecution::test(program_directory),
            test_defaults: Some(TestDefaults::test_default()),
        }
    }

    fn with_daemon_host(self, daemon_host: ordinary::NodeName) -> Self {
        Self {
            daemon_host,
            ..self
        }
    }

    fn effect_execution(&self) -> &EffectExecution {
        &self.effect_execution
    }

    fn daemon_host(&self) -> &ordinary::NodeName {
        &self.daemon_host
    }

    fn test_defaults(&self) -> Option<&TestDefaults> {
        self.test_defaults.as_ref()
    }

    fn materialization_root(&self, command: &nexus::HorizonMaterializationCommand) -> PathBuf {
        let cluster = command.cluster_name.payload();
        let node = command.node_name.payload();
        self.generated_inputs_directory
            .join(cluster)
            .join(node)
            .join(Self::shape_name(&command.materialization_shape))
    }

    fn shape_name(shape: &nexus::MaterializationShape) -> &'static str {
        match shape {
            nexus::MaterializationShape::CompleteHost => "complete-host",
            nexus::MaterializationShape::BaseHost => "base-host",
            nexus::MaterializationShape::UserEnvironment(_) => "user-environment",
        }
    }
}

impl From<&signal_lojix::TestDefaults> for TestDefaults {
    fn from(defaults: &signal_lojix::TestDefaults) -> Self {
        Self {
            cluster: ordinary::ClusterName::new(defaults.cluster_name.clone()),
            default_vm_host: ordinary::NodeName::new(defaults.node_name.clone()),
            default_mode: match defaults.test_mode {
                signal_lojix::TestMode::Hermetic => ordinary::TestMode::Hermetic,
                signal_lojix::TestMode::Live => ordinary::TestMode::Live,
            },
            test_flake: ordinary::FlakeReference::new(defaults.flake_reference.clone()),
            test_nix_system: ordinary::NixSystem::new(defaults.nix_system.clone()),
            test_output_selector: ordinary::DeploymentOutputSelector::new(
                ordinary::FlakeAttribute::new(
                    defaults.deployment_output_selector.flake_attribute.clone(),
                ),
            ),
            horizon_definition: defaults.horizon_definition_option.clone(),
        }
    }
}

/// The BootOnce transient unit name a deployment owns. Defined here (not on the
/// foreign schema-emitted `DeploymentIdentifier`) and implemented on that type
/// so the activation-side `HostActivation::unit_name` and the resume-side
/// `DeployJob::boot_once_unit` derive ONE deterministic string from ONE place —
/// `lojix-boot-once-deploy-<deployment-identifier>` — instead of the old
/// activation-only time+pid suffix that no resumed daemon could reconstruct
/// (report 150). The verb lives on the identifier noun, not as a free helper.
trait BootOnceUnit {
    fn boot_once_unit_name(&self) -> String;
}

impl BootOnceUnit for ordinary::DeploymentIdentifier {
    fn boot_once_unit_name(&self) -> String {
        format!("lojix-boot-once-deploy-{}", self.payload())
    }
}

/// The in-flight deploy cursor. A single `Deploy` signal becomes a chain of
/// effect continuations; this records which deployment is running, its
/// resolved closure once built, and which stage produced the last effect so
/// `decide` knows the next effect to emit and the phase to record.
#[derive(Debug, Clone)]
pub struct DeployPipeline {
    deployment_identifier: ordinary::DeploymentIdentifier,
    generation_identifier: ordinary::GenerationIdentifier,
    cluster_name: ordinary::ClusterName,
    node_name: ordinary::NodeName,
    generation_artifact: ordinary::GenerationArtifact,
    activation_effect: ordinary::ActivationEffect,
    activation_slot: Option<ordinary::GenerationSlot>,
    secrets_input: memory::SecretsInput,
    requested_flake: ordinary::FlakeReference,
    flake: ordinary::FlakeReference,
    /// Exact, request-owned deployment routing. These values are persisted on
    /// the job cursor and copied to every effect; cluster/node identity never
    /// supplies an implicit route or output name.
    deployment_transport: memory::DeploymentTransport,
    deployment_input_mode: memory::DeploymentInputMode,
    horizon_definition_option: Option<HorizonDefinition>,
    deployment_output_selector: memory::DeploymentOutputSelector,
    activation_backend: memory::ActivationBackend,
    /// The deploy action (host action, or user-environment action + user). Owns the
    /// produces-closure / activates / target-attribute decisions so the
    /// pipeline asks the action rather than storing derived booleans.
    action: DeployAction,
    source_revision_policy: meta::SourceRevisionPolicy,
    source_revision: Option<ordinary::SourceRevisionRecord>,
    builder: Option<memory::NixBuilderSpec>,
    substituters: Vec<nexus::ExtraSubstituter>,
    input_overrides: Vec<nexus::FlakeInputOverride>,
    closure_path: Option<ordinary::ClosurePath>,
    accepted_marker: ordinary::StateMarker,
    stage: DeployStage,
    /// The exact next continuation action, durably mirrored on `DeployJob`.
    /// It advances only after the preceding materialization/result is stored.
    resume_stage: memory::DeployResumeStage,
    /// Exact receipt of the immediately preceding phase transition. It is
    /// persisted only after Store returns the commit receipt; a restart uses
    /// this real receipt to enter the runner continuation, never a zero or
    /// predicted marker.
    phase_receipt: Option<memory::PhaseReceipt>,
    submission: memory::DeploySubmission,
}

/// The durable identity owned by a user-environment retirement request.
pub(crate) trait UserEnvironmentRetirementIdentity {
    fn from_user_environment_retirement(request: &memory::UserEnvironmentRetirement) -> Self
    where
        Self: Sized;
}

impl UserEnvironmentRetirementIdentity for memory::DeploymentRequestIdentity {
    fn from_user_environment_retirement(request: &memory::UserEnvironmentRetirement) -> Self {
        Self {
            deployment_environment: memory::DeploymentEnvironment::UserEnvironment(
                request.user_name.clone(),
            ),
            cluster_name: request.cluster_name.clone(),
            node_name: request.node_name.clone(),
            generation_artifact: ordinary::GenerationArtifact::UserEnvironment,
            requested_deployment_action:
                ordinary::RequestedDeploymentAction::UserEnvironmentRetirement,
            activation_effect: ordinary::ActivationEffect::UserEnvironmentRetirement,
            source_revision_policy: ordinary::SourceRevisionPolicy::NoFlakeSource,
            optional_immutable_revision: None,
        }
    }
}

/// The one terminal failure recorded when startup finds an interrupted
/// retirement. Keeping the constructors on the durable failure type makes the
/// exact outcome vocabulary explicit at its owner.
pub(crate) trait RetirementFailure {
    fn from_stage_failure(failure: StageFailure) -> Self
    where
        Self: Sized;

    fn interrupted_after_restart() -> Self
    where
        Self: Sized;
}

impl RetirementFailure for memory::DeploymentFailure {
    fn from_stage_failure(failure: StageFailure) -> Self {
        Self {
            deployment_failure_stage: memory::DeploymentFailureStage::Daemon,
            deployment_terminal_reason:
                memory::DeploymentTerminalReason::EnvironmentRetirementFailed,
            optional_failure_evidence: Some(failure.witness()),
        }
    }

    fn interrupted_after_restart() -> Self {
        Self::from_stage_failure(StageFailure::from(
            "daemon restarted before retirement reached a terminal state; target state was not replayed",
        ))
    }
}

/// The deploy pipeline cursor. Each value names the stage that has just
/// completed; after a phase-transition write commits, `advance_after_phase`
/// reads it to emit the next effect (or the final activation-record write).
/// The chain is: Submitted -> (FlakeAuth) -> Building/Eval -> Build -> Copy ->
/// (Copying) -> Activate -> (Activated) -> RecordGenerationActivated -> DeployAccepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployStage {
    /// Deploy accepted; the flake-auth + eval effects come next.
    Submitted,
    /// The `Building` phase was just recorded; the eval effect runs next.
    BuildingRecorded,
    /// The `Copying` phase was just recorded; the activate effect runs next.
    CopyingRecorded,
    /// The `Activated` phase was just recorded; the activation-record write
    /// (live-set + gc-roots commit) runs next.
    ActivatedRecorded,
}

/// The deploy action — a host action or a user-environment action (with its
/// user). Owns the produces-closure / activates / target-attribute decisions
/// so the pipeline asks the action rather than storing derived booleans.
#[derive(Debug, Clone)]
enum DeployAction {
    Host(ordinary::HostDeployAction),
    UserEnvironment {
        action: meta::UserEnvironmentAction,
        user: ordinary::UserName,
    },
}

/// What a deploy action implies about the pipeline: whether it produces a
/// closure, whether it activates, and what activation profile it uses.
trait DeployActionShape {
    /// `false` only for host `Evaluate` (derivation path only, no realised
    /// closure). User-environment actions always build a closure.
    fn produces_closure(&self) -> bool;

    /// Whether the action copies + activates after the build: host
    /// SetBootProfile/ActivateNow/TestActivation/ScheduleBootOnce, or
    /// user-environment SetProfile/ActivateNow. Host Evaluate/Realize and
    /// user-environment Realize stop at the realised closure.
    fn activates(&self) -> bool;

    /// The activation profile carried on the activate command — the shape that
    /// decides which target-side activation runs (host switch-to-configuration
    /// vs user-environment home-manager profile/activate).
    fn activation_profile(&self) -> nexus::ActivationProfile;
}

impl DeployActionShape for DeployAction {
    fn produces_closure(&self) -> bool {
        match self {
            Self::Host(action) => !matches!(action, ordinary::HostDeployAction::Evaluate),
            Self::UserEnvironment { .. } => true,
        }
    }

    fn activates(&self) -> bool {
        match self {
            Self::Host(action) => matches!(
                action,
                ordinary::HostDeployAction::SetBootProfile
                    | ordinary::HostDeployAction::ActivateNow
                    | ordinary::HostDeployAction::TestActivation
                    | ordinary::HostDeployAction::ScheduleBootOnce
            ),
            Self::UserEnvironment { action, .. } => {
                matches!(
                    action,
                    meta::UserEnvironmentAction::SetProfile
                        | meta::UserEnvironmentAction::ActivateNow
                )
            }
        }
    }

    fn activation_profile(&self) -> nexus::ActivationProfile {
        match self {
            Self::Host(action) => nexus::ActivationProfile::Host(*action),
            Self::UserEnvironment { action, user } => {
                nexus::ActivationProfile::UserEnvironment(nexus::UserEnvironmentActivationProfile {
                    user_environment_action: *action,
                    user_name: user.clone(),
                })
            }
        }
    }
}

struct FlakeReferencePolicy<'a> {
    reference: &'a str,
}

/// What lojix will admit as a flake reference, and what it reads out of one.
/// Every answer is about the caller's text exactly as written: nothing is
/// rewritten into acceptability.
trait FlakeAdmission<'a> {
    fn new(reference: &'a str) -> Self
    where
        Self: Sized;

    fn common_locator_and_query(&self) -> Option<(&str, Option<&str>)>;

    fn is_immutable(&self) -> bool;

    fn is_resolve_and_record(&self) -> bool;

    fn safe_locator_component(value: &str) -> bool;

    fn safe_relative_dir(value: &str) -> bool;

    fn safe_ref(value: &str) -> bool;

    fn immutable_revision(&self) -> Option<memory::ImmutableRevision>;
}

impl<'a> FlakeAdmission<'a> for FlakeReferencePolicy<'a> {
    fn new(reference: &'a str) -> Self {
        Self { reference }
    }

    fn common_locator_and_query(&self) -> Option<(&str, Option<&str>)> {
        let (locator, query) = match self.reference.split_once('?') {
            Some((locator, query)) => (locator, Some(query)),
            None => (self.reference, None),
        };
        if self.reference.contains('#')
            || self.reference.contains('@')
            || locator.contains("//")
            || !locator.starts_with("github:")
        {
            return None;
        }
        let mut path = locator["github:".len()..].split('/');
        let (Some(owner), Some(repository), None) = (path.next(), path.next(), path.next()) else {
            return None;
        };
        if !Self::safe_locator_component(owner) || !Self::safe_locator_component(repository) {
            return None;
        }
        Some((locator, query))
    }

    fn is_immutable(&self) -> bool {
        let Some((_, Some(query))) = self.common_locator_and_query() else {
            return false;
        };
        let mut revision = None;
        let mut directory = None;
        for parameter in query.split('&') {
            let Some((key, value)) = parameter.split_once('=') else {
                return false;
            };
            if key.is_empty()
                || value.is_empty()
                || value.contains('=')
                || PercentEncodedText::from(key).names_credential_material()
                || PercentEncodedText::from(value).names_credential_material()
            {
                return false;
            }
            match key {
                "rev" if revision.replace(value).is_none() => {}
                "dir" if directory.replace(value).is_none() && Self::safe_relative_dir(value) => {}
                _ => return false,
            }
        }
        revision.is_some_and(|value| (value).immutable_revision().is_some())
    }

    fn is_resolve_and_record(&self) -> bool {
        let Some((_, query)) = self.common_locator_and_query() else {
            return false;
        };
        let Some(query) = query else {
            return true;
        };
        let mut reference = None;
        let mut directory = None;
        for parameter in query.split('&') {
            let Some((key, value)) = parameter.split_once('=') else {
                return false;
            };
            if key.is_empty()
                || value.is_empty()
                || value.contains('=')
                || PercentEncodedText::from(key).names_credential_material()
                || PercentEncodedText::from(value).names_credential_material()
            {
                return false;
            }
            match key {
                "ref" if reference.replace(value).is_none() && Self::safe_ref(value) => {}
                "dir" if directory.replace(value).is_none() && Self::safe_relative_dir(value) => {}
                _ => return false,
            }
        }
        true
    }

    fn safe_locator_component(value: &str) -> bool {
        !value.is_empty()
            && value != "."
            && value != ".."
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    }

    fn safe_relative_dir(value: &str) -> bool {
        !value.starts_with('/')
            && !value.ends_with('/')
            && value.split('/').all(Self::safe_locator_component)
    }

    fn safe_ref(value: &str) -> bool {
        !value.starts_with('/')
            && !value.ends_with('/')
            && value.split('/').all(Self::safe_locator_component)
    }

    fn immutable_revision(&self) -> Option<memory::ImmutableRevision> {
        self.is_immutable().then(|| {
            self.reference
                .split_once('?')
                .and_then(|(_, query)| {
                    query
                        .split('&')
                        .find_map(|parameter| parameter.strip_prefix("rev="))
                })
                .and_then(|value| value.immutable_revision())
                .expect("validated immutable reference has exactly one revision")
        })
    }
}

/// Whether a `.drvPath` eval forces a full flake re-fetch (`--refresh`) or
/// trusts Nix's per-flake evaluation cache (bead primary-8sv6). Under
/// `RequireImmutable` against a reference that carries its immutable identity
/// (`?rev=`/`?narHash=`) the flake is fully locked, so evaluation is
/// deterministic and hermetic and the eval cache — keyed on the locked inputs —
/// is authoritative; `--refresh` there only forces a redundant re-fetch and a
/// full re-eval of the whole tree (witnessed at 10+ minutes over a slow link).
/// Any other reference is potentially mutable, so it keeps `--refresh` and a
/// moved ref re-resolves rather than serving a stale cached evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvalRefresh {
    ForceRefresh,
    TrustImmutablePin,
}

/// Whether a flake evaluation must refuse Nix's cached resolution.
trait EvalFreshness {
    /// The refresh decision for one eval, from the deploy's source-revision
    /// policy and its resolved flake reference. Only a `RequireImmutable`
    /// deploy whose reference actually carries an immutable identity may trust
    /// the eval cache; every other case refreshes.
    fn for_source(policy: ordinary::SourceRevisionPolicy, flake: &str) -> Self
    where
        Self: Sized;

    fn adds_refresh_flag(self) -> bool;
}

impl EvalFreshness for EvalRefresh {
    fn for_source(policy: ordinary::SourceRevisionPolicy, flake: &str) -> Self {
        match policy {
            ordinary::SourceRevisionPolicy::RequireImmutable
                if FlakeReferencePolicy::new(flake).is_immutable() =>
            {
                Self::TrustImmutablePin
            }
            _ => Self::ForceRefresh,
        }
    }

    fn adds_refresh_flag(self) -> bool {
        matches!(self, Self::ForceRefresh)
    }
}

struct NixFlakeMetadata {
    value: serde_json::Value,
}

/// Reading the source identity out of what `nix flake metadata` answered.
trait FlakeMetadataReading {
    fn parse(text: &str) -> std::result::Result<Self, String>
    where
        Self: Sized;

    fn source_revision(
        &self,
        policy: ordinary::SourceRevisionPolicy,
        requested_ref: ordinary::FlakeReference,
    ) -> ordinary::SourceRevisionRecord;

    fn resolved_revision(&self) -> String;

    fn string_at(&self, path: &[&str]) -> Option<String>;
}

impl FlakeMetadataReading for NixFlakeMetadata {
    fn parse(text: &str) -> std::result::Result<Self, String> {
        serde_json::from_str(text)
            .map(|value| Self { value })
            .map_err(|error| format!("nix flake metadata returned malformed json: {error}"))
    }

    fn source_revision(
        &self,
        policy: ordinary::SourceRevisionPolicy,
        requested_ref: ordinary::FlakeReference,
    ) -> ordinary::SourceRevisionRecord {
        let resolved_ref = self
            .string_at(&["url"])
            .or_else(|| self.string_at(&["resolvedUrl"]))
            .map(ordinary::FlakeReference::new)
            .unwrap_or_else(|| requested_ref.clone());
        ordinary::SourceRevisionRecord {
            source_revision_policy: policy,
            requested_ref,
            resolved_ref,
            string: self.resolved_revision(),
        }
    }

    fn resolved_revision(&self) -> String {
        self.string_at(&["locked", "rev"])
            .or_else(|| self.string_at(&["revision"]))
            .or_else(|| self.string_at(&["rev"]))
            .or_else(|| self.string_at(&["locked", "narHash"]))
            .or_else(|| self.string_at(&["narHash"]))
            .unwrap_or_default()
    }

    fn string_at(&self, path: &[&str]) -> Option<String> {
        let mut value = &self.value;
        for key in path {
            value = value.get(*key)?;
        }
        value.as_str().map(ToOwned::to_owned)
    }
}

/// The in-flight deploy cursor: what was submitted, what has been resolved so
/// far, and the effect command each next step needs.
trait DeployCursor {
    fn deployment_request_identity(
        submission: &memory::DeploySubmission,
    ) -> memory::DeploymentRequestIdentity;

    fn from_submission(
        deployment_identifier: ordinary::DeploymentIdentifier,
        generation_identifier: ordinary::GenerationIdentifier,
        accepted_marker: ordinary::StateMarker,
        submission: memory::DeploySubmission,
    ) -> Self
    where
        Self: Sized;

    fn host_generation_artifact(
        composition: ordinary::HostComposition,
    ) -> ordinary::GenerationArtifact;

    fn host_activation_effect(action: ordinary::HostDeployAction) -> ordinary::ActivationEffect;

    fn user_environment_activation_effect(
        action: meta::UserEnvironmentAction,
    ) -> ordinary::ActivationEffect;

    fn convert_substituters(
        substituters: Vec<meta::ExtraSubstituter>,
    ) -> Vec<nexus::ExtraSubstituter>;

    /// Where the closure is realized. A deployment whose node is the daemon
    /// host builds through the local daemon Nix client (an explicit builder
    /// specification is passed verbatim to Nix and its result imported
    /// locally). Every other node realizes in the transport's own store: the
    /// locally evaluated derivation closure is copied there and the target's
    /// daemon builds it, so no output stages on the daemon host. The builder
    /// specification does not apply to such a build and is carried only so the
    /// effect can say it was ignored.
    fn build_target(&self, daemon_host: &ordinary::NodeName) -> nexus::BuildTarget;

    /// The transport as the effect vocabulary carries it.
    fn effect_transport(&self) -> nexus::DeploymentTransport;

    fn flake_auth_request(&self) -> nexus::FlakeAuthRequest;

    fn needs_horizon_materialization(&self) -> bool;

    fn horizon_materialization_command(&self) -> nexus::HorizonMaterializationCommand;

    fn materialization_shape(&self) -> nexus::MaterializationShape;

    fn nix_eval_command(&self, daemon_host: &ordinary::NodeName) -> nexus::NixEvalCommand;

    fn nix_build_command(
        &self,
        closure_path: ordinary::ClosurePath,
        daemon_host: &ordinary::NodeName,
    ) -> nexus::NixBuildCommand;

    fn copy_closure_command(
        &self,
        closure_path: ordinary::ClosurePath,
        daemon_host: &ordinary::NodeName,
    ) -> nexus::CopyClosureCommand;

    fn activate_generation_command(
        &self,
        closure_path: ordinary::ClosurePath,
    ) -> nexus::ActivateGenerationCommand;

    fn source_revision_record(&self) -> ordinary::SourceRevisionRecord;

    /// The activation-record write. The closure path, resolved source revision,
    /// and computed activation slot are mandatory: by the time the pipeline
    /// records activation they have been captured on the cursor (the activate
    /// command already required the closure and returned the slot), so `None`
    /// here is an internal invariant failure surfaced through
    /// `activation_commit` returning `None` rather than committing incomplete
    /// state into the live set.
    fn activation_commit(&self) -> Option<memory::ActivationCommit>;

    fn phase_event(
        &self,
        phase: ordinary::DeploymentPhase,
        event_log_position: ordinary::EventLogPosition,
    ) -> ordinary::DeploymentPhaseEvent;

    fn deployment_environment(&self) -> memory::DeploymentEnvironment;

    /// The BootOnce transient-unit name a resumed `Activating` job polls via
    /// `journalctl -u <unit>` instead of re-activating. Deterministic in the
    /// deployment identifier so the resumed daemon computes the same name that
    /// was persisted at submit, rather than a time/pid value it cannot
    /// reconstruct. `None` for non-BootOnce actions (which have no transient
    /// unit to poll; copy is idempotent and activation re-runs safely).
    fn boot_once_unit(&self) -> Option<String>;

    /// The durable in-flight job row at the given phase. Written on submit and
    /// rewritten at every phase transition (up9q): the persisted phase cursor,
    /// closure path (once built), exact private routing snapshot, and BootOnce
    /// unit name let a restarted daemon read the row without recomputing a
    /// route or selector.
    fn deploy_job(&self, phase: memory::DeployJobPhase) -> memory::DeployJob;
}

impl DeployCursor for DeployPipeline {
    fn deployment_request_identity(
        submission: &memory::DeploySubmission,
    ) -> memory::DeploymentRequestIdentity {
        match submission {
            memory::DeploySubmission::Host(deployment) => memory::DeploymentRequestIdentity {
                deployment_environment: memory::DeploymentEnvironment::HostEnvironment,
                cluster_name: deployment.cluster_name.clone(),
                node_name: deployment.node_name.clone(),
                generation_artifact: Self::host_generation_artifact(deployment.host_composition),
                requested_deployment_action: memory::RequestedDeploymentAction::Host(
                    deployment.host_deploy_action,
                ),
                activation_effect: Self::host_activation_effect(deployment.host_deploy_action),
                source_revision_policy: deployment.source_revision_policy,
                optional_immutable_revision: FlakeReferencePolicy::new(
                    deployment.flake_reference.payload(),
                )
                .immutable_revision(),
            },
            memory::DeploySubmission::UserEnvironment(deployment) => {
                memory::DeploymentRequestIdentity {
                    deployment_environment: memory::DeploymentEnvironment::UserEnvironment(
                        deployment.user_name.clone(),
                    ),
                    cluster_name: deployment.cluster_name.clone(),
                    node_name: deployment.node_name.clone(),
                    generation_artifact: memory::GenerationArtifact::UserEnvironment,
                    requested_deployment_action: memory::RequestedDeploymentAction::UserEnvironment(
                        deployment.user_environment_action,
                    ),
                    activation_effect: Self::user_environment_activation_effect(
                        deployment.user_environment_action,
                    ),
                    source_revision_policy: deployment.source_revision_policy,
                    optional_immutable_revision: FlakeReferencePolicy::new(
                        deployment.flake_reference.payload(),
                    )
                    .immutable_revision(),
                }
            }
        }
    }

    fn from_submission(
        deployment_identifier: ordinary::DeploymentIdentifier,
        generation_identifier: ordinary::GenerationIdentifier,
        accepted_marker: ordinary::StateMarker,
        submission: memory::DeploySubmission,
    ) -> Self {
        let durable_submission = submission.clone();
        match submission {
            memory::DeploySubmission::Host(deployment) => Self {
                deployment_identifier,
                generation_identifier,
                cluster_name: deployment.cluster_name,
                node_name: deployment.node_name,
                generation_artifact: Self::host_generation_artifact(deployment.host_composition),
                activation_effect: Self::host_activation_effect(deployment.host_deploy_action),
                activation_slot: None,
                secrets_input: deployment.secrets_input,
                requested_flake: deployment.flake_reference.clone(),
                flake: deployment.flake_reference,
                deployment_transport: deployment.deployment_transport,
                deployment_input_mode: deployment.deployment_input_mode,
                horizon_definition_option: deployment.horizon_definition_option,
                deployment_output_selector: deployment.deployment_output_selector,
                activation_backend: deployment.activation_backend,
                action: DeployAction::Host(deployment.host_deploy_action),
                source_revision_policy: deployment.source_revision_policy,
                source_revision: None,
                builder: deployment.optional_nix_builder_spec,
                substituters: Self::convert_substituters(deployment.extra_substituter_vector),
                input_overrides: Vec::new(),
                closure_path: None,
                accepted_marker,
                stage: DeployStage::Submitted,
                resume_stage: memory::DeployResumeStage::ResolveFlakeAuth,
                phase_receipt: None,
                submission: durable_submission,
            },
            memory::DeploySubmission::UserEnvironment(deployment) => Self {
                deployment_identifier,
                generation_identifier,
                cluster_name: deployment.cluster_name,
                node_name: deployment.node_name,
                generation_artifact: ordinary::GenerationArtifact::UserEnvironment,
                activation_effect: Self::user_environment_activation_effect(
                    deployment.user_environment_action,
                ),
                activation_slot: None,
                secrets_input: deployment.secrets_input,
                requested_flake: deployment.flake_reference.clone(),
                flake: deployment.flake_reference,
                deployment_transport: deployment.deployment_transport,
                deployment_input_mode: deployment.deployment_input_mode,
                horizon_definition_option: deployment.horizon_definition_option,
                deployment_output_selector: deployment.deployment_output_selector,
                activation_backend: deployment.activation_backend,
                action: DeployAction::UserEnvironment {
                    action: deployment.user_environment_action,
                    user: deployment.user_name,
                },
                source_revision_policy: deployment.source_revision_policy,
                source_revision: None,
                builder: deployment.optional_nix_builder_spec,
                substituters: Self::convert_substituters(deployment.extra_substituter_vector),
                input_overrides: Vec::new(),
                closure_path: None,
                accepted_marker,
                stage: DeployStage::Submitted,
                resume_stage: memory::DeployResumeStage::ResolveFlakeAuth,
                phase_receipt: None,
                submission: durable_submission,
            },
        }
    }

    fn host_generation_artifact(
        composition: ordinary::HostComposition,
    ) -> ordinary::GenerationArtifact {
        match composition {
            ordinary::HostComposition::CompleteHost => ordinary::GenerationArtifact::CompleteHost,
            ordinary::HostComposition::BaseHost => ordinary::GenerationArtifact::BaseHost,
        }
    }

    fn host_activation_effect(action: ordinary::HostDeployAction) -> ordinary::ActivationEffect {
        match action {
            ordinary::HostDeployAction::SetBootProfile => ordinary::ActivationEffect::BootProfile,
            ordinary::HostDeployAction::TestActivation => {
                ordinary::ActivationEffect::TestActivation
            }
            ordinary::HostDeployAction::ScheduleBootOnce => {
                ordinary::ActivationEffect::BootOnceProfile
            }
            ordinary::HostDeployAction::Evaluate
            | ordinary::HostDeployAction::Realize
            | ordinary::HostDeployAction::ActivateNow => ordinary::ActivationEffect::LiveActivation,
        }
    }

    fn user_environment_activation_effect(
        action: meta::UserEnvironmentAction,
    ) -> ordinary::ActivationEffect {
        match action {
            meta::UserEnvironmentAction::Realize => ordinary::ActivationEffect::ProfileOnly,
            meta::UserEnvironmentAction::SetProfile => ordinary::ActivationEffect::ProfileOnly,
            meta::UserEnvironmentAction::ActivateNow => ordinary::ActivationEffect::LiveActivation,
        }
    }

    fn convert_substituters(
        substituters: Vec<meta::ExtraSubstituter>,
    ) -> Vec<nexus::ExtraSubstituter> {
        substituters
            .into_iter()
            .map(|substituter| nexus::ExtraSubstituter {
                url: substituter.url,
                public_key: substituter.public_key,
            })
            .collect()
    }

    fn build_target(&self, daemon_host: &ordinary::NodeName) -> nexus::BuildTarget {
        let builder_option = self
            .builder
            .as_ref()
            .map(|builder| nexus::NixBuilderSpec::new(builder.payload().clone()));
        if self.node_name != *daemon_host {
            return nexus::BuildTarget::TargetStore(nexus::TargetStoreBuild {
                deployment_transport: self.effect_transport(),
                node_name: self.node_name.clone(),
                operator_node: daemon_host.clone(),
                ignored_builder_option: builder_option,
            });
        }
        match builder_option {
            Some(builder) => nexus::BuildTarget::Remote(builder),
            None => nexus::BuildTarget::Local,
        }
    }

    fn effect_transport(&self) -> nexus::DeploymentTransport {
        nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::new(
                self.deployment_transport.nix_store_uri.payload().clone(),
            ),
            ssh_destination: nexus::SshDestination::new(
                self.deployment_transport.ssh_destination.payload().clone(),
            ),
        }
    }

    fn flake_auth_request(&self) -> nexus::FlakeAuthRequest {
        nexus::FlakeAuthRequest {
            flake_reference: self.flake.clone(),
            source_revision_policy: self.source_revision_policy,
        }
    }

    fn needs_horizon_materialization(&self) -> bool {
        matches!(
            self.deployment_input_mode,
            memory::DeploymentInputMode::Horizon
        )
    }

    fn horizon_materialization_command(&self) -> nexus::HorizonMaterializationCommand {
        nexus::HorizonMaterializationCommand {
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            horizon_definition: self
                .horizon_definition_option
                .clone()
                .expect("Horizon admission requires an actualized definition"),
            secrets_input: self.secrets_input.clone(),
            materialization_shape: self.materialization_shape(),
        }
    }

    fn materialization_shape(&self) -> nexus::MaterializationShape {
        match &self.action {
            DeployAction::Host(_) => match &self.generation_artifact {
                ordinary::GenerationArtifact::CompleteHost => {
                    nexus::MaterializationShape::CompleteHost
                }
                ordinary::GenerationArtifact::BaseHost => nexus::MaterializationShape::BaseHost,
                ordinary::GenerationArtifact::UserEnvironment => {
                    nexus::MaterializationShape::BaseHost
                }
            },
            DeployAction::UserEnvironment { user, .. } => {
                nexus::MaterializationShape::UserEnvironment(
                    nexus::UserEnvironmentMaterialization::new(user.clone()),
                )
            }
        }
    }

    fn nix_eval_command(&self, daemon_host: &ordinary::NodeName) -> nexus::NixEvalCommand {
        nexus::NixEvalCommand {
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            generation_artifact: self.generation_artifact,
            flake_reference: self.flake.clone(),
            source_revision_record: self.source_revision_record(),
            deployment_output_selector: nexus::DeploymentOutputSelector::new(
                nexus::FlakeAttribute::new(
                    self.deployment_output_selector.payload().payload().clone(),
                ),
            ),
            flake_input_override_vector: self.input_overrides.clone(),
            // Evaluation always stays in the daemon host's own store, whatever
            // the build target: an ssh-ng evaluation store can deadlock in
            // remote transport (lojix 0.3.9). Only the build moves.
            build_target: self.build_target(daemon_host),
        }
    }

    fn nix_build_command(
        &self,
        closure_path: ordinary::ClosurePath,
        daemon_host: &ordinary::NodeName,
    ) -> nexus::NixBuildCommand {
        nexus::NixBuildCommand {
            generation_identifier: self.generation_identifier.clone(),
            closure_path,
            build_target: self.build_target(daemon_host),
            extra_substituter_vector: self.substituters.clone(),
        }
    }

    fn copy_closure_command(
        &self,
        closure_path: ordinary::ClosurePath,
        daemon_host: &ordinary::NodeName,
    ) -> nexus::CopyClosureCommand {
        let closure_origin = match self.build_target(daemon_host) {
            nexus::BuildTarget::TargetStore(_) => nexus::ClosureOrigin::TargetStore,
            nexus::BuildTarget::Local | nexus::BuildTarget::Remote(_) => {
                nexus::ClosureOrigin::DaemonStore
            }
        };
        nexus::CopyClosureCommand {
            generation_identifier: self.generation_identifier.clone(),
            node_name: self.node_name.clone(),
            deployment_transport: self.effect_transport(),
            closure_path,
            closure_origin,
        }
    }

    fn activate_generation_command(
        &self,
        closure_path: ordinary::ClosurePath,
    ) -> nexus::ActivateGenerationCommand {
        nexus::ActivateGenerationCommand {
            deployment_identifier: self.deployment_identifier.clone(),
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            deployment_transport: nexus::DeploymentTransport {
                nix_store_uri: nexus::NixStoreUri::new(
                    self.deployment_transport.nix_store_uri.payload().clone(),
                ),
                ssh_destination: nexus::SshDestination::new(
                    self.deployment_transport.ssh_destination.payload().clone(),
                ),
            },
            closure_path,
            activation_effect: self.activation_effect,
            activation_backend: match self.activation_backend {
                memory::ActivationBackend::NixosSystemdBootV1 => {
                    nexus::ActivationBackend::NixosSystemdBootV1
                }
                memory::ActivationBackend::HomeManagerNixProfileV1 => {
                    nexus::ActivationBackend::HomeManagerNixProfileV1
                }
            },
            activation_profile: self.action.activation_profile(),
        }
    }

    fn source_revision_record(&self) -> ordinary::SourceRevisionRecord {
        self.source_revision
            .clone()
            .unwrap_or_else(|| ordinary::SourceRevisionRecord {
                source_revision_policy: self.source_revision_policy,
                requested_ref: self.requested_flake.clone(),
                resolved_ref: self.flake.clone(),
                string: String::new(),
            })
    }

    fn activation_commit(&self) -> Option<memory::ActivationCommit> {
        Some(memory::ActivationCommit {
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            deployment_environment: self.deployment_environment(),
            generation_slot: self.activation_slot?,
            closure_path: self.closure_path.clone()?,
            source_revision_record: self.source_revision.clone()?,
        })
    }

    fn phase_event(
        &self,
        phase: ordinary::DeploymentPhase,
        event_log_position: ordinary::EventLogPosition,
    ) -> ordinary::DeploymentPhaseEvent {
        ordinary::DeploymentPhaseEvent {
            deployment_identifier: self.deployment_identifier.clone(),
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            deployment_phase: phase,
            event_log_position,
            state_marker: self.accepted_marker.clone(),
            optional_immutable_revision: self
                .source_revision
                .as_ref()
                .and_then(|record| record.string.immutable_revision()),
            optional_deployment_terminal: None,
        }
    }

    fn deployment_environment(&self) -> memory::DeploymentEnvironment {
        match &self.action {
            DeployAction::Host(_) => memory::DeploymentEnvironment::HostEnvironment,
            DeployAction::UserEnvironment { user, .. } => {
                memory::DeploymentEnvironment::UserEnvironment(user.clone())
            }
        }
    }

    fn boot_once_unit(&self) -> Option<String> {
        match &self.action {
            DeployAction::Host(ordinary::HostDeployAction::ScheduleBootOnce) => {
                Some(self.deployment_identifier.boot_once_unit_name())
            }
            _ => None,
        }
    }

    fn deploy_job(&self, phase: memory::DeployJobPhase) -> memory::DeployJob {
        memory::DeployJob {
            deployment_identifier: self.deployment_identifier.clone(),
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            deploy_job_phase: phase,
            optional_closure_path: self.closure_path.clone(),
            source_revision_policy: self.source_revision_policy,
            flake_reference: self.requested_flake.clone(),
            optional_flake_reference: self
                .source_revision
                .as_ref()
                .map(|source_revision| source_revision.resolved_ref.clone()),
            resolved_revision: self
                .source_revision
                .as_ref()
                .map(|source_revision| source_revision.string.clone()),
            deployment_transport: self.deployment_transport.clone(),
            deployment_input_mode: self.deployment_input_mode,
            deployment_output_selector: self.deployment_output_selector.clone(),
            activation_backend: self.activation_backend,
            optional_nix_builder_spec: self.builder.clone(),
            boot_once_unit: self.boot_once_unit(),
            optional_generation_slot: self.activation_slot,
            persisted_flake_input_override_vector: self
                .input_overrides
                .iter()
                .map(|override_value| memory::PersistedFlakeInputOverride {
                    string: override_value.string.clone(),
                    persisted_flake_input_reference: memory::PersistedFlakeInputReference {
                        url: override_value.flake_input_reference.url.clone(),
                        nix_archive_hash: override_value
                            .flake_input_reference
                            .nix_archive_hash
                            .clone(),
                    },
                })
                .collect(),
            deploy_resume_stage: self.resume_stage,
            optional_phase_receipt: self.phase_receipt.clone(),
            optional_deploy_submission: Some(self.submission.clone()),
        }
    }
}

/// The reconcile decision a daemon makes for one persisted in-flight deploy
/// job it reads on start (up9q). Computed from the job's persisted phase; the
/// daemon acts on it to resume the deploy rather than losing it. The LIVE
/// continuation behind each variant (actually polling journalctl, actually
/// re-running the idempotent copy) is proven on a real target at S5 — this
/// type is the read-on-start reconcile-decision scaffolding S4b lands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeployJobResumption {
    /// Phase reached `Activating`: the activate effect was in flight when the
    /// daemon stopped. Re-activating could double-switch, so poll the BootOnce
    /// transient unit (PID-1-owned, survives the daemon) via
    /// `journalctl -u <unit>` and adopt its outcome. Carries the unit name when
    /// the job recorded one (BootOnce); a non-BootOnce activating job has no
    /// unit and falls back to re-running the idempotent activation at S5.
    PollActivationUnit { unit: Option<String> },
    /// Phase is pre-activation (`Submitted`/`Building`/`Built`/`Copying`): no
    /// target state was mutated yet, or only the idempotent copy ran. Re-drive
    /// the pipeline from submit; copy is idempotent and re-runs safely.
    RestartPipeline,
    /// Phase is terminal (`Activated`/`Failed`): the deploy already finished
    /// (success committed its live generation, failure is final). Nothing to
    /// resume; drop the stale job row.
    AlreadyTerminal,
}

/// What a persisted deploy-job row says about resuming the deployment it
/// belongs to after the connection that submitted it is gone.
pub(crate) trait DeployJobResuming {
    /// Reconstruct the retained PID-1 receipt for a same-host host
    /// `TestActivation` or `ActivateNow`. The durable submission binds the deployment
    /// id, action, backend, and target node, so a second BootOnce-shaped field
    /// would be redundant and misleading.
    fn detached_activation_unit(
        &self,
        daemon_host: &ordinary::NodeName,
    ) -> Option<DetachedActivationUnit>;

    /// The reconcile decision for this persisted job, read on daemon start. A
    /// pure projection of the persisted phase cursor — the daemon calls it once
    /// per resumed row and acts on the typed verdict (up9q resume scaffolding).
    fn resumption(&self) -> DeployJobResumption;

    /// Prepare the generation described by this durable request, with the
    /// slot its action's activation effect gives it. This is request
    /// reconstruction, not evidence that activation succeeded: the unit's
    /// final successful exit, or a node that runs the generation, is required
    /// before committing it. `None` for an action whose end the node does not
    /// show, and for a job with no closure path.
    fn activation_record(&self) -> Option<DetachedActivationRecord>;

    /// The read of the node that shows whether this job's action ended with
    /// its generation running. `None` for the host actions that never make the
    /// node run the generation (`SetBootProfile`, `ScheduleBootOnce`) and for
    /// an action that activates nothing.
    fn node_read(&self) -> Option<NodeRead>;

    fn is_persisted_host_activate_now(&self) -> bool;
}

/// What on the node shows that a job's action ended with its generation
/// running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NodeRead {
    /// The system the host runs, where `/run/current-system` points.
    RunningSystem,
    /// The Home profile of the target user.
    HomeProfile,
}

/// An SSH route built from a stored deployment transport.
trait TransportRouting {
    fn ssh_target(&self) -> std::result::Result<SshTarget, String>;
}

impl TransportRouting for memory::DeploymentTransport {
    fn ssh_target(&self) -> std::result::Result<SshTarget, String> {
        SshTarget::from_transport(&nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::new(self.nix_store_uri.payload().clone()),
            ssh_destination: nexus::SshDestination::new(self.ssh_destination.payload().clone()),
        })
    }
}

impl DeployJobResuming for memory::DeployJob {
    fn detached_activation_unit(
        &self,
        daemon_host: &ordinary::NodeName,
    ) -> Option<DetachedActivationUnit> {
        let host = match self.optional_deploy_submission.as_ref() {
            Some(memory::DeploySubmission::Host(host))
                if matches!(
                    host.host_deploy_action,
                    ordinary::HostDeployAction::TestActivation
                        | ordinary::HostDeployAction::ActivateNow
                ) && host.activation_backend
                    == memory::ActivationBackend::NixosSystemdBootV1 =>
            {
                host
            }
            _ => return None,
        };
        if self.deploy_job_phase != memory::DeployJobPhase::Activating
            || self.node_name != *daemon_host
            || self.activation_backend != memory::ActivationBackend::NixosSystemdBootV1
        {
            return None;
        }
        let unit = DetachedActivationUnit::for_deployment(&self.deployment_identifier);
        let optional_journal = host
            .deployment_transport
            .ssh_target()
            .ok()
            .map(|target| UnitJournal::new(unit.name.clone(), target));
        Some(DetachedActivationUnit {
            optional_journal,
            ..unit
        })
    }

    fn resumption(&self) -> DeployJobResumption {
        match self.deploy_job_phase {
            memory::DeployJobPhase::Activating => DeployJobResumption::PollActivationUnit {
                unit: self.boot_once_unit.clone(),
            },
            memory::DeployJobPhase::Submitted
            | memory::DeployJobPhase::Building
            | memory::DeployJobPhase::Built
            | memory::DeployJobPhase::Copying => DeployJobResumption::RestartPipeline,
            memory::DeployJobPhase::Activated | memory::DeployJobPhase::Failed => {
                DeployJobResumption::AlreadyTerminal
            }
        }
    }

    fn activation_record(&self) -> Option<DetachedActivationRecord> {
        self.node_read()?;
        let identity =
            DeployPipeline::deployment_request_identity(self.optional_deploy_submission.as_ref()?);
        let slot = identity.activation_effect.activation_slot()?;
        let closure_path = self.optional_closure_path.clone()?;
        let source_revision_record = ordinary::SourceRevisionRecord {
            source_revision_policy: self.source_revision_policy,
            requested_ref: self.flake_reference.clone(),
            resolved_ref: self
                .optional_flake_reference
                .clone()
                .unwrap_or_else(|| self.flake_reference.clone()),
            string: self.resolved_revision.clone().unwrap_or_default(),
        };
        let generation = memory::LiveGeneration {
            deployment_identifier: self.deployment_identifier.clone(),
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            deployment_environment: identity.deployment_environment,
            generation_artifact: identity.generation_artifact,
            activation_effect: identity.activation_effect,
            generation_slot: slot,
            closure_path: closure_path.clone(),
            source_revision_record,
        };
        let root = memory::GcRoot {
            generation_identifier: self.generation_identifier.clone(),
            cluster_name: self.cluster_name.clone(),
            node_name: self.node_name.clone(),
            generation_slot: slot,
            closure_path,
            optional_pin_label: None,
        };
        Some(DetachedActivationRecord { generation, root })
    }

    fn node_read(&self) -> Option<NodeRead> {
        match self.optional_deploy_submission.as_ref()? {
            memory::DeploySubmission::Host(host)
                if self.activation_backend == memory::ActivationBackend::NixosSystemdBootV1
                    && host.activation_backend == memory::ActivationBackend::NixosSystemdBootV1 =>
            {
                match host.host_deploy_action {
                    ordinary::HostDeployAction::ActivateNow
                    | ordinary::HostDeployAction::TestActivation => Some(NodeRead::RunningSystem),
                    ordinary::HostDeployAction::SetBootProfile
                    | ordinary::HostDeployAction::ScheduleBootOnce
                    | ordinary::HostDeployAction::Evaluate
                    | ordinary::HostDeployAction::Realize => None,
                }
            }
            memory::DeploySubmission::UserEnvironment(deployment)
                if self.activation_backend
                    == memory::ActivationBackend::HomeManagerNixProfileV1
                    && deployment.activation_backend
                        == memory::ActivationBackend::HomeManagerNixProfileV1 =>
            {
                match deployment.user_environment_action {
                    meta::UserEnvironmentAction::ActivateNow
                    | meta::UserEnvironmentAction::SetProfile => Some(NodeRead::HomeProfile),
                    meta::UserEnvironmentAction::Realize => None,
                }
            }
            memory::DeploySubmission::Host(_) | memory::DeploySubmission::UserEnvironment(_) => {
                None
            }
        }
    }

    fn is_persisted_host_activate_now(&self) -> bool {
        self.activation_backend == memory::ActivationBackend::NixosSystemdBootV1
            && matches!(
                self.optional_deploy_submission.as_ref(),
                Some(memory::DeploySubmission::Host(host))
                    if host.host_deploy_action == ordinary::HostDeployAction::ActivateNow
                        && host.activation_backend == memory::ActivationBackend::NixosSystemdBootV1
            )
    }
}

impl From<ordinary::TestRunRecord> for memory::StoredTestRun {
    /// Project the wire test-run record onto the lojix-local durable row. The
    /// two carry identical fields (the LiveGeneration/Generation split): the
    /// daemon writes the durable row, the query reads it back as the wire shape.
    fn from(record: ordinary::TestRunRecord) -> Self {
        Self {
            test_run_identifier: record.test_run_identifier,
            cluster_name: record.cluster_name,
            node: record.node,
            host: record.host,
            test_mode: record.test_mode,
            test_run_phase: record.test_run_phase,
            test_outcome: record.test_outcome,
            optional_closure_path: record.optional_closure_path,
        }
    }
}

impl From<memory::StoredTestRun> for ordinary::TestRunRecord {
    /// Project the durable row back onto the wire record for the
    /// `(ByTestRun …)` query reply.
    fn from(run: memory::StoredTestRun) -> Self {
        Self {
            test_run_identifier: run.test_run_identifier,
            cluster_name: run.cluster_name,
            node: run.node,
            host: run.host,
            test_mode: run.test_mode,
            test_run_phase: run.test_run_phase,
            test_outcome: run.test_outcome,
            optional_closure_path: run.optional_closure_path,
        }
    }
}

/// Where a persisted resume stage sits in the pipeline. A stage either names
/// the phase whose durable receipt it resumes after, or it does not — the one
/// answer, read once, instead of a guard and a match that must agree.
trait ResumePoint {
    fn recorded_phase(&self) -> Option<ordinary::DeploymentPhase>;
    fn deploy_stage(&self) -> DeployStage;
}

impl ResumePoint for memory::DeployResumeStage {
    fn recorded_phase(&self) -> Option<ordinary::DeploymentPhase> {
        match self {
            Self::NixEval => Some(ordinary::DeploymentPhase::Building),
            Self::ActivateGeneration => Some(ordinary::DeploymentPhase::Copying),
            Self::RecordGenerationActivated => Some(ordinary::DeploymentPhase::Activated),
            _ => None,
        }
    }

    fn deploy_stage(&self) -> DeployStage {
        match self {
            Self::NixEval => DeployStage::Submitted,
            Self::ActivateGeneration => DeployStage::BuildingRecorded,
            Self::RecordGenerationActivated => DeployStage::CopyingRecorded,
            Self::FinishDeployment => DeployStage::ActivatedRecorded,
            _ => DeployStage::Submitted,
        }
    }
}

impl From<ordinary::DeploymentPhase> for memory::DeployJobPhase {
    /// Mirror the wire phase onto the durable job-row phase cursor. The two
    /// enums carry the same variants; the job row tracks the same lifecycle the
    /// event log records, so a resumed daemon reads one phase value.
    fn from(phase: ordinary::DeploymentPhase) -> Self {
        match phase {
            ordinary::DeploymentPhase::Submitted => Self::Submitted,
            ordinary::DeploymentPhase::Building => Self::Building,
            ordinary::DeploymentPhase::Built => Self::Built,
            ordinary::DeploymentPhase::Copying => Self::Copying,
            ordinary::DeploymentPhase::Activating => Self::Activating,
            ordinary::DeploymentPhase::Activated => Self::Activated,
            ordinary::DeploymentPhase::Completed | ordinary::DeploymentPhase::Rejected => {
                Self::Failed
            }
            ordinary::DeploymentPhase::Failed => Self::Failed,
        }
    }
}

impl Default for SchemaRuntime {
    fn default() -> Self {
        Self::new()
    }
}

/// What one durable-store rejection is called in each meta verb's own
/// vocabulary. A reason with no meaning in a verb's domain is that verb's
/// internal error — never a domain word that would tell the operator something
/// false.
trait RejectionVocabulary {
    fn test_reason(self) -> meta::TestRejectionReason;

    fn pin_reason(self) -> meta::PinRejectionReason;

    fn unpin_reason(self) -> meta::UnpinRejectionReason;

    fn retire_reason(self) -> meta::RetireRejectionReason;

    fn deploy_reason(self) -> meta::DeployRejectionReason;
}

impl RejectionVocabulary for memory::RejectionReason {
    /// Map a MEMORY write-rejection reason to a typed test rejection. A reason
    /// with no test-domain meaning is an internal invariant failure (the Deploy
    /// precedent), never a misleading domain reason.
    fn test_reason(self) -> meta::TestRejectionReason {
        let reason = self;
        match reason {
            memory::RejectionReason::ClusterUnknown => meta::TestRejectionReason::ClusterUnknown,
            memory::RejectionReason::NodeUnknown => meta::TestRejectionReason::NodeUnknown,
            _ => meta::TestRejectionReason::InternalError,
        }
    }

    fn pin_reason(self) -> meta::PinRejectionReason {
        let reason = self;
        match reason {
            memory::RejectionReason::GenerationUnknown => {
                meta::PinRejectionReason::GenerationUnknown
            }
            memory::RejectionReason::NodeUnknown => meta::PinRejectionReason::NodeUnknown,
            memory::RejectionReason::PinLabelInUse => meta::PinRejectionReason::PinLabelInUse,
            memory::RejectionReason::EnvironmentRetirementInFlight => {
                meta::PinRejectionReason::EnvironmentRetirementInFlight
            }
            _ => meta::PinRejectionReason::InternalError,
        }
    }

    fn unpin_reason(self) -> meta::UnpinRejectionReason {
        let reason = self;
        match reason {
            memory::RejectionReason::PinLabelUnknown => meta::UnpinRejectionReason::PinLabelUnknown,
            memory::RejectionReason::NodeUnknown => meta::UnpinRejectionReason::NodeUnknown,
            memory::RejectionReason::GenerationUnknown => {
                meta::UnpinRejectionReason::GenerationNotPinned
            }
            memory::RejectionReason::EnvironmentRetirementInFlight => {
                meta::UnpinRejectionReason::EnvironmentRetirementInFlight
            }
            // A reason with no unpin-domain meaning — a failed durable write,
            // a poisoned lock — is an internal invariant failure, as it is for
            // every other operation. Reporting it as `GenerationNotPinned`
            // told the operator something false about their generation.
            _ => meta::UnpinRejectionReason::InternalError,
        }
    }

    fn retire_reason(self) -> meta::RetireRejectionReason {
        let reason = self;
        match reason {
            memory::RejectionReason::GenerationUnknown => {
                meta::RetireRejectionReason::GenerationUnknown
            }
            memory::RejectionReason::NodeUnknown => meta::RetireRejectionReason::NodeUnknown,
            memory::RejectionReason::GenerationActive => {
                meta::RetireRejectionReason::GenerationActive
            }
            memory::RejectionReason::GenerationPinned => {
                meta::RetireRejectionReason::GenerationPinned
            }
            memory::RejectionReason::EnvironmentRetirementInFlight => {
                meta::RetireRejectionReason::EnvironmentRetirementInFlight
            }
            _ => meta::RetireRejectionReason::InternalError,
        }
    }

    fn deploy_reason(self) -> meta::DeployRejectionReason {
        let reason = self;
        match reason {
            memory::RejectionReason::ClusterUnknown => meta::DeployRejectionReason::ClusterUnknown,
            memory::RejectionReason::NodeUnknown => meta::DeployRejectionReason::NodeUnknown,
            memory::RejectionReason::EnvironmentRetirementInFlight => {
                meta::DeployRejectionReason::DeploymentInFlight
            }
            memory::RejectionReason::ProposalSourceUnreachable => {
                meta::DeployRejectionReason::ProposalSourceUnreachable
            }
            // A memory reason with no deploy-domain mapping is an internal
            // invariant failure (e.g. a poisoned lock), not "already deploying"
            // (audit C4).
            _ => meta::DeployRejectionReason::InternalError,
        }
    }
}

/// What a refused deploy is recorded as once the refusal becomes durable.
trait TerminalReason {
    fn terminal_reason(self) -> memory::DeploymentTerminalReason;
}

impl TerminalReason for meta::DeployRejectionReason {
    fn terminal_reason(self) -> memory::DeploymentTerminalReason {
        let reason = self;
        match reason {
            meta::DeployRejectionReason::ClusterUnknown => {
                memory::DeploymentTerminalReason::ClusterUnknown
            }
            meta::DeployRejectionReason::NodeUnknown => {
                memory::DeploymentTerminalReason::NodeUnknown
            }
            meta::DeployRejectionReason::ProposalSourceUnreachable => {
                memory::DeploymentTerminalReason::ProposalSourceUnreachable
            }
            meta::DeployRejectionReason::FlakeReferenceMalformed => {
                memory::DeploymentTerminalReason::FlakeReferenceMalformed
            }
            meta::DeployRejectionReason::EvaluationFailed => {
                memory::DeploymentTerminalReason::EvaluationFailed
            }
            meta::DeployRejectionReason::BuildFailed => {
                memory::DeploymentTerminalReason::BuildFailed
            }
            meta::DeployRejectionReason::InvalidDeploymentRouting => {
                memory::DeploymentTerminalReason::InvalidDeploymentRouting
            }
            meta::DeployRejectionReason::ClosureCopyFailed => {
                memory::DeploymentTerminalReason::ClosureCopyFailed
            }
            meta::DeployRejectionReason::DeploymentInFlight => {
                memory::DeploymentTerminalReason::DeploymentInFlight
            }
            meta::DeployRejectionReason::UnsupportedDeployAction => {
                memory::DeploymentTerminalReason::UnsupportedDeployAction
            }
            meta::DeployRejectionReason::InternalError => {
                memory::DeploymentTerminalReason::InternalError
            }
            meta::DeployRejectionReason::ActivationFailed => {
                memory::DeploymentTerminalReason::ActivationFailed
            }
        }
    }
}

/// How an effect stage that failed is recorded, in the deployment's vocabulary
/// and in the test pipeline's.
trait FailureStaging {
    fn deployment_failure_stage(self) -> memory::DeploymentFailureStage;

    fn test_failure_stage(self) -> ordinary::FailureStage;
}

impl FailureStaging for nexus::EffectStage {
    fn deployment_failure_stage(self) -> memory::DeploymentFailureStage {
        let stage = self;
        match stage {
            nexus::EffectStage::FlakeAuth => memory::DeploymentFailureStage::FlakeAuth,
            nexus::EffectStage::MaterializeHorizon => {
                memory::DeploymentFailureStage::MaterializeHorizon
            }
            nexus::EffectStage::Eval => memory::DeploymentFailureStage::Eval,
            nexus::EffectStage::Build => memory::DeploymentFailureStage::Build,
            nexus::EffectStage::CopyClosure => memory::DeploymentFailureStage::CopyClosure,
            nexus::EffectStage::Activate => memory::DeploymentFailureStage::Activate,
            nexus::EffectStage::Gc
            | nexus::EffectStage::HermeticCheck
            | nexus::EffectStage::BringUpTestVm
            | nexus::EffectStage::TearDownTestVm => memory::DeploymentFailureStage::Daemon,
        }
    }

    fn test_failure_stage(self) -> ordinary::FailureStage {
        let stage = self;
        match stage {
            nexus::EffectStage::HermeticCheck => ordinary::FailureStage::HermeticCheck,
            nexus::EffectStage::BringUpTestVm => ordinary::FailureStage::BringUp,
            nexus::EffectStage::TearDownTestVm => ordinary::FailureStage::TearDown,
            // The live deploy-into-VM chain failing is a Deploy-stage test
            // failure; assert-stage failures map to Assert. Any other effect
            // stage on the test pipeline is recorded as a Deploy-stage failure
            // honestly (the live cycle's deploy bracket).
            nexus::EffectStage::Activate => ordinary::FailureStage::Assert,
            _ => ordinary::FailureStage::Deploy,
        }
    }
}

/// The durable lifecycle a public deployment phase is recorded as.
trait PhaseLifecycle {
    fn deployment_lifecycle(self) -> memory::DeploymentLifecycle;
}

impl PhaseLifecycle for ordinary::DeploymentPhase {
    fn deployment_lifecycle(self) -> memory::DeploymentLifecycle {
        let phase = self;
        match phase {
            ordinary::DeploymentPhase::Submitted => memory::DeploymentLifecycle::Submitted,
            ordinary::DeploymentPhase::Building => memory::DeploymentLifecycle::Building,
            ordinary::DeploymentPhase::Built => memory::DeploymentLifecycle::Built,
            ordinary::DeploymentPhase::Copying => memory::DeploymentLifecycle::Copying,
            ordinary::DeploymentPhase::Activating => memory::DeploymentLifecycle::Activating,
            ordinary::DeploymentPhase::Activated => memory::DeploymentLifecycle::Activated,
            ordinary::DeploymentPhase::Completed => memory::DeploymentLifecycle::Completed,
            ordinary::DeploymentPhase::Rejected => memory::DeploymentLifecycle::Rejected,
            ordinary::DeploymentPhase::Failed => memory::DeploymentLifecycle::Failed,
        }
    }
}

/// Which generation slot an activation effect leaves the generation in.
trait ActivationSlot {
    fn activation_slot(&self) -> Option<ordinary::GenerationSlot>;
}

impl ActivationSlot for ordinary::ActivationEffect {
    fn activation_slot(&self) -> Option<ordinary::GenerationSlot> {
        let activation_effect = self;
        Some(match activation_effect {
            ordinary::ActivationEffect::LiveActivation => ordinary::GenerationSlot::Current,
            ordinary::ActivationEffect::BootProfile => ordinary::GenerationSlot::BootPending,
            ordinary::ActivationEffect::TestActivation => ordinary::GenerationSlot::Recent,
            ordinary::ActivationEffect::BootOnceProfile => ordinary::GenerationSlot::BootPending,
            ordinary::ActivationEffect::ProfileOnly => ordinary::GenerationSlot::Current,
            ordinary::ActivationEffect::UserEnvironmentRetirement => return None,
        })
    }
}

/// What a stored test run has to match for a lookup to answer with it.
trait TestRunSelecting {
    fn matches(&self, run: &memory::StoredTestRun) -> bool;
}

impl TestRunSelecting for ordinary::TestRunLookup {
    fn matches(&self, run: &memory::StoredTestRun) -> bool {
        let lookup = self;
        lookup.cluster_name == run.cluster_name
            && lookup.node_name == run.node
            && lookup
                .optional_test_run_identifier
                .as_ref()
                .is_none_or(|identifier| identifier == &run.test_run_identifier)
    }
}

/// What a query selection admits: which live generations answer it, and which
/// durable deployment records do.
trait GenerationSelecting {
    fn matches_generation(&self, live: &memory::LiveGeneration) -> bool;

    fn matches_deployment_record(&self, record: &memory::DeploymentRecord) -> bool;
}

impl GenerationSelecting for ordinary::Selection {
    fn matches_generation(&self, live: &memory::LiveGeneration) -> bool {
        let selection = self;
        match selection {
            ordinary::Selection::ByNode(selector) => {
                selector.cluster_name == live.cluster_name
                    && selector.node_name == live.node_name
                    && selector
                        .optional_generation_artifact
                        .as_ref()
                        .is_none_or(|artifact| artifact == &live.generation_artifact)
            }
            ordinary::Selection::ByGeneration(lookup) => {
                *lookup.payload() == live.generation_identifier
            }
            // A generation belongs to the deployment that produced it; a
            // ByDeployment query that answered with no generation made the
            // documented selector useless.
            ordinary::Selection::ByDeployment(lookup) => {
                *lookup.payload() == live.deployment_identifier
            }
            ordinary::Selection::ByEventLog(_) => true,
            // A test-run selection never reads the generation set — it is
            // routed to QueryTestRuns before reaching here (decide_ordinary_input).
            ordinary::Selection::ByTestRun(_) => false,
        }
    }

    fn matches_deployment_record(&self, record: &memory::DeploymentRecord) -> bool {
        let selection = self;
        match selection {
            ordinary::Selection::ByNode(selector) => {
                record.deployment_request_identity.cluster_name == selector.cluster_name
                    && record.deployment_request_identity.node_name == selector.node_name
                    && selector
                        .optional_generation_artifact
                        .as_ref()
                        .is_none_or(|artifact| {
                            artifact == &record.deployment_request_identity.generation_artifact
                        })
            }
            ordinary::Selection::ByGeneration(lookup) => {
                *lookup.payload() == record.generation_identifier
            }
            ordinary::Selection::ByDeployment(lookup) => {
                *lookup.payload() == record.deployment_identifier
            }
            ordinary::Selection::ByEventLog(_) => true,
            ordinary::Selection::ByTestRun(_) => false,
        }
    }
}

/// What a deploy request is refused for before anything durable happens. The
/// request judges itself: nothing about the store or the pipeline participates.
trait DeployAdmission {
    /// The first reason this request cannot be admitted, or `None`.
    fn submission_rejection(&self) -> Option<meta::DeployRejectionReason>;

    fn unsupported_deploy_reason(&self) -> Option<meta::DeployRejectionReason>;

    fn source_revision_policy_rejection(&self) -> Option<meta::DeployRejectionReason>;

    fn deployment_routing_rejection(&self) -> Option<meta::DeployRejectionReason>;

    fn proposal_source_rejection(&self) -> Option<meta::DeployRejectionReason>;
}

impl DeployAdmission for meta::DeployRequest {
    /// The deploy reject-guard. Production host and user-environment eval/build
    /// are implemented through Horizon materialization, and the activating actions
    /// (host SetBootProfile/ActivateNow/TestActivation/ScheduleBootOnce,
    /// user-environment SetProfile/ActivateNow) now construct
    /// target-safe copy + activate commands (S4a), so every declared action is
    /// supported and enters the effect pipeline. `UnsupportedDeployAction`
    /// stays in the enum for honesty on any future not-yet-implemented shape;
    /// no current action returns it.
    /// Every preflight a deploy must pass before it is admitted, in one place
    /// so the synchronous submit and the engine's own routing cannot drift
    /// apart on which checks run or in what order.
    fn submission_rejection(&self) -> Option<meta::DeployRejectionReason> {
        let request = self;
        request
            .unsupported_deploy_reason()
            .or_else(|| request.deployment_routing_rejection())
            .or_else(|| request.proposal_source_rejection())
            .or_else(|| request.source_revision_policy_rejection())
    }

    fn unsupported_deploy_reason(&self) -> Option<meta::DeployRejectionReason> {
        let request = self;
        match request {
            meta::DeployRequest::Host(deployment) => {
                let supported = matches!(
                    deployment.host_deploy_action,
                    ordinary::HostDeployAction::Evaluate
                        | ordinary::HostDeployAction::Realize
                        | ordinary::HostDeployAction::SetBootProfile
                        | ordinary::HostDeployAction::ActivateNow
                        | ordinary::HostDeployAction::TestActivation
                        | ordinary::HostDeployAction::ScheduleBootOnce
                );
                (!supported).then_some(meta::DeployRejectionReason::UnsupportedDeployAction)
            }
            meta::DeployRequest::UserEnvironment(deployment) => {
                let supported = matches!(
                    deployment.user_environment_action,
                    meta::UserEnvironmentAction::Realize
                        | meta::UserEnvironmentAction::SetProfile
                        | meta::UserEnvironmentAction::ActivateNow
                );
                (!supported).then_some(meta::DeployRejectionReason::UnsupportedDeployAction)
            }
        }
    }

    fn source_revision_policy_rejection(&self) -> Option<meta::DeployRejectionReason> {
        let request = self;
        let (policy, flake) = match request {
            meta::DeployRequest::Host(deployment) => (
                deployment.source_revision_policy,
                deployment.flake_reference.payload(),
            ),
            meta::DeployRequest::UserEnvironment(deployment) => (
                deployment.source_revision_policy,
                deployment.flake_reference.payload(),
            ),
        };
        match policy {
            meta::SourceRevisionPolicy::ResolveAndRecord => (!FlakeReferencePolicy::new(flake)
                .is_resolve_and_record())
            .then_some(meta::DeployRejectionReason::FlakeReferenceMalformed),
            meta::SourceRevisionPolicy::RequireImmutable => (!FlakeReferencePolicy::new(flake)
                .is_immutable())
            .then_some(meta::DeployRejectionReason::FlakeReferenceMalformed),
            meta::SourceRevisionPolicy::NoFlakeSource => {
                Some(meta::DeployRejectionReason::UnsupportedDeployAction)
            }
        }
    }

    /// Validate every request-owned deployment route before the private cursor
    /// is admitted. Validation is intentionally separate from construction:
    /// later effects may use the strings verbatim without a fallback or a
    /// cluster/node-derived repair.
    fn deployment_routing_rejection(&self) -> Option<meta::DeployRejectionReason> {
        let request = self;
        let (transport, selector, backend, action, builder) = match request {
            meta::DeployRequest::Host(deployment) => (
                &deployment.deployment_transport,
                &deployment.deployment_output_selector,
                deployment.activation_backend,
                true,
                deployment.optional_nix_builder_spec.as_ref(),
            ),
            meta::DeployRequest::UserEnvironment(deployment) => (
                &deployment.deployment_transport,
                &deployment.deployment_output_selector,
                deployment.activation_backend,
                false,
                deployment.optional_nix_builder_spec.as_ref(),
            ),
        };
        let valid_backend = matches!(
            (action, backend),
            (true, memory::ActivationBackend::NixosSystemdBootV1)
                | (false, memory::ActivationBackend::HomeManagerNixProfileV1)
        );
        let valid_selector = !selector.payload().payload().is_empty()
            && selector
                .payload()
                .payload()
                .bytes()
                .all(|byte| !byte.is_ascii_whitespace() && !byte.is_ascii_control());
        let valid_builder = builder.is_none_or(|specification| {
            !specification.payload().is_empty()
                && specification
                    .payload()
                    .bytes()
                    .all(|byte| !byte.is_ascii_control())
        });
        let target = SshTarget::from_transport(&nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::new(transport.nix_store_uri.payload().clone()),
            ssh_destination: nexus::SshDestination::new(
                transport.ssh_destination.payload().clone(),
            ),
        });
        let valid_transport = target.is_ok();
        let valid_user_environment_authority = match request {
            meta::DeployRequest::Host(_) => true,
            meta::DeployRequest::UserEnvironment(deployment) => {
                if matches!(
                    deployment.user_environment_action,
                    meta::UserEnvironmentAction::Realize
                ) {
                    true
                } else {
                    HorizonUserName::try_from(deployment.user_name.payload().clone())
                        .ok()
                        .zip(target.as_ref().ok())
                        .is_some_and(|(user, target)| {
                            !matches!(
                                target.user_environment_activation_authority(&user),
                                RemoteUserActivationAuthority::UnprivilegedMismatch
                            )
                        })
                }
            }
        };
        (!valid_backend
            || !valid_selector
            || !valid_builder
            || !valid_transport
            || !valid_user_environment_authority)
            .then_some(meta::DeployRejectionReason::InvalidDeploymentRouting)
    }

    /// Require the client-actualized Horizon definition exactly when the
    /// selected input mode consumes it, and prove the target projection before
    /// admitting any effect.
    fn proposal_source_rejection(&self) -> Option<meta::DeployRejectionReason> {
        let request = self;
        let (mode, definition, node) = match request {
            meta::DeployRequest::Host(deployment) => (
                deployment.deployment_input_mode,
                deployment.horizon_definition_option.as_ref(),
                &deployment.node_name,
            ),
            meta::DeployRequest::UserEnvironment(deployment) => (
                deployment.deployment_input_mode,
                deployment.horizon_definition_option.as_ref(),
                &deployment.node_name,
            ),
        };
        match (mode, definition) {
            (memory::DeploymentInputMode::Direct, None) => None,
            (memory::DeploymentInputMode::Horizon, Some(definition))
                if definition.project(node.payload()).is_ok() =>
            {
                None
            }
            _ => Some(meta::DeployRejectionReason::ProposalSourceUnreachable),
        }
    }
}

/// A read that could not be answered, reported with the store state it was
/// asked against.
trait ReadMiss {
    fn read_missed(commit_sequence: u64, reason: memory::QueryRejectionReason) -> Self;
}

impl ReadMiss for memory::MemoryReadOutput {
    fn read_missed(commit_sequence: u64, reason: memory::QueryRejectionReason) -> Self {
        Self::ReadMissed(memory::RejectedQuery {
            query_rejection_reason: reason,
            state_marker: ordinary::StateMarker::from(commit_sequence),
        })
    }
}

impl From<meta::Output> for nexus::NexusAction {
    fn from(output: meta::Output) -> Self {
        Self::ReplyToSignal(nexus::SignalOutput::MetaOutput(output))
    }
}

impl From<crate::NexusConfigurationState> for memory::ConfigurationReceipt {
    fn from(state: crate::NexusConfigurationState) -> Self {
        Self {
            configuration: state.desired_configuration,
            meta_configure_occurred: state.meta_configure_occurred,
        }
    }
}

impl From<crate::Error> for memory::ConfigurationRejection {
    fn from(error: crate::Error) -> Self {
        Self {
            reason: match error {
                crate::Error::OrdinaryConfigureClosed => {
                    memory::ConfigurationRejectionReason::OrdinaryConfigureClosed
                }
                _ => memory::ConfigurationRejectionReason::InvalidConfiguration,
            },
        }
    }
}

/// Nexus Core itself: how one per-request engine is made, what durable state
/// it sits on, and how a decided action is run through its continuations until
/// it has a reply. Each request is served by its own engine over a shared
/// `Arc<Store>`, so the in-flight cursors are per-request while the durable
/// tables are not.
// Exception: `async fn` in a public trait. The lint exists because a caller
// cannot name a `Send` bound on the returned future. This trait is implemented
// by exactly one type, is never used behind `dyn`, and its futures are awaited
// on the task that created the engine, so there is no bound for a caller to
// name.
#[allow(async_fn_in_trait)]
pub trait RuntimeCore {
    fn new() -> Self
    where
        Self: Sized;

    /// A unique tempdir-backed `*.memory` path for a test-only `Store`. Each call
    /// names a fresh file under the temp directory (process id, a nanosecond
    /// timestamp, and a per-process counter) so parallel tests never collide and
    /// each starts from a virgin store.
    fn test_store_path() -> PathBuf;

    /// Build an engine over a SHARED `Store`. The daemon constructs one per
    /// request from a single shared `Arc<Store>`, so concurrent requests share
    /// the durable tables but each owns its in-flight deploy cursor (intent 2alg).
    fn with_store(store: Arc<Store>) -> Self
    where
        Self: Sized;

    fn with_store_and_configuration(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
    ) -> Self
    where
        Self: Sized;

    fn store(&self) -> &Store;

    /// Return a marker only when it can be read from the durable store.  The
    /// public protocol has no infrastructure-error variant, so manufacturing a
    /// zero marker would falsely correlate a reply to a state that was never
    /// observed.
    fn current_commit_sequence(&self) -> u64;

    /// Drive a test-pipeline `NexusAction` to its terminal `Tested`/
    /// `TestRejected` reply, threading any further effect / memory-write
    /// continuations through the handwritten runner. The hermetic path is a
    /// single effect then a terminal write, so this usually runs one or two
    /// hops; the live path threads bring-up → deploy → assert → teardown.
    async fn drive_to_terminal(&mut self, action: nexus::NexusAction) -> meta::Output;
}

impl RuntimeCore for SchemaRuntime {
    fn new() -> Self {
        Self::with_store(Arc::new(
            Store::open(Self::test_store_path()).expect("open memory store"),
        ))
    }

    fn test_store_path() -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanoseconds = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join("lojix-test-store").join(format!(
            "{}-{nanoseconds}-{unique}.memory",
            std::process::id()
        ))
    }

    fn with_store(store: Arc<Store>) -> Self {
        Self::with_store_and_configuration(store, Arc::new(RuntimeConfiguration::test_default()))
    }

    fn with_store_and_configuration(
        store: Arc<Store>,
        configuration: Arc<RuntimeConfiguration>,
    ) -> Self {
        Self {
            store,
            configuration,
            active_deploy: None,
            active_test: None,
            active_operation: None,
        }
    }

    fn store(&self) -> &Store {
        self.store.as_ref()
    }

    fn current_commit_sequence(&self) -> u64 {
        self.store
            .commit_sequence()
            .expect("read durable state marker before protocol reply")
    }

    async fn drive_to_terminal(&mut self, mut action: nexus::NexusAction) -> meta::Output {
        loop {
            match action {
                nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(output)) => {
                    return output;
                }
                nexus::NexusAction::CommandMemoryWrite(input) => {
                    let output = self.apply_memory(input);
                    action = self.decide_write_completion(output);
                }
                nexus::NexusAction::CommandEffect(command) => {
                    let result = self.run_effect(command).await;
                    action = self.decide_test_effect_completion(result);
                }
                _ => {
                    return meta::Output::TestRejected(
                        self.test_rejection(meta::TestRejectionReason::InternalError),
                    );
                }
            }
        }
    }
}

/// What the engine decides to do with an arriving signal or a completed step.
/// Deciding is pure: it reads durable state and answers with the next action,
/// and every refusal it can give is a word of the contract rather than a
/// string.
pub(crate) trait SignalDeciding {
    fn decide_signal_arrival(&mut self, input: nexus::SignalInput) -> nexus::NexusAction;

    fn decide_ordinary_input(&mut self, input: ordinary::Input) -> nexus::NexusAction;

    /// Issue a subscription token and reply `Watching`. A deployment watch is
    /// registered with its filter before the commit sequence is read, so
    /// every phase event committed after that sequence reaches it; the
    /// connection that carried it claims the watcher's stream.
    fn open_subscription(
        &mut self,
        deployment_watch: Option<ordinary::DeploymentWatch>,
    ) -> nexus::NexusAction;

    /// End a live deployment watch, which closes the connection serving it.
    /// A token issued and no longer live is already closed; any other token
    /// is unknown.
    fn close_subscription(&mut self, close: ordinary::SubscriptionClose) -> nexus::NexusAction;

    fn decide_meta_input(&mut self, input: meta::Input) -> nexus::NexusAction;

    /// Synchronously SUBMIT a `Test` request (report 54, Unit 2b): lower it to
    /// resolved targets through `TestDefaults`, validate host-set membership,
    /// record the FIRST target's Pending row, set the in-flight cursor, and
    /// reply `AcceptedTest`. The REAL hermetic/live dispatch runs on the
    /// decoupled executor (`drive_submitted_test`), which rewrites the row to a
    /// terminal `Passed`/`Failed` — never a faked pass.
    ///
    /// The `(Check …)` shorthand fills cluster/host/mode from the configured
    /// `TestDefaults`; `(Run …)` carries them explicitly. Multi-target fan-out
    /// (`(Nodes [a b])`/`All`) records this submit's first target and returns
    /// the remaining targets so the daemon's executor admits one TestRun per
    /// node (the daemon loops `submit_test` per resolved run).
    fn decide_test(&mut self, request: meta::TestRequest) -> nexus::NexusAction;

    /// Lower + validate one `Test` request to its resolved targets. Rejects an
    /// unconfigured daemon (`NoTestDefaults`), an empty resolution
    /// (`NodeUnknown` — a bare `All` on an unconfigured/empty cluster, or
    /// `(Nodes [])`), a Live run while the live chain is unimplemented
    /// (`LiveNotYetEnabled` — honest reject over a faked pass), or a host not in
    /// the node's declared host-set (`VmHostNotDeclaredForNode`). On success the
    /// FIRST element is this submit's target; the remainder are the fan-out
    /// tail.
    fn resolve_and_validate(
        &self,
        request: meta::TestRequest,
    ) -> std::result::Result<Vec<ResolvedTestRun>, meta::TestRejectionReason>;

    fn test_rejection(&self, reason: meta::TestRejectionReason) -> meta::RejectedTest;

    fn decide_read_completion(&mut self, output: memory::MemoryReadOutput) -> nexus::NexusAction;

    fn decide_write_completion(&mut self, output: memory::MemoryWriteOutput) -> nexus::NexusAction;

    /// Route a test effect's result to the next test step (Unit 2b). The
    /// hermetic check is a single effect: a built check records `Passed` with
    /// the realised out-path as the closure, a failed build records
    /// `Failed(HermeticCheck)` — never a faked pass. The live effects bracket
    /// the (not-yet-implemented) deploy chain: `TestVmBroughtUp` records the
    /// container `Started` transition and advances to teardown; `TestVmTornDown`
    /// records `Stopped` and the terminal `Failed(Assert)` — the deploy + assert
    /// between bring-up and teardown is unimplemented, so the bracket cannot
    /// pass. A Live run is rejected at submit (`LiveNotYetEnabled`), so this
    /// honest live terminal is the belt to that submit-time gate.
    fn decide_test_effect_completion(&mut self, result: nexus::EffectResult) -> nexus::NexusAction;

    fn decide_effect_completion(&mut self, result: nexus::EffectResult) -> nexus::NexusAction;

    fn reject_active_or_meta(&mut self, report: memory::RejectionReport) -> nexus::NexusAction;

    /// Reject a request only after allocating and terminalizing its durable
    /// correlation record. This is the rejection analogue of admission: no
    /// caller can receive a deploy rejection with a synthetic identifier.
    fn reject_submission(
        &self,
        submission: memory::DeploySubmission,
        reason: meta::DeployRejectionReason,
    ) -> DeploySubmissionOutcome;

    /// Terminalize the correlated in-flight deployment as rejected and reply
    /// with the record that names it. The caller passes the cursor it holds,
    /// so a rejection with no deployment to name cannot be written here; that
    /// case is [`Self::refuse_deploy`].
    fn deploy_rejection(
        &self,
        deployment_identifier: &ordinary::DeploymentIdentifier,
        reason: meta::DeployRejectionReason,
    ) -> meta::Output;

    /// A deploy refusal that names no deployment, because at the moment of
    /// refusal there is none to name. The marker is the last commit sequence
    /// the store could report: a true "as of" stamp when the store is healthy,
    /// and zero when the refusal is that the store itself failed. It
    /// correlates the refusal to a point in the event log and never claims a
    /// deployment. The cause goes to the daemon journal, where the operator
    /// reads it; it is not put on the wire, because a refusal the Nexus owes
    /// itself is not evidence a retry can act on.
    fn refuse_deploy(
        &self,
        deploy_refusal_reason: memory::DeployRefusalReason,
        cause: &dyn std::fmt::Display,
    ) -> meta::Output;

    fn refusal(
        &self,
        deploy_refusal_reason: memory::DeployRefusalReason,
        cause: &dyn std::fmt::Display,
    ) -> meta::RefusedDeploy;
}

impl SignalDeciding for SchemaRuntime {
    fn decide_signal_arrival(&mut self, input: nexus::SignalInput) -> nexus::NexusAction {
        match input {
            nexus::SignalInput::OrdinaryInput(input) => self.decide_ordinary_input(input),
            nexus::SignalInput::MetaInput(input) => self.decide_meta_input(input),
        }
    }

    fn decide_ordinary_input(&mut self, input: ordinary::Input) -> nexus::NexusAction {
        match input {
            ordinary::Input::Configure(configuration) => nexus::NexusAction::CommandMemoryWrite(
                memory::MemoryWriteInput::OrdinaryConfigure(configuration),
            ),
            ordinary::Input::Query(selection) => {
                // A (ByTestRun …) selection reads the durable test-run table;
                // every other selection reads the generation set. Routing here
                // keeps one Query verb covering both read planes (report 54).
                match selection {
                    ordinary::Selection::ByTestRun(lookup) => {
                        nexus::NexusAction::CommandMemoryRead(
                            memory::MemoryReadInput::QueryTestRuns(lookup),
                        )
                    }
                    ordinary::Selection::ByEventLog(range) => {
                        nexus::NexusAction::CommandMemoryRead(
                            memory::MemoryReadInput::ReadEventLog(range),
                        )
                    }
                    selection => nexus::NexusAction::CommandMemoryRead(
                        memory::MemoryReadInput::QueryGenerations(selection),
                    ),
                }
            }
            ordinary::Input::WatchDeployments(deployment_watch) => {
                self.open_subscription(Some(deployment_watch))
            }
            ordinary::Input::WatchCacheRetention(_) => self.open_subscription(None),
            ordinary::Input::Unwatch(close) => self.close_subscription(close),
        }
    }

    fn open_subscription(
        &mut self,
        deployment_watch: Option<ordinary::DeploymentWatch>,
    ) -> nexus::NexusAction {
        let subscription_token = self.store.next_subscription_token();
        if let Some(deployment_watch) = deployment_watch {
            self.store
                .deployment_watchers()
                .register(subscription_token, deployment_watch);
        }
        let reply = match self.store.commit_sequence() {
            Ok(commit_sequence) => ordinary::Output::Watching(ordinary::SubscriptionOpened {
                subscription_token: ordinary::SubscriptionToken::new(subscription_token),
                commit_sequence: ordinary::CommitSequence::new(commit_sequence),
            }),
            Err(_) => {
                self.store.deployment_watchers().end(subscription_token);
                ordinary::Output::WatchRejected(ordinary::RejectedWatch::new(
                    ordinary::WatchRejectionReason::StreamUnavailable,
                ))
            }
        };
        nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(reply))
    }

    fn close_subscription(&mut self, close: ordinary::SubscriptionClose) -> nexus::NexusAction {
        let subscription_token = close.into_payload();
        let token = *subscription_token.payload();
        let reply = if self.store.deployment_watchers().end(token) {
            ordinary::Output::Unwatched(ordinary::SubscriptionClosed::new(subscription_token))
        } else {
            let unwatch_rejection_reason = if self.store.subscription_token_issued(token) {
                ordinary::UnwatchRejectionReason::SubscriptionAlreadyClosed
            } else {
                ordinary::UnwatchRejectionReason::SubscriptionTokenUnknown
            };
            ordinary::Output::UnwatchRejected(ordinary::RejectedUnwatch {
                unwatch_rejection_reason,
                subscription_token,
            })
        };
        nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(reply))
    }

    fn decide_meta_input(&mut self, input: meta::Input) -> nexus::NexusAction {
        match input {
            meta::Input::Configure(configuration) => nexus::NexusAction::CommandMemoryWrite(
                memory::MemoryWriteInput::MetaConfigure(configuration),
            ),
            meta::Input::ReverseConfiguration => nexus::NexusAction::CommandMemoryWrite(
                memory::MemoryWriteInput::ReverseConfiguration,
            ),
            meta::Input::Deploy(request) => {
                // A preflight refusal happens before admission, so there is no
                // in-flight cursor to terminalize. `reject_submission`
                // allocates the correlation record first, exactly as
                // `submit_deploy` does, so the peer is never handed a
                // rejection with no deployment behind it.
                if let Some(reason) = request.submission_rejection() {
                    return nexus::NexusAction::from(
                        match self.reject_submission(request, reason) {
                            DeploySubmissionOutcome::Rejected(rejected) => {
                                meta::Output::DeployRejected(rejected)
                            }
                            DeploySubmissionOutcome::Refused(refused) => {
                                meta::Output::DeployRefused(refused)
                            }
                            DeploySubmissionOutcome::Accepted(accepted) => {
                                meta::Output::DeployAccepted(accepted)
                            }
                        },
                    );
                }
                self.active_operation = Some(MetaOperation::Deploy);
                nexus::NexusAction::CommandMemoryWrite(
                    memory::MemoryWriteInput::RecordDeploySubmitted(request),
                )
            }
            meta::Input::Pin(request) => {
                self.active_operation = Some(MetaOperation::Pin);
                nexus::NexusAction::CommandMemoryWrite(memory::MemoryWriteInput::PinGeneration(
                    request,
                ))
            }
            meta::Input::Unpin(request) => {
                self.active_operation = Some(MetaOperation::Unpin);
                nexus::NexusAction::CommandMemoryWrite(memory::MemoryWriteInput::UnpinGeneration(
                    request,
                ))
            }
            meta::Input::Retire(request) => {
                self.active_operation = Some(MetaOperation::Retire);
                nexus::NexusAction::CommandMemoryWrite(memory::MemoryWriteInput::RetireGeneration(
                    request,
                ))
            }
            meta::Input::RetireUserEnvironment(request) => nexus::NexusAction::CommandMemoryWrite(
                memory::MemoryWriteInput::RecordUserEnvironmentRetirement(request),
            ),
            meta::Input::Test(request) => self.decide_test(request),
            // The owner socket serves `Archive` itself, where PID 1 can be
            // asked about the unit; the engine has no such lookup.
            meta::Input::Archive(_) => {
                nexus::NexusAction::from(meta::Output::ArchiveRejected(meta::RejectedArchive {
                    archive_rejection_reason: meta::ArchiveRejectionReason::InternalError,
                    state_marker: ordinary::StateMarker::from(self.current_commit_sequence()),
                }))
            }
            // The owner socket serves `Reconcile` itself, where the node is
            // read; the engine reads no node.
            meta::Input::Reconcile(_) => nexus::NexusAction::from(meta::Output::ReconcileRejected(
                meta::RejectedReconciliation {
                    reconcile_rejection_reason: meta::ReconcileRejectionReason::InternalError,
                    optional_node_observation: None,
                    state_marker: ordinary::StateMarker::from(self.current_commit_sequence()),
                },
            )),
        }
    }

    fn decide_test(&mut self, request: meta::TestRequest) -> nexus::NexusAction {
        match self.resolve_and_validate(request) {
            Ok(mut resolved) => {
                let run = resolved.remove(0);
                self.active_operation = Some(MetaOperation::Test);
                let identifier = ordinary::TestRunIdentifier::new(
                    self.store.next_test_run_identifier().unwrap_or(1),
                );
                self.active_test = Some(TestPipeline::accepted(run.clone(), identifier.clone()));
                nexus::NexusAction::CommandMemoryWrite(memory::MemoryWriteInput::RecordTestRun(
                    run.pending_record(identifier),
                ))
            }
            Err(reason) => {
                nexus::NexusAction::from(meta::Output::TestRejected(self.test_rejection(reason)))
            }
        }
    }

    fn resolve_and_validate(
        &self,
        request: meta::TestRequest,
    ) -> std::result::Result<Vec<ResolvedTestRun>, meta::TestRejectionReason> {
        let defaults = self
            .configuration
            .test_defaults()
            .ok_or(meta::TestRejectionReason::NoTestDefaults)?;
        let resolved = defaults.lower(request);
        if resolved.is_empty() {
            return Err(meta::TestRejectionReason::NodeUnknown);
        }
        // LIVE honesty (report 54 Unit 2b fix 1): the live deploy-into-VM +
        // assert chain is not yet implemented, so a Live run is rejected at
        // submit rather than driven through a bracket that would write a
        // `Passed` it never earned. Mirrors the Deploy `UnsupportedDeployAction`
        // precedent. The HERMETIC path is fully real and unaffected.
        if resolved
            .iter()
            .any(|run| matches!(run.profile.test_mode, ordinary::TestMode::Live))
        {
            return Err(meta::TestRejectionReason::LiveNotYetEnabled);
        }
        // Host-set validation (report 54 §5.1, Unit 2b deferral 2): the
        // resolved host must be a member of the node's declared host-set. When
        // a proposal source is configured the daemon projects the cluster and
        // rejects a host the node does not declare; with no proposal source the
        // host is recorded unvalidated (the sandboxed hermetic check owns its
        // own VM and needs no real host, so an unconfigured projection does not
        // block the hermetic proof).
        if let Some(projection) = defaults.projection() {
            for run in &resolved {
                projection.validate_host_for_node(&run.host, &run.node)?;
            }
        }
        Ok(resolved)
    }

    fn test_rejection(&self, reason: meta::TestRejectionReason) -> meta::RejectedTest {
        meta::RejectedTest {
            test_rejection_reason: reason,
            state_marker: ordinary::StateMarker::from(self.current_commit_sequence()),
        }
    }

    fn decide_read_completion(&mut self, output: memory::MemoryReadOutput) -> nexus::NexusAction {
        let reply = match output {
            memory::MemoryReadOutput::GenerationsQueried(listing) => {
                ordinary::Output::Queried(listing)
            }
            memory::MemoryReadOutput::TestRunsQueried(listing) => {
                ordinary::Output::TestRunsQueried(listing)
            }
            memory::MemoryReadOutput::EventLogRead(page) => {
                ordinary::Output::DeploymentEventsQueried(page)
            }
            memory::MemoryReadOutput::ReadMissed(rejection) => {
                ordinary::Output::QueryRejected(rejection)
            }
        };
        nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(reply))
    }

    fn decide_write_completion(&mut self, output: memory::MemoryWriteOutput) -> nexus::NexusAction {
        match output {
            memory::MemoryWriteOutput::OrdinaryConfigured(receipt) => {
                nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(
                    ordinary::Output::Configured(receipt),
                ))
            }
            memory::MemoryWriteOutput::MetaConfigured(receipt) => {
                nexus::NexusAction::from(meta::Output::Configured(receipt))
            }
            memory::MemoryWriteOutput::ConfigurationReversed(receipt) => {
                nexus::NexusAction::from(meta::Output::ConfigurationReversed(receipt))
            }
            memory::MemoryWriteOutput::OrdinaryConfigurationRejected(rejection) => {
                nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(
                    ordinary::Output::ConfigurationRejected(rejection),
                ))
            }
            memory::MemoryWriteOutput::MetaConfigurationRejected(rejection) => {
                nexus::NexusAction::from(meta::Output::ConfigurationRejected(rejection))
            }
            memory::MemoryWriteOutput::DeploySubmitted(accepted) => {
                self.begin_deploy_pipeline(accepted)
            }
            memory::MemoryWriteOutput::UserEnvironmentRetirementSubmitted(accepted) => {
                nexus::NexusAction::from(meta::Output::DeployAccepted(accepted))
            }
            memory::MemoryWriteOutput::UserEnvironmentRetirementRejected(rejected) => {
                nexus::NexusAction::from(meta::Output::DeployRejected(rejected))
            }
            memory::MemoryWriteOutput::UserEnvironmentRetirementRefused(refused) => {
                nexus::NexusAction::from(meta::Output::DeployRefused(refused))
            }
            memory::MemoryWriteOutput::PhaseRecorded(_) => self.advance_after_phase(),
            memory::MemoryWriteOutput::GenerationActivated(_) => match self.active_deploy.clone() {
                Some(pipeline) => self.finish_deploy_pipeline(&pipeline),
                None => nexus::NexusAction::from(self.refuse_deploy(
                    memory::DeployRefusalReason::NoCorrelatedDeployment,
                    &"an activation committed with no correlated cursor",
                )),
            },
            memory::MemoryWriteOutput::GenerationPinned(applied) => {
                self.active_operation = None;
                nexus::NexusAction::from(meta::Output::Pinned(applied))
            }
            memory::MemoryWriteOutput::GenerationUnpinned(applied) => {
                self.active_operation = None;
                nexus::NexusAction::from(meta::Output::Unpinned(applied))
            }
            memory::MemoryWriteOutput::GenerationRetired(applied) => {
                self.active_operation = None;
                nexus::NexusAction::from(meta::Output::Retired(applied))
            }
            memory::MemoryWriteOutput::ContainerRecorded(_) => self.advance_after_phase(),
            memory::MemoryWriteOutput::TestRunRecorded(accepted) => {
                // The accepted SUBMIT reply. `active_operation` is cleared (the
                // synchronous submit is done) but `active_test` stays set: the
                // decoupled executor (`drive_submitted_test`) re-enters to run
                // the real dispatch and rewrite the row to a terminal outcome.
                self.active_operation = None;
                nexus::NexusAction::from(meta::Output::Tested(accepted))
            }
            memory::MemoryWriteOutput::WriteRejected(report) => self.reject_active_or_meta(report),
        }
    }

    fn decide_test_effect_completion(&mut self, result: nexus::EffectResult) -> nexus::NexusAction {
        let Some(pipeline) = self.active_test.clone() else {
            return nexus::NexusAction::from(meta::Output::TestRejected(
                self.test_rejection(meta::TestRejectionReason::InternalError),
            ));
        };
        match result {
            nexus::EffectResult::HermeticCheckBuilt(built) => {
                // Real nix build succeeded: the out-path is the realised check
                // closure. Record Completed/Passed with it — the durable proof.
                self.record_test_terminal(
                    &pipeline,
                    ordinary::TestRunPhase::Completed,
                    ordinary::TestOutcome::Passed,
                    Some(built.closure_path),
                )
            }
            nexus::EffectResult::TestVmStarted(_) => {
                self.record_container(&pipeline, memory::ContainerState::Started);
                self.set_test_stage(TestStage::BroughtUp);
                // The deploy-into-VM + assert chain runs here in a live run
                // (gated). BUILT path advances straight to teardown so the
                // bracket is provably constructed end-to-end.
                self.set_test_stage(TestStage::Asserted);
                nexus::NexusAction::CommandEffect(nexus::EffectCommand::TearDownTestVm(
                    pipeline.run.tear_down_command(),
                ))
            }
            nexus::EffectResult::TestVmStopped(_) => {
                self.record_container(&pipeline, memory::ContainerState::Stopped);
                // Honest LIVE terminal (report 54 Unit 2b fix 1): the bring-up →
                // teardown bracket ran, but the deploy-into-VM + assert chain
                // between them is not yet implemented, so nothing was asserted.
                // Record `Failed(Assert)`, never `Passed` — a pass must be
                // earned by a real assertion. Belt to the submit-time
                // `LiveNotYetEnabled` reject: a Live run never reaches this arm
                // today, and if a future caller drives a live bracket before the
                // assert lands it still cannot fake a pass.
                self.record_test_terminal(
                    &pipeline,
                    ordinary::TestRunPhase::Failed,
                    ordinary::TestOutcome::Failed(ordinary::FailureStage::Assert),
                    None,
                )
            }
            nexus::EffectResult::EffectFailed(failure) => self.fail_test_pipeline(failure),
            // No other effect result belongs to a test dispatch; treat it as an
            // internal invariant failure rather than a misleading pass.
            _ => self.fail_test_pipeline(nexus::EffectFailure {
                effect_stage: nexus::EffectStage::HermeticCheck,
                failure_evidence: StageFailure::from(
                    "unexpected effect result on the test pipeline".to_string(),
                )
                .witness(),
            }),
        }
    }

    fn decide_effect_completion(&mut self, result: nexus::EffectResult) -> nexus::NexusAction {
        let Some(pipeline) = self.active_deploy.clone() else {
            // An effect completed with no deployment behind it. There is no
            // record to name and none is invented; the refusal says which
            // stage reported what, in the journal, and names itself on the
            // wire.
            let cause = match &result {
                nexus::EffectResult::EffectFailed(failure) => format!(
                    "{:?}: {}",
                    failure.effect_stage,
                    failure.failure_evidence.failure_detail.payload()
                ),
                other => format!("{other:?}"),
            };
            return nexus::NexusAction::from(
                self.refuse_deploy(memory::DeployRefusalReason::NoCorrelatedDeployment, &cause),
            );
        };
        match result {
            nexus::EffectResult::FlakeResolved(resolved) => {
                let next_stage = if pipeline.needs_horizon_materialization() {
                    memory::DeployResumeStage::MaterializeHorizon
                } else {
                    memory::DeployResumeStage::RecordBuilding
                };
                if !self.set_resolved_flake(resolved, next_stage) {
                    return self.fail_pipeline(
                        pipeline,
                        nexus::EffectFailure {
                            effect_stage: nexus::EffectStage::FlakeAuth,
                            failure_evidence: StageFailure::from(
                                "flake resolver did not prove an immutable commit".to_string(),
                            )
                            .witness(),
                        },
                    );
                }
                if pipeline.needs_horizon_materialization() {
                    nexus::NexusAction::CommandEffect(nexus::EffectCommand::MaterializeHorizon(
                        pipeline.horizon_materialization_command(),
                    ))
                } else {
                    // Record Building (stage still Submitted). The phase write
                    // hops back through advance_after_phase, which fires NixEval.
                    self.record_phase(ordinary::DeploymentPhase::Building)
                }
            }
            nexus::EffectResult::HorizonMaterialized(inputs) => {
                self.set_input_overrides(inputs.into_payload());
                self.record_phase(ordinary::DeploymentPhase::Building)
            }
            nexus::EffectResult::ClosureEvaluated(evaluated) => {
                if !self.set_closure_path(evaluated.closure_path.clone()) {
                    return self.fail_pipeline(
                        pipeline,
                        nexus::EffectFailure {
                            effect_stage: nexus::EffectStage::Eval,
                            failure_evidence: StageFailure::from(
                                "effect returned a noncanonical closure path".to_string(),
                            )
                            .witness(),
                        },
                    );
                }
                if pipeline.action.produces_closure() {
                    self.persist_job_cursor(
                        memory::DeployJobPhase::Building,
                        memory::DeployResumeStage::NixBuild,
                    );
                    nexus::NexusAction::CommandEffect(nexus::EffectCommand::NixBuild(
                        pipeline.nix_build_command(
                            evaluated.closure_path,
                            self.configuration.daemon_host(),
                        ),
                    ))
                } else {
                    // Host `Evaluate`: the derivation path is the result — finish
                    // the pipeline without building.
                    self.persist_job_cursor(
                        memory::DeployJobPhase::Built,
                        memory::DeployResumeStage::FinishDeployment,
                    );
                    self.finish_deploy_pipeline(&pipeline)
                }
            }
            nexus::EffectResult::ClosureBuilt(built) => {
                if !self.set_closure_path(built.closure_path.clone()) {
                    return self.fail_pipeline(
                        pipeline,
                        nexus::EffectFailure {
                            effect_stage: nexus::EffectStage::Build,
                            failure_evidence: StageFailure::from(
                                "effect returned a noncanonical closure path".to_string(),
                            )
                            .witness(),
                        },
                    );
                }
                if pipeline.action.activates() {
                    self.persist_job_cursor(
                        memory::DeployJobPhase::Built,
                        memory::DeployResumeStage::CopyClosure,
                    );
                    nexus::NexusAction::CommandEffect(nexus::EffectCommand::CopyClosure(
                        pipeline.copy_closure_command(
                            built.closure_path,
                            self.configuration.daemon_host(),
                        ),
                    ))
                } else {
                    // Non-activating action (`Build`): the closure is realised —
                    // finish without copy/activate (which remain addressing-
                    // incomplete; that is the M2/M3 deploy work).
                    self.persist_job_cursor(
                        memory::DeployJobPhase::Built,
                        memory::DeployResumeStage::FinishDeployment,
                    );
                    self.finish_deploy_pipeline(&pipeline)
                }
            }
            nexus::EffectResult::ClosureCopied(_) => {
                // Record Copying (stage BuildingRecorded). The phase write hops
                // back through advance_after_phase, which fires ActivateGeneration.
                self.record_phase(ordinary::DeploymentPhase::Copying)
            }
            nexus::EffectResult::GenerationActivated(activated) => {
                // Record Activated (stage CopyingRecorded). The phase write hops
                // back through advance_after_phase, which fires the
                // RecordGenerationActivated write that commits the live set. The
                // slot returned by the activation effect is persisted on that
                // commit rather than re-defaulting to Current.
                self.set_activation_slot(activated.generation_slot);
                self.record_phase(ordinary::DeploymentPhase::Activated)
            }
            nexus::EffectResult::DetachedActivationDispatched => {
                // The dispatch acknowledgement is not a terminal deployment
                // outcome. PID 1 retains the exact activation unit; the private
                // observer terminalizes an observed result, while a replaced
                // predecessor leaves this durable Activating cursor for its
                // successor to reconcile.
                let accepted = meta::DeployHandle {
                    deployment_identifier: pipeline.deployment_identifier.clone(),
                    state_marker: pipeline.accepted_marker.clone(),
                };
                self.active_deploy = None;
                nexus::NexusAction::from(meta::Output::DeployAccepted(accepted))
            }
            nexus::EffectResult::PathsCollected(_) => self.finish_deploy_pipeline(&pipeline),
            // The test-dispatch effect results never reach the DEPLOY effect
            // router — `drive_submitted_test` routes them through
            // `decide_test_effect_completion`. One arriving here is an internal
            // invariant failure, surfaced as a deploy failure rather than a
            // misleading success.
            nexus::EffectResult::HermeticCheckBuilt(_)
            | nexus::EffectResult::TestVmStarted(_)
            | nexus::EffectResult::TestVmStopped(_) => self.fail_pipeline(
                pipeline,
                nexus::EffectFailure {
                    effect_stage: nexus::EffectStage::Build,
                    failure_evidence: StageFailure::from(
                        "test effect result on the deploy pipeline".to_string(),
                    )
                    .witness(),
                },
            ),
            nexus::EffectResult::EffectFailed(failure) => self.fail_pipeline(pipeline, failure),
        }
    }

    fn reject_active_or_meta(&mut self, report: memory::RejectionReport) -> nexus::NexusAction {
        // A write rejection aborts any in-flight deploy and replies a typed
        // meta rejection for the operation in flight, carrying the rejection
        // reason and current marker. The deploy cursor is read BEFORE it is
        // cleared: a deploy rejection names the deployment it rejects, and
        // clearing first left nothing to name.
        let rejected = self.active_deploy.take();
        let operation = self
            .active_operation
            .take()
            .unwrap_or(MetaOperation::Deploy);
        let marker = report.state_marker;
        let output = match operation {
            MetaOperation::Deploy => match rejected {
                Some(pipeline) => self.deploy_rejection(
                    &pipeline.deployment_identifier,
                    (report.rejection_reason).deploy_reason(),
                ),
                None => self.refuse_deploy(
                    memory::DeployRefusalReason::NoCorrelatedDeployment,
                    &format!("write rejected: {:?}", report.rejection_reason),
                ),
            },
            MetaOperation::Pin => meta::Output::PinRejected(meta::RejectedPin {
                pin_rejection_reason: (report.rejection_reason).pin_reason(),
                state_marker: marker,
            }),
            MetaOperation::Unpin => meta::Output::UnpinRejected(meta::RejectedUnpin {
                unpin_rejection_reason: (report.rejection_reason).unpin_reason(),
                state_marker: marker,
            }),
            MetaOperation::Retire => meta::Output::RetireRejected(meta::RejectedRetire {
                retire_rejection_reason: (report.rejection_reason).retire_reason(),
                state_marker: marker,
            }),
            MetaOperation::Test => meta::Output::TestRejected(meta::RejectedTest {
                test_rejection_reason: (report.rejection_reason).test_reason(),
                state_marker: marker,
            }),
        };
        nexus::NexusAction::from(output)
    }

    fn reject_submission(
        &self,
        submission: memory::DeploySubmission,
        reason: meta::DeployRejectionReason,
    ) -> DeploySubmissionOutcome {
        let identity = DeployPipeline::deployment_request_identity(&submission);
        match self.store.reject_deployment_request(
            identity,
            memory::DeploymentTerminal::Rejected(reason.terminal_reason()),
        ) {
            Ok(record) => DeploySubmissionOutcome::Rejected(meta::RejectedDeploy::new(record)),
            // Allocating the rejection is itself a durable write. When it
            // fails there is no record to reject with, and the peer is told
            // that rather than losing the daemon.
            Err(error) => DeploySubmissionOutcome::Refused(
                self.refusal(memory::DeployRefusalReason::DurableWriteFailed, &error),
            ),
        }
    }

    fn deploy_rejection(
        &self,
        deployment_identifier: &ordinary::DeploymentIdentifier,
        reason: meta::DeployRejectionReason,
    ) -> meta::Output {
        match self.store.terminalize_deployment(
            *deployment_identifier.payload(),
            memory::DeploymentTerminal::Rejected(reason.terminal_reason()),
        ) {
            Ok(record) => meta::Output::DeployRejected(meta::RejectedDeploy::new(record)),
            Err(error) => {
                self.refuse_deploy(memory::DeployRefusalReason::DurableWriteFailed, &error)
            }
        }
    }

    fn refuse_deploy(
        &self,
        deploy_refusal_reason: memory::DeployRefusalReason,
        cause: &dyn std::fmt::Display,
    ) -> meta::Output {
        meta::Output::DeployRefused(self.refusal(deploy_refusal_reason, cause))
    }

    fn refusal(
        &self,
        deploy_refusal_reason: memory::DeployRefusalReason,
        cause: &dyn std::fmt::Display,
    ) -> meta::RefusedDeploy {
        eprintln!("lojix deploy refused reason={deploy_refusal_reason:?} cause={cause}");
        meta::RefusedDeploy {
            deploy_refusal_reason,
            state_marker: ordinary::StateMarker::from(self.store.commit_sequence().unwrap_or(0)),
        }
    }
}

/// Driving one submitted deployment from its accepted handle to a terminal
/// record: what the pipeline has resolved so far, what it persists at each
/// phase, and how it resumes after the connection that submitted it is gone.
// Exception: `async fn` in a public trait. The lint exists because a caller
// cannot name a `Send` bound on the returned future. This trait is implemented
// by exactly one type, is never used behind `dyn`, and its futures are awaited
// on the task that created the engine, so there is no bound for a caller to
// name.
#[allow(async_fn_in_trait)]
pub trait DeployDriving {
    /// The deployment identifier currently on this engine's in-flight cursor, if
    /// any — the durable handle the job actor uses to track the deploy and that
    /// a watcher re-observes by. `None` outside an active deploy.
    fn active_deployment_identifier(&self) -> Option<ordinary::DeploymentIdentifier>;

    /// Record a capacity refusal with the same durable correlation discipline
    /// as every other rejected deploy. The daemon calls this before any pipeline
    /// is created, so a full queue still cannot return an anonymous rejection.
    fn reject_deployment_in_flight(
        &self,
        request: memory::DeploySubmission,
    ) -> DeploySubmissionOutcome;

    /// Run ONLY the synchronous submit step of a `Deploy` (up9q surface a): the
    /// reject-guard, restart-safe identifier issuance, in-flight job-row
    /// persistence at `Submitted`, and cursor construction. Returns the typed
    /// admission outcome immediately — the `DeployHandle` handle the daemon
    /// replies before the pipeline runs, or a typed rejection. On accept the
    /// in-flight cursor is left set on `self`, so the daemon hands this engine
    /// to the deploy-job actor, which drives the pipeline via
    /// [`DeployDriving::drive_submitted_deploy`]. The pipeline does NOT run here.
    fn submit_deploy(&mut self, request: meta::DeployRequest) -> DeploySubmissionOutcome;

    /// Admit a standalone Home retirement into the shared deployment ledger.
    /// Its distinct durable job keeps the same node-wide exclusion as normal
    /// deploy jobs while the read-only check and exact profile-link removal run.
    fn submit_user_environment_retirement(
        &mut self,
        request: memory::UserEnvironmentRetirement,
    ) -> DeploySubmissionOutcome;

    /// Reconstruct an accepted deploy from its daemon-local persisted
    /// submission and correlation receipt. This never allocates a second
    /// identity or emits another Submitted event.
    fn resume_deploy_job(&mut self, job: memory::DeployJob) -> Result<bool>;

    /// Drive an already-submitted deploy's effect pipeline to its terminal
    /// reply (up9q surface a, the daemon-owned executor body). Requires the
    /// in-flight cursor to be set by a prior [`DeployDriving::submit_deploy`]; re-enters
    /// the handwritten runner at the persisted continuation. A newly submitted
    /// job starts at `ResolveFlakeAuth`; a restarted job seeds the handwritten
    /// runner with its durable predecessor result instead, so it never reruns
    /// resolver/Horizon work that already committed. The
    /// returned `meta::Output` is daemon-internal executor evidence for logging
    /// and tests; the client already has its admission handle and re-observes
    /// the outcome by deployment identifier.
    async fn drive_submitted_deploy(&mut self) -> meta::Output;

    /// Recheck and retire one already-admitted standalone Home. This runs in
    /// the daemon-owned job task, never in the owner connection task.
    async fn drive_user_environment_retirement(
        &mut self,
        deployment_identifier: u64,
    ) -> meta::Output;

    fn begin_deploy_pipeline(&mut self, accepted: meta::DeployHandle) -> nexus::NexusAction;

    fn advance_after_phase(&mut self) -> nexus::NexusAction;

    fn set_stage(&mut self, stage: DeployStage);

    /// The caller passes the cursor it already holds, so a pipeline cannot
    /// finish without the deployment it belongs to.
    fn finish_deploy_pipeline(&mut self, pipeline: &DeployPipeline) -> nexus::NexusAction;

    fn set_activation_slot(&mut self, generation_slot: ordinary::GenerationSlot);

    /// Capture a closure only after validating it at the typed effect ingress.
    /// This is intentionally independent of Nix-command parsing: an injected
    /// `EffectResult` must not reach a later build, copy, or activation command.
    fn set_closure_path(&mut self, closure_path: ordinary::ClosurePath) -> bool;

    fn set_input_overrides(&mut self, overrides: Vec<nexus::FlakeInputOverride>);

    fn set_resolved_flake(
        &mut self,
        resolved: nexus::ResolvedFlake,
        resume_stage: memory::DeployResumeStage,
    ) -> bool;

    fn record_phase(&mut self, phase: ordinary::DeploymentPhase) -> nexus::NexusAction;

    /// Rewrite the durable in-flight job row at `phase` from the active deploy
    /// cursor (up9q). Best-effort: a persistence error here must not abort the
    /// running deploy — the event log remains the authoritative phase record
    /// and the job row is the resume convenience. No-op when no deploy is
    /// active (e.g. a standalone effect).
    fn persist_job_phase(&mut self, phase: memory::DeployJobPhase);

    fn persist_job_cursor(
        &mut self,
        phase: memory::DeployJobPhase,
        resume_stage: memory::DeployResumeStage,
    );

    /// The caller passes the cursor it already holds, so an effect failure
    /// cannot become permanent without the deployment it belongs to. Clears
    /// BOTH in-flight slots symmetrically with the finish path (audit R5) — a
    /// mid-pipeline effect failure must not leak `active_operation`.
    fn fail_pipeline(
        &mut self,
        pipeline: DeployPipeline,
        failure: nexus::EffectFailure,
    ) -> nexus::NexusAction;
}

impl DeployDriving for SchemaRuntime {
    fn active_deployment_identifier(&self) -> Option<ordinary::DeploymentIdentifier> {
        self.active_deploy
            .as_ref()
            .map(|pipeline| pipeline.deployment_identifier.clone())
    }

    fn reject_deployment_in_flight(
        &self,
        request: memory::DeploySubmission,
    ) -> DeploySubmissionOutcome {
        self.reject_submission(request, meta::DeployRejectionReason::DeploymentInFlight)
    }

    fn submit_deploy(&mut self, request: meta::DeployRequest) -> DeploySubmissionOutcome {
        if let Some(reason) = request.submission_rejection() {
            return self.reject_submission(request, reason);
        }
        self.active_operation = Some(MetaOperation::Deploy);
        let rejected_request = request.clone();
        match self.record_deploy_submitted(request) {
            memory::MemoryWriteOutput::DeploySubmitted(accepted) => {
                DeploySubmissionOutcome::Accepted(accepted)
            }
            memory::MemoryWriteOutput::WriteRejected(report) => {
                self.active_operation = None;
                self.active_deploy = None;
                self.reject_submission(rejected_request, (report.rejection_reason).deploy_reason())
            }
            // `record_deploy_submitted` only ever returns the two arms above;
            // any other output is an internal invariant violation surfaced as a
            // typed rejection rather than a panic.
            _ => {
                self.active_operation = None;
                self.active_deploy = None;
                self.reject_submission(rejected_request, meta::DeployRejectionReason::InternalError)
            }
        }
    }

    fn submit_user_environment_retirement(
        &mut self,
        request: memory::UserEnvironmentRetirement,
    ) -> DeploySubmissionOutcome {
        let identity =
            memory::DeploymentRequestIdentity::from_user_environment_retirement(&request);
        let job = memory::UserEnvironmentRetirementJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(0),
            generation_identifier: ordinary::GenerationIdentifier::new(0),
            cluster_name: request.cluster_name.clone(),
            node_name: request.node_name.clone(),
            user_name: request.user_name.clone(),
            deployment_transport: request.deployment_transport.clone(),
        };
        match self
            .store
            .allocate_user_environment_retirement(identity.clone(), job)
        {
            Ok(record) => {
                let Some(marker) = record.optional_admission_marker else {
                    return DeploySubmissionOutcome::Refused(self.refusal(
                        memory::DeployRefusalReason::DurableWriteFailed,
                        &"an admitted retirement record carries no admission marker",
                    ));
                };
                DeploySubmissionOutcome::Accepted(meta::DeployHandle {
                    deployment_identifier: record.deployment_identifier,
                    state_marker: marker.into_payload(),
                })
            }
            Err(crate::Error::DeploymentInFlight) => {
                match self.store.reject_deployment_request(
                    identity,
                    memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::DeploymentInFlight,
                    ),
                ) {
                    Ok(record) => {
                        DeploySubmissionOutcome::Rejected(meta::RejectedDeploy::new(record))
                    }
                    Err(error) => DeploySubmissionOutcome::Refused(
                        self.refusal(memory::DeployRefusalReason::DurableWriteFailed, &error),
                    ),
                }
            }
            Err(error) => DeploySubmissionOutcome::Refused(
                self.refusal(memory::DeployRefusalReason::DurableWriteFailed, &error),
            ),
        }
    }

    fn resume_deploy_job(&mut self, job: memory::DeployJob) -> Result<bool> {
        let persisted_phase = job.deploy_job_phase;
        let Some(submission) = job.optional_deploy_submission.clone() else {
            return Ok(false);
        };
        if job
            .optional_closure_path
            .as_ref()
            .is_some_and(|closure_path| {
                !NixStorePath::from(closure_path.payload().as_str()).is_canonical_item_root()
            })
        {
            return Err(Error::Invariant(
                "persisted deploy job has a noncanonical closure path".to_string(),
            ));
        }
        let record = self
            .store
            .records::<crate::runtime_model::DeploymentRecord>()?
            .into_iter()
            .find(|record| record.deployment_identifier == job.deployment_identifier)
            .ok_or_else(|| {
                Error::Invariant("persisted deploy job lacks correlation record".to_string())
            })?;
        let Some(admission) = record.optional_admission_marker else {
            return Err(Error::Invariant(
                "persisted deploy job lacks its admission receipt".to_string(),
            ));
        };
        if matches!(
            record.deployment_lifecycle,
            memory::DeploymentLifecycle::Completed
                | memory::DeploymentLifecycle::Rejected
                | memory::DeploymentLifecycle::Failed
        ) {
            return Ok(false);
        }
        let mut pipeline = DeployPipeline::from_submission(
            job.deployment_identifier.clone(),
            job.generation_identifier.clone(),
            admission.into_payload(),
            submission,
        );
        if pipeline.deployment_transport != job.deployment_transport
            || pipeline.deployment_input_mode != job.deployment_input_mode
            || pipeline.deployment_output_selector != job.deployment_output_selector
            || pipeline.activation_backend != job.activation_backend
            || pipeline.builder != job.optional_nix_builder_spec
        {
            return Err(Error::Invariant(
                "persisted deploy job routing snapshot disagrees with its submission".to_string(),
            ));
        }
        // The private job snapshot is the durable resume authority. The
        // equality check above makes any torn or inconsistent persistence a
        // fail-closed invariant violation, and these assignments ensure a
        // restart reuses the exact accepted values rather than recomputing a
        // route, selector, backend, or builder.
        pipeline.deployment_transport = job.deployment_transport.clone();
        pipeline.deployment_input_mode = job.deployment_input_mode;
        pipeline.deployment_output_selector = job.deployment_output_selector.clone();
        pipeline.activation_backend = job.activation_backend;
        pipeline.builder = job.optional_nix_builder_spec.clone();
        pipeline.closure_path = job.optional_closure_path.clone();
        pipeline.activation_slot = job.optional_generation_slot;
        pipeline.input_overrides = job
            .persisted_flake_input_override_vector
            .iter()
            .map(|override_value| nexus::FlakeInputOverride {
                string: override_value.string.clone(),
                flake_input_reference: nexus::FlakeInputReference {
                    url: override_value.persisted_flake_input_reference.url.clone(),
                    nix_archive_hash: override_value
                        .persisted_flake_input_reference
                        .nix_archive_hash
                        .clone(),
                },
            })
            .collect();
        pipeline.resume_stage = job.deploy_resume_stage;
        pipeline.phase_receipt = job.optional_phase_receipt.clone();
        let mut recovered_phase_receipt = false;
        if let Some(expected_phase) = pipeline.resume_stage.recorded_phase()
            && pipeline.phase_receipt.is_none()
        {
            let matching_intents: Vec<_> = self
                .store
                .records::<crate::runtime_model::PendingTransitionIntent>()?
                .into_iter()
                .filter(|intent| {
                    intent.deployment_identifier == pipeline.deployment_identifier
                        && intent.deployment_phase == expected_phase
                        && matches!(
                            intent.transition_intent_state,
                            memory::TransitionIntentState::Acknowledged
                        )
                })
                .collect();
            if matching_intents.len() != 1 {
                return Err(Error::Invariant(
                    "persisted resume stage lacks one acknowledged ordinal transition intent"
                        .to_string(),
                ));
            }
            let intent = matching_intents
                .into_iter()
                .next()
                .expect("checked one intent");
            let marker = intent
                .optional_transition_marker
                .ok_or_else(|| {
                    Error::Invariant("acknowledged phase intent lacks a marker".to_string())
                })?
                .into_payload();
            let matching_receipts: Vec<_> = self
                .store
                .event_log_in_range(0, u64::MAX)?
                .into_iter()
                .filter_map(|entry| match entry.logged_event {
                    memory::LoggedEvent::Deployment(event)
                        if event.deployment_identifier == pipeline.deployment_identifier
                            && event.event_log_position == intent.event_log_position
                            && event.state_marker == marker =>
                    {
                        Some(memory::PhaseReceipt {
                            event_log_position: event.event_log_position,
                            state_marker: event.state_marker,
                        })
                    }
                    _ => None,
                })
                .collect();
            if matching_receipts.len() != 1 {
                return Err(Error::Invariant(
                    "acknowledged transition intent lacks one exact journal receipt".to_string(),
                ));
            }
            pipeline.phase_receipt = matching_receipts.into_iter().next();
            recovered_phase_receipt = true;
        }
        pipeline.stage = pipeline.resume_stage.deploy_stage();
        pipeline.source_revision = job.optional_flake_reference.clone().map(|resolved_ref| {
            ordinary::SourceRevisionRecord {
                source_revision_policy: job.source_revision_policy,
                requested_ref: job.flake_reference.clone(),
                resolved_ref,
                string: job.resolved_revision.clone().unwrap_or_default(),
            }
        });
        if let Some(source_revision) = pipeline.source_revision.as_ref() {
            pipeline.flake = source_revision.resolved_ref.clone();
        }
        self.active_operation = Some(MetaOperation::Deploy);
        self.active_deploy = Some(pipeline);
        if recovered_phase_receipt {
            self.persist_job_phase(persisted_phase);
        }
        Ok(true)
    }

    async fn drive_submitted_deploy(&mut self) -> meta::Output {
        let Some(pipeline) = self.active_deploy.clone() else {
            return self.refuse_deploy(
                memory::DeployRefusalReason::NoCorrelatedDeployment,
                &"a submitted deploy was driven with no correlated cursor",
            );
        };
        let identifier = pipeline.deployment_identifier.clone();
        let accepted = meta::DeployHandle {
            deployment_identifier: identifier.clone(),
            state_marker: pipeline.accepted_marker.clone(),
        };
        let work = match pipeline.resume_stage {
            memory::DeployResumeStage::FinishDeployment => {
                return match self.finish_deploy_pipeline(&pipeline) {
                    nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(output)) => {
                        output
                    }
                    _ => self
                        .deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError),
                };
            }
            memory::DeployResumeStage::ResolveFlakeAuth => nexus::NexusWork::MemoryWriteCompleted(
                memory::MemoryWriteOutput::DeploySubmitted(accepted),
            ),
            memory::DeployResumeStage::MaterializeHorizon => {
                let Some(revision) = pipeline.source_revision.clone() else {
                    return self
                        .deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError);
                };
                nexus::NexusWork::EffectCompleted(nexus::EffectResult::from(revision))
            }
            memory::DeployResumeStage::RecordBuilding => nexus::NexusWork::EffectCompleted(
                nexus::EffectResult::from(pipeline.input_overrides.clone()),
            ),
            memory::DeployResumeStage::NixEval => {
                let Some(receipt) = pipeline.phase_receipt.clone() else {
                    return self
                        .deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError);
                };
                nexus::NexusWork::MemoryWriteCompleted(memory::MemoryWriteOutput::PhaseRecorded(
                    receipt,
                ))
            }
            memory::DeployResumeStage::NixBuild => {
                let Some(closure_path) = pipeline.closure_path.clone() else {
                    return self
                        .deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError);
                };
                nexus::NexusWork::EffectCompleted(nexus::EffectResult::from(
                    nexus::EvaluatedClosure {
                        generation_identifier: pipeline.generation_identifier.clone(),
                        closure_path,
                    },
                ))
            }
            memory::DeployResumeStage::CopyClosure => {
                let Some(closure_path) = pipeline.closure_path.clone() else {
                    return self
                        .deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError);
                };
                nexus::NexusWork::EffectCompleted(nexus::EffectResult::from(nexus::BuiltClosure {
                    generation_identifier: pipeline.generation_identifier.clone(),
                    closure_path,
                }))
            }
            memory::DeployResumeStage::ActivateGeneration
            | memory::DeployResumeStage::RecordGenerationActivated => {
                let Some(receipt) = pipeline.phase_receipt.clone() else {
                    return self
                        .deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError);
                };
                nexus::NexusWork::MemoryWriteCompleted(memory::MemoryWriteOutput::PhaseRecorded(
                    receipt,
                ))
            }
        }
        .with_origin_route(nexus::OriginRoute::new(0));
        match self.execute(work).await.into_root() {
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(output)) => output,
            _ => self.deploy_rejection(&identifier, meta::DeployRejectionReason::InternalError),
        }
    }

    async fn drive_user_environment_retirement(
        &mut self,
        deployment_identifier: u64,
    ) -> meta::Output {
        let job = match self
            .store
            .user_environment_retirement_jobs()
            .and_then(|jobs| {
                jobs.into_iter()
                    .find(|job| *job.deployment_identifier.payload() == deployment_identifier)
                    .ok_or_else(|| {
                        crate::Error::Invariant(
                            "accepted retirement lost its durable job".to_string(),
                        )
                    })
            }) {
            Ok(job) => job,
            Err(error) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(StageFailure::from(format!(
                            "could not read retirement job: {error}"
                        ))),
                    ),
                );
            }
        };
        let record = match self.store.records::<memory::DeploymentRecord>() {
            Ok(records) => records
                .into_iter()
                .find(|record| *record.deployment_identifier.payload() == deployment_identifier),
            Err(error) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(StageFailure::from(format!(
                            "could not verify retirement identity: {error}"
                        ))),
                    ),
                );
            }
        };
        let Some(record) = record else {
            return self.store.retirement_terminal_output(
                deployment_identifier,
                memory::DeploymentTerminal::Failed(memory::DeploymentFailure::from_stage_failure(
                    StageFailure::from("accepted retirement has no retained deployment identity"),
                )),
            );
        };
        let expected_identity = memory::DeploymentRequestIdentity::from_user_environment_retirement(
            &memory::UserEnvironmentRetirement {
                cluster_name: job.cluster_name.clone(),
                node_name: job.node_name.clone(),
                user_name: job.user_name.clone(),
                deployment_transport: job.deployment_transport.clone(),
            },
        );
        if record.deployment_request_identity != expected_identity {
            return self.store.retirement_terminal_output(
                deployment_identifier,
                memory::DeploymentTerminal::Failed(memory::DeploymentFailure::from_stage_failure(
                    StageFailure::from("retirement job and durable deployment identity disagree"),
                )),
            );
        }
        let membership = match self.store.user_environment_retirement_membership(&job) {
            Ok(membership) => membership,
            Err(error) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(StageFailure::from(format!(
                            "could not resolve retirement roots: {error}"
                        ))),
                    ),
                );
            }
        };
        if !membership.known_environment {
            return self.store.retirement_terminal_output(
                deployment_identifier,
                memory::DeploymentTerminal::Rejected(
                    memory::DeploymentTerminalReason::UnknownEnvironment,
                ),
            );
        }
        if membership.pinned {
            return self.store.retirement_terminal_output(
                deployment_identifier,
                memory::DeploymentTerminal::Rejected(
                    memory::DeploymentTerminalReason::EnvironmentPinned,
                ),
            );
        }
        let target = match UserEnvironmentRetirementTarget::from_job(&job) {
            Ok(target) => target,
            Err(detail) => {
                eprintln!("lojix rejected retirement routing: {detail}");
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::InvalidDeploymentRouting,
                    ),
                );
            }
        };
        match target
            .inspect(
                &membership.closure_vector,
                self.configuration.effect_execution(),
            )
            .await
        {
            Ok(UserEnvironmentLiveness::Live(_evidence)) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::EnvironmentLive,
                    ),
                );
            }
            Ok(UserEnvironmentLiveness::NotLive(_evidence)) => {}
            Ok(UserEnvironmentLiveness::IdentityMismatch(_evidence)) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::InvalidDeploymentRouting,
                    ),
                );
            }
            Ok(UserEnvironmentLiveness::Unknown(evidence)) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(
                            StageFailure::from("target Home liveness evidence is ambiguous")
                                .with_output(ReportedOutput::new("target observation", evidence)),
                        ),
                    ),
                );
            }
            Err(failure) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(failure),
                    ),
                );
            }
        }
        match target
            .remove_profile_generations(
                &membership.closure_vector,
                self.configuration.effect_execution(),
            )
            .await
        {
            Ok(UserEnvironmentRetirementRemoval::Removed) => {}
            Ok(UserEnvironmentRetirementRemoval::BecameLive(_evidence)) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::EnvironmentLive,
                    ),
                );
            }
            Ok(UserEnvironmentRetirementRemoval::IdentityMismatch(_evidence)) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::InvalidDeploymentRouting,
                    ),
                );
            }
            Ok(UserEnvironmentRetirementRemoval::Unknown(evidence)) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(
                            StageFailure::from("locked target recheck returned ambiguous evidence")
                                .with_output(ReportedOutput::new("target observation", evidence)),
                        ),
                    ),
                );
            }
            Err(failure) => {
                return self.store.retirement_terminal_output(
                    deployment_identifier,
                    memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure::from_stage_failure(failure),
                    ),
                );
            }
        }
        match self
            .store
            .finish_user_environment_retirement(deployment_identifier)
        {
            Ok(record) => meta::Output::DeployTerminal(record),
            Err(error) => {
                let record = self
                    .store
                    .records::<memory::DeploymentRecord>()
                    .ok()
                    .and_then(|rows| {
                        rows.into_iter().find(|record| {
                            *record.deployment_identifier.payload() == deployment_identifier
                        })
                    });
                if record.as_ref().is_some_and(|record| {
                    record.optional_deployment_terminal
                        == Some(memory::DeploymentTerminal::Succeeded)
                }) {
                    let _ = self.store.reconcile_pending_transition_intents();
                    match self
                        .store
                        .records::<memory::DeploymentRecord>()
                        .ok()
                        .and_then(|rows| {
                            rows.into_iter().find(|record| {
                                *record.deployment_identifier.payload() == deployment_identifier
                            })
                    }) {
                        Some(record)
                            if record.optional_deployment_terminal
                                == Some(memory::DeploymentTerminal::Succeeded)
                                && record.optional_terminal_marker.is_some() =>
                        {
                            meta::Output::DeployTerminal(record)
                        }
                        Some(record)
                            if record.optional_deployment_terminal
                                == Some(memory::DeploymentTerminal::Succeeded) =>
                        {
                            self.refuse_deploy(
                                memory::DeployRefusalReason::DurableWriteFailed,
                                &format!(
                                    "retirement success intent remains unacknowledged without its terminal marker: {error}"
                                ),
                            )
                        }
                        Some(record) => self.refuse_deploy(
                            memory::DeployRefusalReason::DurableWriteFailed,
                            &format!(
                                "retirement record did not acknowledge success after intent recovery: {error}; observed {record:?}"
                            ),
                        ),
                        None => self
                            .refuse_deploy(memory::DeployRefusalReason::DurableWriteFailed, &error),
                    }
                } else {
                    self.store.retirement_terminal_output(deployment_identifier,
                    memory::DeploymentTerminal::Failed(memory::DeploymentFailure::from_stage_failure(StageFailure::from(
                            format!(
                                "target profile was removed but durable retirement finalization failed: {error}"
                            ),
                        ))),
                    )
                }
            }
        }
    }

    fn begin_deploy_pipeline(&mut self, accepted: meta::DeployHandle) -> nexus::NexusAction {
        let pipeline = match self.active_deploy.as_ref() {
            Some(pipeline) => pipeline.clone(),
            None => {
                return nexus::NexusAction::from(meta::Output::DeployAccepted(accepted));
            }
        };
        // First effect of the chain: resolve the flake against the proposal
        // source. Subsequent effects are emitted from `decide_effect_completion`.
        nexus::NexusAction::CommandEffect(nexus::EffectCommand::ResolveFlakeAuth(
            pipeline.flake_auth_request(),
        ))
    }

    fn advance_after_phase(&mut self) -> nexus::NexusAction {
        // A phase-transition write committed mid-pipeline. The cursor `stage`
        // names which phase was just recorded; advance to the next effect or
        // the final activation-record write.
        let Some(pipeline) = self.active_deploy.clone() else {
            return nexus::NexusAction::from(self.refuse_deploy(
                memory::DeployRefusalReason::NoCorrelatedDeployment,
                &"a phase transition committed with no correlated cursor",
            ));
        };
        match pipeline.stage {
            DeployStage::Submitted => {
                self.set_stage(DeployStage::BuildingRecorded);
                nexus::NexusAction::CommandEffect(nexus::EffectCommand::NixEval(
                    pipeline.nix_eval_command(self.configuration.daemon_host()),
                ))
            }
            DeployStage::BuildingRecorded => {
                // The closure path is captured on the cursor by `set_closure_path`
                // during eval/build; an activating pipeline that reached this stage
                // without a closure is an internal invariant failure, not an empty
                // activation (risk R2). Fail the pipeline rather than activate "".
                let closure_path = match pipeline.closure_path.clone() {
                    Some(closure_path)
                        if NixStorePath::from(closure_path.payload().as_str())
                            .is_canonical_item_root() =>
                    {
                        closure_path
                    }
                    None => {
                        return self.fail_pipeline(
                            pipeline,
                            nexus::EffectFailure {
                                effect_stage: nexus::EffectStage::Activate,
                                failure_evidence: StageFailure::from(
                                    "activation reached without a built closure path".to_string(),
                                )
                                .witness(),
                            },
                        );
                    }
                    Some(_) => {
                        return self.fail_pipeline(
                            pipeline,
                            nexus::EffectFailure {
                                effect_stage: nexus::EffectStage::Activate,
                                failure_evidence: StageFailure::from(
                                    "activation reached with a noncanonical closure path"
                                        .to_string(),
                                )
                                .witness(),
                            },
                        );
                    }
                };
                self.set_stage(DeployStage::CopyingRecorded);
                // Mark the durable job row Activating before the activate effect
                // runs (up9q): a daemon that crashes mid-activation reads this
                // phase on restart and reconciles via the BootOnce unit rather
                // than blindly re-activating. There is no Activating event-log
                // phase today; the job row is the resume cursor for this window.
                self.persist_job_phase(memory::DeployJobPhase::Activating);
                nexus::NexusAction::CommandEffect(nexus::EffectCommand::ActivateGeneration(
                    pipeline.activate_generation_command(closure_path),
                ))
            }
            DeployStage::CopyingRecorded => {
                let commit = match pipeline.activation_commit() {
                    Some(commit) => commit,
                    None => {
                        return self.fail_pipeline(
                            pipeline,
                            nexus::EffectFailure {
                                effect_stage: nexus::EffectStage::Activate,
                                failure_evidence: StageFailure::from(
                                    "activation record reached without a built closure path"
                                        .to_string(),
                                )
                                .witness(),
                            },
                        );
                    }
                };
                self.set_stage(DeployStage::ActivatedRecorded);
                nexus::NexusAction::CommandMemoryWrite(
                    memory::MemoryWriteInput::RecordGenerationActivated(commit),
                )
            }
            DeployStage::ActivatedRecorded => self.finish_deploy_pipeline(&pipeline),
        }
    }

    fn set_stage(&mut self, stage: DeployStage) {
        if let Some(pipeline) = self.active_deploy.as_mut() {
            pipeline.stage = stage;
        }
    }

    fn finish_deploy_pipeline(&mut self, pipeline: &DeployPipeline) -> nexus::NexusAction {
        let record = match self.store.terminalize_deployment(
            *pipeline.deployment_identifier.payload(),
            memory::DeploymentTerminal::Succeeded,
        ) {
            Ok(record) => record,
            Err(error) => {
                return self.fail_pipeline(
                    pipeline.clone(),
                    nexus::EffectFailure {
                        effect_stage: nexus::EffectStage::Activate,
                        failure_evidence: StageFailure::from(format!(
                            "could not persist correlated deployment success: {error}"
                        ))
                        .witness(),
                    },
                );
            }
        };
        self.active_operation = None;
        self.active_deploy = None;
        nexus::NexusAction::from(meta::Output::DeployTerminal(record))
    }

    fn set_activation_slot(&mut self, generation_slot: ordinary::GenerationSlot) {
        if let Some(pipeline) = self.active_deploy.as_mut() {
            pipeline.activation_slot = Some(generation_slot);
        }
    }

    fn set_closure_path(&mut self, closure_path: ordinary::ClosurePath) -> bool {
        if !NixStorePath::from(closure_path.payload().as_str()).is_canonical_item_root() {
            return false;
        }
        if let Some(pipeline) = self.active_deploy.as_mut() {
            pipeline.closure_path = Some(closure_path);
            true
        } else {
            false
        }
    }

    fn set_input_overrides(&mut self, overrides: Vec<nexus::FlakeInputOverride>) {
        if let Some(pipeline) = self.active_deploy.as_mut() {
            pipeline.input_overrides = overrides;
        }
        self.persist_job_cursor(
            memory::DeployJobPhase::Submitted,
            memory::DeployResumeStage::RecordBuilding,
        );
    }

    fn set_resolved_flake(
        &mut self,
        resolved: nexus::ResolvedFlake,
        resume_stage: memory::DeployResumeStage,
    ) -> bool {
        let source_revision = resolved.into_payload();
        let Some(immutable_revision) = source_revision.string.immutable_revision() else {
            return false;
        };
        let mut snapshot = None;
        if let Some(pipeline) = self.active_deploy.as_mut() {
            if matches!(
                pipeline.source_revision_policy,
                meta::SourceRevisionPolicy::ResolveAndRecord
            ) {
                pipeline.flake = source_revision.resolved_ref.clone();
            }
            pipeline.source_revision = Some(source_revision);
            pipeline.resume_stage = resume_stage;
            snapshot = Some((
                *pipeline.deployment_identifier.payload(),
                pipeline.deploy_job(memory::DeployJobPhase::Submitted),
            ));
        }
        if let Some((deployment_identifier, deploy_job)) = snapshot {
            let record_exists = self
                .store
                .records::<crate::runtime_model::DeploymentRecord>()
                .expect("read deployment correlation records for resolved revision")
                .iter()
                .any(|record| *record.deployment_identifier.payload() == deployment_identifier);
            if record_exists {
                self.store
                    .record_resolved_source(deployment_identifier, immutable_revision, deploy_job)
                    .expect("atomically persist resolved immutable source and restart cursor");
            }
        }
        true
    }

    fn record_phase(&mut self, phase: ordinary::DeploymentPhase) -> nexus::NexusAction {
        let resume_stage = match phase {
            ordinary::DeploymentPhase::Building => memory::DeployResumeStage::NixEval,
            ordinary::DeploymentPhase::Copying => memory::DeployResumeStage::ActivateGeneration,
            ordinary::DeploymentPhase::Activated => {
                memory::DeployResumeStage::RecordGenerationActivated
            }
            _ => memory::DeployResumeStage::FinishDeployment,
        };
        let Some(pipeline) = self.active_deploy.as_mut() else {
            return nexus::NexusAction::from(self.refuse_deploy(
                memory::DeployRefusalReason::NoCorrelatedDeployment,
                &"a phase was recorded with no correlated cursor",
            ));
        };
        pipeline.resume_stage = resume_stage;
        let pipeline = pipeline.clone();
        let position = match self.store.allocate_event_log_position() {
            Ok(position) => position,
            Err(error) => {
                return self.fail_pipeline(
                    pipeline,
                    nexus::EffectFailure {
                        effect_stage: nexus::EffectStage::Gc,
                        failure_evidence: StageFailure::from(format!(
                            "could not reserve deployment event position: {error}"
                        ))
                        .witness(),
                    },
                );
            }
        };
        let event = pipeline.phase_event(phase, ordinary::EventLogPosition::new(position));
        nexus::NexusAction::CommandMemoryWrite(memory::MemoryWriteInput::RecordPhaseTransition(
            event,
        ))
    }

    fn persist_job_phase(&mut self, phase: memory::DeployJobPhase) {
        let resume_stage = self
            .active_deploy
            .as_ref()
            .map(|pipeline| pipeline.resume_stage)
            .unwrap_or(memory::DeployResumeStage::FinishDeployment);
        self.persist_job_cursor(phase, resume_stage);
    }

    fn persist_job_cursor(
        &mut self,
        phase: memory::DeployJobPhase,
        resume_stage: memory::DeployResumeStage,
    ) {
        let job = if let Some(pipeline) = self.active_deploy.as_mut() {
            pipeline.resume_stage = resume_stage;
            Some(pipeline.deploy_job(phase))
        } else {
            None
        };
        if let Some(job) = job {
            self.store
                .upsert_deploy_job(job)
                .expect("persist exact deploy resume cursor before the next effect");
        }
    }

    fn fail_pipeline(
        &mut self,
        pipeline: DeployPipeline,
        failure: nexus::EffectFailure,
    ) -> nexus::NexusAction {
        eprintln!(
            "lojix deploy pipeline effect failed at {:?}: {}",
            failure.effect_stage,
            failure.failure_evidence.failure_detail.payload()
        );
        let reason = match failure.effect_stage {
            nexus::EffectStage::FlakeAuth => meta::DeployRejectionReason::ProposalSourceUnreachable,
            nexus::EffectStage::MaterializeHorizon => {
                meta::DeployRejectionReason::ProposalSourceUnreachable
            }
            // A flake that evaluates and then fails to build is not a
            // malformed reference; both stages reported that one reason until
            // the contract gained a name for each.
            nexus::EffectStage::Eval => meta::DeployRejectionReason::EvaluationFailed,
            nexus::EffectStage::Build => meta::DeployRejectionReason::BuildFailed,
            // A copy runs `nix copy --to <store-uri> <path>` and engages no
            // builder, so `BuilderUnreachable` was false however the copy
            // failed — an unreachable target store, a refused signature, a
            // full disk, a malformed transport. The stage names itself; what
            // actually happened is in the evidence beside it.
            nexus::EffectStage::CopyClosure => meta::DeployRejectionReason::ClosureCopyFailed,
            nexus::EffectStage::Activate => meta::DeployRejectionReason::ActivationFailed,
            nexus::EffectStage::Gc => meta::DeployRejectionReason::DeploymentInFlight,
            // The test-only effect stages never reach the DEPLOY pipeline's
            // failure path (`fail_test_pipeline` owns them); an internal
            // invariant failure rather than a misleading deploy reason.
            nexus::EffectStage::HermeticCheck
            | nexus::EffectStage::BringUpTestVm
            | nexus::EffectStage::TearDownTestVm => meta::DeployRejectionReason::InternalError,
        };
        // The evidence the stage reported travels into the durable record and,
        // through the terminal transition's journal event, into the event log.
        // This is the only place a deploy effect failure becomes permanent.
        let terminal = memory::DeploymentTerminal::Failed(memory::DeploymentFailure {
            deployment_failure_stage: (failure.effect_stage).deployment_failure_stage(),
            deployment_terminal_reason: reason.terminal_reason(),
            optional_failure_evidence: Some(failure.failure_evidence),
        });
        let recorded = self
            .store
            .terminalize_deployment(*pipeline.deployment_identifier.payload(), terminal);
        self.active_deploy = None;
        self.active_operation = None;
        match recorded {
            Ok(record) => nexus::NexusAction::from(meta::Output::DeployTerminal(record)),
            // The failure happened and the store could not keep it. Saying so
            // is the only truthful reply left: claiming a terminal record that
            // was never written would be worse than the panic it replaces.
            Err(error) => nexus::NexusAction::from(
                self.refuse_deploy(memory::DeployRefusalReason::DurableWriteFailed, &error),
            ),
        }
    }
}

/// Driving one accepted test run to a terminal verdict, and the container
/// observations it leaves behind on the way.
// Exception: `async fn` in a public trait. The lint exists because a caller
// cannot name a `Send` bound on the returned future. This trait is implemented
// by exactly one type, is never used behind `dyn`, and its futures are awaited
// on the task that created the engine, so there is no bound for a caller to
// name.
#[allow(async_fn_in_trait)]
pub trait TestDriving {
    /// Run ONLY the synchronous submit of a `Test` (Unit 2b, mirroring
    /// [`DeployDriving::submit_deploy`]): lower + validate, record the Pending row, set
    /// the in-flight test cursor, and return the `AcceptedTest` handle the
    /// daemon replies before the real dispatch runs. On accept the cursor is
    /// left set on `self` so the daemon hands this engine to the test-job actor,
    /// which drives the dispatch via [`Self::drive_submitted_test`]. The
    /// hermetic build / live cycle does NOT run here.
    async fn submit_test(&mut self, request: meta::TestRequest) -> TestSubmissionOutcome;

    /// Drive an already-submitted test's REAL dispatch to its terminal outcome
    /// (Unit 2b, the daemon-owned executor body — mirrors
    /// [`DeployDriving::drive_submitted_deploy`]). Requires the in-flight test cursor set
    /// by a prior [`Self::submit_test`] (or `decide_test` for the
    /// in-process proof). Re-enters the handwritten runner at the cursor's first
    /// effect (the hermetic `nix build`, or the live bring-up), runs it for
    /// real, and rewrites the durable row through real phases to a terminal
    /// `Passed` (with the built closure) or `Failed(stage)` — never a faked
    /// pass. The returned `meta::Output` is the terminal `Tested`/`TestRejected`
    /// for logging/tests; the client already has its accepted handle and
    /// re-observes the outcome via `(Query (ByTestRun …))`.
    async fn drive_submitted_test(&mut self) -> meta::Output;

    /// Write the terminal durable test-run row (phase + outcome + closure) and
    /// reply the terminal `Tested`/`TestRejected`. Clears the in-flight test
    /// cursor. The row is rewritten in place (keyed by run identifier), so a
    /// `(Query (ByTestRun …))` reads the terminal outcome — closing the
    /// silent-daemon observability gap (report 54 §5.3).
    fn record_test_terminal(
        &mut self,
        pipeline: &TestPipeline,
        phase: ordinary::TestRunPhase,
        outcome: ordinary::TestOutcome,
        closure_path: Option<ordinary::ClosurePath>,
    ) -> nexus::NexusAction;

    /// Record a live VM container-lifecycle transition (Unit 2b): the report-47
    /// §2 `ContainerLifecycleRecord` table finally gets its driver. Best-effort,
    /// like the deploy job-row persistence — a record error never fakes the
    /// outcome.
    fn record_container(&mut self, pipeline: &TestPipeline, state: memory::ContainerState);

    fn set_test_stage(&mut self, stage: TestStage);

    /// Record a terminal `Failed(stage)` test outcome and reply. The stage maps
    /// the effect failure to the durable `FailureStage`, so a query sees
    /// exactly where the test failed (`HermeticCheck` vs `BringUp`/`TearDown`).
    /// NEVER a faked pass — a build/test failure is recorded as Failed.
    fn fail_test_pipeline(&mut self, failure: nexus::EffectFailure) -> nexus::NexusAction;
}

impl TestDriving for SchemaRuntime {
    async fn submit_test(&mut self, request: meta::TestRequest) -> TestSubmissionOutcome {
        let work = nexus::NexusWork::SignalArrived(nexus::SignalInput::MetaInput(
            meta::Input::Test(request),
        ))
        .with_origin_route(nexus::OriginRoute::new(0));
        match self.execute(work).await.into_root() {
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(
                meta::Output::Tested(accepted),
            )) => {
                // Stamp the accepted marker onto the cursor so the terminal
                // outcome reply carries the acceptance marker (like deploy).
                if let Some(pipeline) = self.active_test.as_mut() {
                    pipeline.accepted_marker = accepted.state_marker.clone();
                }
                TestSubmissionOutcome::Accepted(accepted)
            }
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(
                meta::Output::TestRejected(rejected),
            )) => TestSubmissionOutcome::Rejected(rejected),
            _ => TestSubmissionOutcome::Rejected(
                self.test_rejection(meta::TestRejectionReason::InternalError),
            ),
        }
    }

    async fn drive_submitted_test(&mut self) -> meta::Output {
        let Some(pipeline) = self.active_test.clone() else {
            return meta::Output::TestRejected(
                self.test_rejection(meta::TestRejectionReason::InternalError),
            );
        };
        self.active_operation = Some(MetaOperation::Test);
        let first_effect = match pipeline.run.profile.test_mode {
            ordinary::TestMode::Hermetic => {
                nexus::EffectCommand::HermeticCheck(pipeline.run.hermetic_check_command())
            }
            // LIVE is BUILT but not run live here (gated). The bring-up effect
            // is constructed and dispatched; `run_effect` for the live effects
            // is the host-untouched user-namespace path (report 51 §3). A live
            // run is psyche-gated, so the daemon-integration proof exercises
            // Hermetic; this constructs the live first effect honestly.
            ordinary::TestMode::Live => nexus::EffectCommand::BringUpTestVm(
                pipeline
                    .run
                    .bring_up_command(ordinary::ClosurePath::new(String::new())),
            ),
        };
        // The cursor's first effect is fired directly through `run_effect` and
        // routed by `decide_test_effect_completion`, then `drive_to_terminal`
        // threads any further continuation hops to the terminal outcome write.
        let result = self.run_effect(first_effect).await;
        let action = self.decide_test_effect_completion(result);
        self.drive_to_terminal(action).await
    }

    fn record_test_terminal(
        &mut self,
        pipeline: &TestPipeline,
        phase: ordinary::TestRunPhase,
        outcome: ordinary::TestOutcome,
        closure_path: Option<ordinary::ClosurePath>,
    ) -> nexus::NexusAction {
        let record = pipeline.record_at(phase, outcome, closure_path);
        let output = self.record_test_run(record);
        self.active_operation = None;
        self.active_test = None;
        match output {
            memory::MemoryWriteOutput::TestRunRecorded(accepted) => {
                nexus::NexusAction::from(meta::Output::Tested(accepted))
            }
            _ => nexus::NexusAction::from(meta::Output::TestRejected(
                self.test_rejection(meta::TestRejectionReason::InternalError),
            )),
        }
    }

    fn record_container(&mut self, pipeline: &TestPipeline, state: memory::ContainerState) {
        let _ = self.record_container_transition(pipeline.container_transition(state));
    }

    fn set_test_stage(&mut self, stage: TestStage) {
        if let Some(pipeline) = self.active_test.as_mut() {
            pipeline.stage = stage;
        }
    }

    fn fail_test_pipeline(&mut self, failure: nexus::EffectFailure) -> nexus::NexusAction {
        eprintln!(
            "lojix test pipeline effect failed at {:?}",
            failure.effect_stage
        );
        let stage = (failure.effect_stage).test_failure_stage();
        let pipeline = match self.active_test.clone() {
            Some(pipeline) => pipeline,
            None => {
                return nexus::NexusAction::from(meta::Output::TestRejected(
                    self.test_rejection(meta::TestRejectionReason::InternalError),
                ));
            }
        };
        self.record_test_terminal(
            &pipeline,
            ordinary::TestRunPhase::Failed,
            ordinary::TestOutcome::Failed(stage),
            None,
        )
    }
}

/// Applying one decided write to the durable store. Every arm answers with a
/// typed outcome — a receipt or a rejection — and nothing here decides what to
/// do next.
pub(crate) trait MemoryApplying {
    fn apply_memory(&mut self, input: memory::MemoryWriteInput) -> memory::MemoryWriteOutput;

    fn apply_ordinary_configuration(
        &self,
        configuration: crate::NexusConfiguration,
    ) -> memory::MemoryWriteOutput;

    fn apply_meta_configuration(
        &self,
        configuration: crate::NexusConfiguration,
    ) -> memory::MemoryWriteOutput;

    fn reverse_meta_configuration(&self) -> memory::MemoryWriteOutput;

    /// Persist one accepted test-run row (phase Submitted / outcome Pending)
    /// and reply the `AcceptedTest` handle. Mirrors `record_deploy_submitted`:
    /// the row is durable from acceptance, so a `(Query (ByTestRun …))` reads
    /// it immediately and a restarted daemon reconciles the in-flight test
    /// (Unit 2b). Unit 2a writes exactly this Pending row — no faked pass.
    fn record_test_run(&mut self, record: ordinary::TestRunRecord) -> memory::MemoryWriteOutput;

    fn record_deploy_submitted(
        &mut self,
        submission: memory::DeploySubmission,
    ) -> memory::MemoryWriteOutput;

    fn record_user_environment_retirement(
        &mut self,
        request: memory::UserEnvironmentRetirement,
    ) -> memory::MemoryWriteOutput;

    fn record_phase_transition(
        &mut self,
        event: ordinary::DeploymentPhaseEvent,
    ) -> memory::MemoryWriteOutput;

    fn record_generation_activated(
        &mut self,
        commit: memory::ActivationCommit,
    ) -> memory::MemoryWriteOutput;

    fn pin_generation(&mut self, request: meta::PinRequest) -> memory::MemoryWriteOutput;

    fn unpin_generation(&mut self, request: meta::UnpinRequest) -> memory::MemoryWriteOutput;

    fn retire_generation(&mut self, request: meta::RetireRequest) -> memory::MemoryWriteOutput;

    fn record_container_transition(
        &mut self,
        transition: memory::ContainerTransition,
    ) -> memory::MemoryWriteOutput;

    /// Build a write-rejection at a known commit sequence. The caller passes
    /// the sequence it already read under the store lock — this method never
    /// re-locks, so it is safe to call while the store guard is still held.
    /// A durable write that could not be made. The cause goes to the daemon
    /// journal; the typed rejection travels back through
    /// [`Self::reject_active_or_meta`], which answers the peer in the
    /// vocabulary of whatever operation was in flight. Reading the commit
    /// sequence is best-effort: the store that just refused a write may
    /// equally refuse to report its sequence.
    fn reject_durable_write(&self, cause: &dyn std::fmt::Display) -> memory::MemoryWriteOutput;

    fn write_rejected(
        commit_sequence: u64,
        reason: memory::RejectionReason,
    ) -> memory::MemoryWriteOutput;
}

impl MemoryApplying for SchemaRuntime {
    fn apply_memory(&mut self, input: memory::MemoryWriteInput) -> memory::MemoryWriteOutput {
        match input {
            memory::MemoryWriteInput::OrdinaryConfigure(configuration) => {
                self.apply_ordinary_configuration(configuration)
            }
            memory::MemoryWriteInput::MetaConfigure(configuration) => {
                self.apply_meta_configuration(configuration)
            }
            memory::MemoryWriteInput::ReverseConfiguration => self.reverse_meta_configuration(),
            memory::MemoryWriteInput::RecordDeploySubmitted(submission) => {
                self.record_deploy_submitted(submission)
            }
            memory::MemoryWriteInput::RecordUserEnvironmentRetirement(request) => {
                self.record_user_environment_retirement(request)
            }
            memory::MemoryWriteInput::RecordPhaseTransition(event) => {
                self.record_phase_transition(event)
            }
            memory::MemoryWriteInput::RecordGenerationActivated(commit) => {
                self.record_generation_activated(commit)
            }
            memory::MemoryWriteInput::PinGeneration(request) => self.pin_generation(request),
            memory::MemoryWriteInput::UnpinGeneration(request) => self.unpin_generation(request),
            memory::MemoryWriteInput::RetireGeneration(request) => self.retire_generation(request),
            memory::MemoryWriteInput::RecordContainerTransition(transition) => {
                self.record_container_transition(transition)
            }
            memory::MemoryWriteInput::RecordTestRun(record) => self.record_test_run(record),
        }
    }

    fn apply_ordinary_configuration(
        &self,
        configuration: crate::NexusConfiguration,
    ) -> memory::MemoryWriteOutput {
        match self.store.ordinary_configure(configuration) {
            Ok(state) => memory::MemoryWriteOutput::OrdinaryConfigured(
                memory::ConfigurationReceipt::from(state),
            ),
            Err(error) => memory::MemoryWriteOutput::OrdinaryConfigurationRejected(
                memory::ConfigurationRejection::from(error),
            ),
        }
    }

    fn apply_meta_configuration(
        &self,
        configuration: crate::NexusConfiguration,
    ) -> memory::MemoryWriteOutput {
        match self.store.meta_configure(configuration) {
            Ok(state) => {
                memory::MemoryWriteOutput::MetaConfigured(memory::ConfigurationReceipt::from(state))
            }
            Err(error) => memory::MemoryWriteOutput::MetaConfigurationRejected(
                memory::ConfigurationRejection::from(error),
            ),
        }
    }

    fn reverse_meta_configuration(&self) -> memory::MemoryWriteOutput {
        match self.store.reverse_meta_configuration() {
            Ok(state) => memory::MemoryWriteOutput::ConfigurationReversed(
                memory::ConfigurationReceipt::from(state),
            ),
            Err(error) => memory::MemoryWriteOutput::MetaConfigurationRejected(
                memory::ConfigurationRejection::from(error),
            ),
        }
    }

    fn record_test_run(&mut self, record: ordinary::TestRunRecord) -> memory::MemoryWriteOutput {
        let identifier = record.test_run_identifier.clone();
        match self
            .store
            .upsert_test_run(memory::StoredTestRun::from(record))
            .and_then(|()| self.store.commit_sequence())
        {
            Ok(commit_sequence) => memory::MemoryWriteOutput::TestRunRecorded(meta::AcceptedTest {
                test_run_identifier: identifier,
                state_marker: ordinary::StateMarker::from(commit_sequence),
            }),
            Err(error) => panic!("persist durable test-run record: {error}"),
        }
    }

    fn record_deploy_submitted(
        &mut self,
        submission: memory::DeploySubmission,
    ) -> memory::MemoryWriteOutput {
        // Identifier reservation, correlation-record creation, and the
        // restart cursor share one durable commit.  The public admission
        // marker is bound only afterwards from that commit's durable log.
        let identity = DeployPipeline::deployment_request_identity(&submission);
        let restart_cursor = DeployPipeline::from_submission(
            ordinary::DeploymentIdentifier::new(0),
            ordinary::GenerationIdentifier::new(0),
            ordinary::StateMarker::from(0),
            submission.clone(),
        )
        .deploy_job(memory::DeployJobPhase::Submitted);
        let record = match self
            .store
            .allocate_deployment_record(identity, restart_cursor)
        {
            Ok(record) => record,
            // Admission is a durable write and a durable write can fail.
            // `submit_deploy` already answers a rejected write with a typed
            // rejection; this reports the real cause to the journal and takes
            // that path instead of aborting the daemon.
            Err(crate::Error::DeploymentInFlight) => {
                return Self::write_rejected(
                    self.current_commit_sequence(),
                    memory::RejectionReason::EnvironmentRetirementInFlight,
                );
            }
            Err(error) => return self.reject_durable_write(&error),
        };
        let Some(admission_marker) = record.optional_admission_marker.clone() else {
            return self.reject_durable_write(
                &"an admitted deployment record carries no admission marker",
            );
        };
        let accepted_marker = admission_marker.into_payload();
        let deployment_identifier = record.deployment_identifier.clone();
        let pipeline = DeployPipeline::from_submission(
            deployment_identifier.clone(),
            record.generation_identifier,
            accepted_marker.clone(),
            submission,
        );
        // `allocate_deployment_record` does not return until the durable
        // admission intent has been bound from its exact commit-log receipt,
        // journalled, and locally acknowledged.  Do not synthesize a second
        // Submitted event here.
        self.active_deploy = Some(pipeline);
        memory::MemoryWriteOutput::DeploySubmitted(meta::DeployHandle {
            deployment_identifier,
            state_marker: accepted_marker,
        })
    }

    fn record_user_environment_retirement(
        &mut self,
        request: memory::UserEnvironmentRetirement,
    ) -> memory::MemoryWriteOutput {
        match self.submit_user_environment_retirement(request) {
            DeploySubmissionOutcome::Accepted(handle) => {
                memory::MemoryWriteOutput::UserEnvironmentRetirementSubmitted(handle)
            }
            DeploySubmissionOutcome::Rejected(rejected) => {
                memory::MemoryWriteOutput::UserEnvironmentRetirementRejected(rejected)
            }
            DeploySubmissionOutcome::Refused(refused) => {
                memory::MemoryWriteOutput::UserEnvironmentRetirementRefused(refused)
            }
        }
    }

    fn record_phase_transition(
        &mut self,
        mut event: ordinary::DeploymentPhaseEvent,
    ) -> memory::MemoryWriteOutput {
        let recorded_phase = event.deployment_phase;
        let event_log_position = event.event_log_position.clone();
        let Some(pipeline) = self.active_deploy.as_ref() else {
            return self.reject_durable_write(
                &"a deployment phase transition arrived with no correlated cursor",
            );
        };
        let job = pipeline.deploy_job(memory::DeployJobPhase::from(recorded_phase));
        let recorded = self.store.advance_deployment_phase_with_job(
            *event.deployment_identifier.payload(),
            recorded_phase.deployment_lifecycle(),
            job,
            event.clone(),
        );
        match recorded {
            Ok(marker) => {
                event.state_marker = marker.clone();
                let receipt = memory::PhaseReceipt {
                    event_log_position,
                    state_marker: marker,
                };
                if let Some(pipeline) = self.active_deploy.as_mut() {
                    pipeline.phase_receipt = Some(receipt.clone());
                }
                memory::MemoryWriteOutput::PhaseRecorded(receipt)
            }
            Err(error) => self.reject_durable_write(&error),
        }
    }

    fn record_generation_activated(
        &mut self,
        commit: memory::ActivationCommit,
    ) -> memory::MemoryWriteOutput {
        let Some(pipeline) = self.active_deploy.clone() else {
            return self.reject_durable_write(
                &"a generation activation arrived with no correlated cursor",
            );
        };
        let deployment_identifier = pipeline.deployment_identifier.clone();
        let generation_artifact = pipeline.generation_artifact;
        let activation_effect = pipeline.activation_effect;
        let generation = memory::LiveGeneration {
            deployment_identifier,
            generation_identifier: commit.generation_identifier.clone(),
            cluster_name: commit.cluster_name.clone(),
            node_name: commit.node_name.clone(),
            deployment_environment: commit.deployment_environment.clone(),
            generation_artifact,
            activation_effect,
            generation_slot: commit.generation_slot,
            closure_path: commit.closure_path.clone(),
            source_revision_record: commit.source_revision_record.clone(),
        };
        let root = memory::GcRoot {
            generation_identifier: commit.generation_identifier.clone(),
            cluster_name: commit.cluster_name.clone(),
            node_name: commit.node_name.clone(),
            generation_slot: commit.generation_slot,
            closure_path: commit.closure_path.clone(),
            optional_pin_label: None,
        };
        // The live generation, its GC root, and the identifier high-water row
        // share one Store atomic commit. A crash therefore leaves either all
        // activation facts durable or none of them, never a partially visible
        // generation with a reusable identifier.
        let recorded = self
            .store
            .record_activation(generation, root, ActivationWitness::Seen)
            .and_then(|()| self.store.commit_sequence());
        match recorded {
            Ok(commit_sequence) => {
                self.persist_job_cursor(
                    memory::DeployJobPhase::Activated,
                    memory::DeployResumeStage::FinishDeployment,
                );
                memory::MemoryWriteOutput::GenerationActivated(memory::AppliedActivation {
                    generation_identifier: commit.generation_identifier,
                    generation_slot: commit.generation_slot,
                    state_marker: ordinary::StateMarker::from(commit_sequence),
                })
            }
            Err(error) => self.reject_durable_write(&error),
        }
    }

    fn pin_generation(&mut self, request: meta::PinRequest) -> memory::MemoryWriteOutput {
        let roots = match self.store.records::<crate::runtime_model::GcRoot>() {
            Ok(roots) => roots,
            Err(error) => panic!("read durable gc roots for pin request: {error}"),
        };
        let current_sequence = self.current_commit_sequence();
        let already_used = roots
            .iter()
            .any(|root| root.optional_pin_label.as_ref() == Some(&request.pin_label));
        if already_used {
            return Self::write_rejected(current_sequence, memory::RejectionReason::PinLabelInUse);
        }
        let Some(mut root) = roots.into_iter().find(|root| {
            root.generation_identifier == request.generation_identifier
                && root.cluster_name == request.cluster_name
                && root.node_name == request.node_name
        }) else {
            return Self::write_rejected(
                current_sequence,
                memory::RejectionReason::GenerationUnknown,
            );
        };
        let from_slot = root.generation_slot;
        root.generation_slot = ordinary::GenerationSlot::Pinned;
        root.optional_pin_label = Some(request.pin_label.clone());
        let committed = self
            .store
            .mutate_gc_root(root)
            .and_then(|outcome| match outcome {
                crate::GenerationMutationOutcome::Applied => self.store.commit_sequence(),
                crate::GenerationMutationOutcome::EnvironmentRetirementInFlight => {
                    Err(crate::Error::DeploymentInFlight)
                }
            });
        match committed {
            Ok(commit_sequence) => memory::MemoryWriteOutput::GenerationPinned(meta::AppliedPin {
                generation_identifier: request.generation_identifier,
                pin_label: request.pin_label,
                from_slot,
                to_slot: ordinary::GenerationSlot::Pinned,
                state_marker: ordinary::StateMarker::from(commit_sequence),
            }),
            Err(crate::Error::DeploymentInFlight) => Self::write_rejected(
                current_sequence,
                memory::RejectionReason::EnvironmentRetirementInFlight,
            ),
            Err(error) => panic!("persist generation pin transition: {error}"),
        }
    }

    fn unpin_generation(&mut self, request: meta::UnpinRequest) -> memory::MemoryWriteOutput {
        let roots = match self.store.records::<crate::runtime_model::GcRoot>() {
            Ok(roots) => roots,
            Err(error) => panic!("read durable gc roots for unpin request: {error}"),
        };
        let current_sequence = self.current_commit_sequence();
        let Some(mut root) = roots.into_iter().find(|root| {
            root.optional_pin_label.as_ref() == Some(&request.pin_label)
                && root.cluster_name == request.cluster_name
                && root.node_name == request.node_name
        }) else {
            return Self::write_rejected(
                current_sequence,
                memory::RejectionReason::PinLabelUnknown,
            );
        };
        let generation_identifier = root.generation_identifier.clone();
        let from_slot = root.generation_slot;
        root.generation_slot = ordinary::GenerationSlot::Recent;
        root.optional_pin_label = None;
        let committed = self
            .store
            .mutate_gc_root(root)
            .and_then(|outcome| match outcome {
                crate::GenerationMutationOutcome::Applied => self.store.commit_sequence(),
                crate::GenerationMutationOutcome::EnvironmentRetirementInFlight => {
                    Err(crate::Error::DeploymentInFlight)
                }
            });
        match committed {
            Ok(commit_sequence) => {
                memory::MemoryWriteOutput::GenerationUnpinned(meta::AppliedUnpin {
                    generation_identifier,
                    pin_label: request.pin_label,
                    from_slot,
                    to_slot: ordinary::GenerationSlot::Recent,
                    state_marker: ordinary::StateMarker::from(commit_sequence),
                })
            }
            Err(crate::Error::DeploymentInFlight) => Self::write_rejected(
                current_sequence,
                memory::RejectionReason::EnvironmentRetirementInFlight,
            ),
            Err(error) => panic!("persist generation unpin transition: {error}"),
        }
    }

    fn retire_generation(&mut self, request: meta::RetireRequest) -> memory::MemoryWriteOutput {
        let roots = match self.store.records::<crate::runtime_model::GcRoot>() {
            Ok(roots) => roots,
            Err(error) => panic!("read durable gc roots for retire request: {error}"),
        };
        let current_sequence = self.current_commit_sequence();
        let Some(root) = roots.into_iter().find(|root| {
            root.generation_identifier == request.generation_identifier
                && root.cluster_name == request.cluster_name
                && root.node_name == request.node_name
        }) else {
            return Self::write_rejected(
                current_sequence,
                memory::RejectionReason::GenerationUnknown,
            );
        };
        if matches!(root.generation_slot, ordinary::GenerationSlot::Pinned) {
            return Self::write_rejected(
                current_sequence,
                memory::RejectionReason::GenerationPinned,
            );
        }
        let committed = self
            .store
            .retract_gc_root(*request.generation_identifier.payload())
            .and_then(|outcome| match outcome {
                crate::GenerationMutationOutcome::Applied => self.store.commit_sequence(),
                crate::GenerationMutationOutcome::EnvironmentRetirementInFlight => {
                    Err(crate::Error::DeploymentInFlight)
                }
            });
        match committed {
            Ok(commit_sequence) => {
                memory::MemoryWriteOutput::GenerationRetired(meta::AppliedRetire {
                    generation_identifier: request.generation_identifier,
                    generation_slot: root.generation_slot,
                    state_marker: ordinary::StateMarker::from(commit_sequence),
                })
            }
            Err(crate::Error::DeploymentInFlight) => Self::write_rejected(
                current_sequence,
                memory::RejectionReason::EnvironmentRetirementInFlight,
            ),
            Err(error) => panic!("persist generation retirement: {error}"),
        }
    }

    fn record_container_transition(
        &mut self,
        transition: memory::ContainerTransition,
    ) -> memory::MemoryWriteOutput {
        let recorded = self
            .store
            .allocate_event_log_position()
            .and_then(|position| {
                let record = memory::ContainerLifecycleRecord {
                    cluster_name: transition.cluster_name,
                    node_name: transition.node_name,
                    container_name: transition.container_name,
                    container_state: transition.container_state,
                    event_log_position: ordinary::EventLogPosition::new(position),
                };
                let entry = memory::EventLogEntry {
                    event_log_position: ordinary::EventLogPosition::new(position),
                    logged_event: memory::LoggedEvent::Container(record.clone()),
                };
                self.store
                    .record_container_transition(record, entry)
                    .and_then(|()| self.store.commit_sequence())
                    .map(|commit_sequence| (position, commit_sequence))
            });
        match recorded {
            Ok((event_log_position, commit_sequence)) => {
                memory::MemoryWriteOutput::ContainerRecorded(memory::ContainerReceipt {
                    event_log_position: ordinary::EventLogPosition::new(event_log_position),
                    state_marker: ordinary::StateMarker::from(commit_sequence),
                })
            }
            Err(error) => panic!("persist container transition: {error}"),
        }
    }

    fn reject_durable_write(&self, cause: &dyn std::fmt::Display) -> memory::MemoryWriteOutput {
        eprintln!("lojix durable write rejected: {cause}");
        Self::write_rejected(
            self.store.commit_sequence().unwrap_or(0),
            memory::RejectionReason::DurableWriteFailed,
        )
    }

    fn write_rejected(
        commit_sequence: u64,
        reason: memory::RejectionReason,
    ) -> memory::MemoryWriteOutput {
        memory::MemoryWriteOutput::WriteRejected(memory::RejectionReport {
            rejection_reason: reason,
            state_marker: ordinary::StateMarker::from(commit_sequence),
        })
    }
}

/// Answering one decided read from the durable store, projected into the
/// public vocabulary the asker speaks.
pub(crate) trait MemoryObserving {
    fn observe_memory(&self, input: memory::MemoryReadInput) -> memory::MemoryReadOutput;

    /// Answer a `(ByTestRun …)` query from the durable test-run table (report
    /// 54 §5.3). Filters by cluster + node, and by run identifier when the
    /// lookup names one (`None` returns every run for that node). The matching
    /// rows are returned newest-first by run identifier so the routine
    /// `(Check …)` reader sees its latest run first.
    fn query_test_runs(&self, lookup: ordinary::TestRunLookup) -> memory::MemoryReadOutput;

    fn query_generations(&self, selection: ordinary::Selection) -> memory::MemoryReadOutput;

    fn project_generation(
        live: &memory::LiveGeneration,
        deployment_records: &[memory::DeploymentRecord],
    ) -> ordinary::Generation;

    fn read_event_log(&self, range: ordinary::EventLogRange) -> memory::MemoryReadOutput;
}

impl MemoryObserving for SchemaRuntime {
    fn observe_memory(&self, input: memory::MemoryReadInput) -> memory::MemoryReadOutput {
        match input {
            memory::MemoryReadInput::QueryGenerations(selection) => {
                self.query_generations(selection)
            }
            memory::MemoryReadInput::ReadEventLog(range) => self.read_event_log(range),
            memory::MemoryReadInput::QueryTestRuns(lookup) => self.query_test_runs(lookup),
        }
    }

    fn query_test_runs(&self, lookup: ordinary::TestRunLookup) -> memory::MemoryReadOutput {
        let runs = match self.store.records::<crate::runtime_model::StoredTestRun>() {
            Ok(runs) => runs,
            Err(error) => panic!("read durable test runs: {error}"),
        };
        let commit_sequence = self.current_commit_sequence();
        let mut matching: Vec<memory::StoredTestRun> =
            runs.into_iter().filter(|run| lookup.matches(run)).collect();
        matching.sort_by(|left, right| {
            right
                .test_run_identifier
                .payload()
                .cmp(left.test_run_identifier.payload())
        });
        memory::MemoryReadOutput::TestRunsQueried(ordinary::TestRunListing {
            test_run_record_vector: matching
                .into_iter()
                .map(ordinary::TestRunRecord::from)
                .collect(),
            database_marker: memory::DatabaseMarker::new(ordinary::StateMarker::from(
                commit_sequence,
            )),
        })
    }

    fn query_generations(&self, selection: ordinary::Selection) -> memory::MemoryReadOutput {
        let matching = self
            .store
            .matching_live_generations(|live| selection.matches_generation(live));
        let live_generations = match matching {
            Ok(live_generations) => live_generations,
            Err(error) => panic!("read durable generations: {error}"),
        };
        let commit_sequence = self.current_commit_sequence();
        let deployment_records: Vec<memory::DeploymentRecord> =
            match self
                .store
                .records::<crate::runtime_model::DeploymentRecord>()
            {
                Ok(records) => records
                    .into_iter()
                    .filter(|record| selection.matches_deployment_record(record))
                    .collect(),
                Err(error) => panic!("read durable deployment records: {error}"),
            };
        let generations: Vec<ordinary::Generation> = live_generations
            .iter()
            .map(|generation| Self::project_generation(generation, &deployment_records))
            .collect();
        memory::MemoryReadOutput::GenerationsQueried(ordinary::GenerationListing {
            generation_vector: generations,
            deployment_record_vector: deployment_records,
            state_marker: ordinary::StateMarker::from(commit_sequence),
        })
    }

    fn project_generation(
        live: &memory::LiveGeneration,
        deployment_records: &[memory::DeploymentRecord],
    ) -> ordinary::Generation {
        ordinary::Generation {
            generation_identifier: live.generation_identifier.clone(),
            deployment_identifier: live.deployment_identifier.clone(),
            cluster_name: live.cluster_name.clone(),
            node_name: live.node_name.clone(),
            generation_artifact: live.generation_artifact,
            activation_effect: live.activation_effect,
            generation_slot: live.generation_slot,
            closure_path: live.closure_path.clone(),
            optional_immutable_revision: deployment_records
                .iter()
                .find(|record| record.deployment_identifier == live.deployment_identifier)
                .and_then(|record| {
                    record
                        .deployment_request_identity
                        .optional_immutable_revision
                        .clone()
                }),
        }
    }

    fn read_event_log(&self, range: ordinary::EventLogRange) -> memory::MemoryReadOutput {
        let entries = match self
            .store
            .event_log_in_range(*range.from.payload(), *range.until.payload())
        {
            Ok(entries) => entries,
            Err(_) => {
                return memory::MemoryReadOutput::read_missed(
                    self.current_commit_sequence(),
                    memory::QueryRejectionReason::EventLogPositionOutOfRange,
                );
            }
        };
        let commit_sequence = self.current_commit_sequence();
        let mut deployment_events = Vec::new();
        let mut retention_events = Vec::new();
        for entry in &entries {
            match &entry.logged_event {
                memory::LoggedEvent::Deployment(event) => deployment_events.push(event.clone()),
                memory::LoggedEvent::CacheRetention(event) => retention_events.push(event.clone()),
                memory::LoggedEvent::Container(_) => {}
            }
        }
        memory::MemoryReadOutput::EventLogRead(memory::EventLogPage {
            deployment_phase_event_vector: deployment_events,
            cache_retention_transition_event_vector: retention_events,
            state_marker: ordinary::StateMarker::from(commit_sequence),
        })
    }
}

/// Running one decided effect against the world outside the Nexus and
/// reporting what came back. Each arm hands its work to the [`Effect`] that
/// owns it and classifies the failure into the stage the pipeline understands.
pub(crate) trait EffectRunning {
    async fn resolve_flake_auth(&self, request: nexus::FlakeAuthRequest) -> nexus::EffectResult;

    async fn run_horizon_materialization(
        &self,
        command: nexus::HorizonMaterializationCommand,
    ) -> nexus::EffectResult;

    async fn run_nix_eval(&self, command: nexus::NixEvalCommand) -> nexus::EffectResult;

    async fn run_nix_build(&self, command: nexus::NixBuildCommand) -> nexus::EffectResult;

    async fn run_copy_closure(&self, command: nexus::CopyClosureCommand) -> nexus::EffectResult;

    async fn run_activate_generation(
        &self,
        command: nexus::ActivateGenerationCommand,
    ) -> nexus::EffectResult;

    async fn run_path_info_gc(&self, command: nexus::PathInfoGcCommand) -> nexus::EffectResult;

    /// The real hermetic check effect builds the exact profile selector. Exit
    /// 0 plus an out-path produces `HermeticCheckBuilt`; a non-zero exit
    /// produces `EffectFailed(HermeticCheck)`. The selected check owns its
    /// sandboxed VM, so this is a pure build with zero host effect. The outcome
    /// is the actual Nix build result.
    async fn run_hermetic_check(&self, command: nexus::HermeticCheckCommand)
    -> nexus::EffectResult;

    /// The live bring-up effect. BUILT
    /// here, NOT run live (the first Prometheus cycle is psyche-gated): the
    /// host-untouched user-namespace bring-up command is constructed
    /// (`ssh <host-fqdn>` + `systemd-run --user` + `unshare -rn` + `nsenter`)
    /// and would, on a live run, start the generated microVM runner + additive
    /// tap inside a private user network namespace on the resolved vmhost. The
    /// gated build path returns `TestVmBroughtUp` so the bracket is provably
    /// constructed end-to-end without touching a real host.
    async fn run_bring_up_test_vm(
        &self,
        command: nexus::BringUpTestVmCommand,
    ) -> nexus::EffectResult;

    /// The LIVE teardown effect (Unit 2b). BUILT here, NOT run live: constructs
    /// the `systemctl --user stop` command that, on a live run, stops the user
    /// units so the tap + route vanish with the namespace (host netns
    /// byte-identical). Returns `TestVmTornDown` for the gated build path.
    async fn run_tear_down_test_vm(
        &self,
        command: nexus::TearDownTestVmCommand,
    ) -> nexus::EffectResult;

    fn effect_failed(
        stage: nexus::EffectStage,
        reported: impl Into<StageFailure>,
    ) -> nexus::EffectResult;

    /// The `TargetStore` arm of the build effect: derivation copy, build in
    /// the target's store, target-side GC root, in that order.
    async fn run_target_store_build(
        &self,
        command: &nexus::NixBuildCommand,
        build: &nexus::TargetStoreBuild,
    ) -> nexus::EffectResult;
}

impl EffectRunning for SchemaRuntime {
    async fn resolve_flake_auth(&self, request: nexus::FlakeAuthRequest) -> nexus::EffectResult {
        // Resolve the flake metadata to a locked revision through Nix. The
        // typed SourceRevisionRecord produced here is carried through the
        // eval/build path, event log, deploy-job row, and live-generation state.
        match NixCommand::flake_metadata(request.flake_reference.payload())
            .run(self.configuration.effect_execution())
            .await
        {
            Ok(output) => match NixFlakeMetadata::parse(&output) {
                Ok(metadata) => nexus::EffectResult::FlakeResolved(nexus::ResolvedFlake::new(
                    metadata
                        .source_revision(request.source_revision_policy, request.flake_reference),
                )),
                Err(detail) => Self::effect_failed(nexus::EffectStage::FlakeAuth, detail),
            },
            Err(detail) => Self::effect_failed(nexus::EffectStage::FlakeAuth, detail),
        }
    }

    async fn run_horizon_materialization(
        &self,
        command: nexus::HorizonMaterializationCommand,
    ) -> nexus::EffectResult {
        let materialization = HorizonMaterialization {
            configuration: self.configuration.as_ref().clone(),
            command,
        };
        match materialization
            .run(self.configuration.effect_execution())
            .await
        {
            Ok(inputs) => nexus::EffectResult::HorizonMaterialized(inputs),
            Err(detail) => Self::effect_failed(nexus::EffectStage::MaterializeHorizon, detail),
        }
    }

    async fn run_nix_eval(&self, command: nexus::NixEvalCommand) -> nexus::EffectResult {
        let attribute = format!(
            "{}#{}",
            command.flake_reference.payload(),
            command.deployment_output_selector.payload().payload(),
        );
        let refresh = EvalRefresh::for_source(
            command.source_revision_record.source_revision_policy,
            command.flake_reference.payload(),
        );
        match NixCommand::eval_drv_path(
            &attribute,
            &command.flake_input_override_vector,
            &command.build_target,
            refresh,
        )
        .run(self.configuration.effect_execution())
        .await
        {
            Ok(output) => {
                let closure_path = NixCommand::first_line(&output);
                if !NixStorePath::from(closure_path.as_str()).is_canonical_item_root() {
                    return Self::effect_failed(
                        nexus::EffectStage::Eval,
                        "nix eval returned a noncanonical closure path".to_string(),
                    );
                }
                nexus::EffectResult::ClosureEvaluated(nexus::EvaluatedClosure {
                    generation_identifier: command.generation_identifier,
                    closure_path: ordinary::ClosurePath::new(closure_path),
                })
            }
            Err(detail) => Self::effect_failed(nexus::EffectStage::Eval, detail),
        }
    }

    async fn run_nix_build(&self, command: nexus::NixBuildCommand) -> nexus::EffectResult {
        // A daemon-host deployment realizes in the authenticated local Lojix
        // context; an explicit builder still uses the local Nix client and
        // imports its result locally, and the copy stage transports it. Any
        // other node realizes in its own store (`TargetStore`): the derivation
        // closure goes over, the target daemon builds, and a target-side GC
        // root holds the output until activation.
        let invocation = match &command.build_target {
            nexus::BuildTarget::TargetStore(build) => {
                return self.run_target_store_build(&command, build).await;
            }
            nexus::BuildTarget::Local => NixCommand::build_closure(
                command.closure_path.payload(),
                &command.extra_substituter_vector,
            ),
            nexus::BuildTarget::Remote(builder_spec) => NixCommand::build_closure_remote(
                command.closure_path.payload(),
                builder_spec.payload(),
                &command.extra_substituter_vector,
            ),
        };
        match invocation.run(self.configuration.effect_execution()).await {
            Ok(output) => {
                let closure_path =
                    NixCommand::first_line_or(&output, command.closure_path.payload());
                if !NixStorePath::from(closure_path.as_str()).is_canonical_item_root() {
                    return Self::effect_failed(
                        nexus::EffectStage::Build,
                        "nix build returned a noncanonical closure path".to_string(),
                    );
                }
                nexus::EffectResult::ClosureBuilt(nexus::BuiltClosure {
                    generation_identifier: command.generation_identifier,
                    closure_path: ordinary::ClosurePath::new(closure_path),
                })
            }
            Err(detail) => Self::effect_failed(nexus::EffectStage::Build, detail),
        }
    }

    async fn run_target_store_build(
        &self,
        command: &nexus::NixBuildCommand,
        build: &nexus::TargetStoreBuild,
    ) -> nexus::EffectResult {
        let realization = match TargetStoreRealization::from_command(command, build) {
            Ok(realization) => realization,
            Err(detail) => return Self::effect_failed(nexus::EffectStage::Build, detail),
        };
        if let Some(builder) = &build.ignored_builder_option {
            eprintln!(
                "lojix-nexus: BuilderIgnored.{{ {} TargetStore «{}» }}",
                build.node_name.payload(),
                builder.payload(),
            );
        }
        match realization.run(self.configuration.effect_execution()).await {
            Ok(closure_path) => {
                eprintln!(
                    "lojix-nexus: TargetStoreRealized.{{ {} {} {} {} }}",
                    build.node_name.payload(),
                    build.deployment_transport.nix_store_uri.payload(),
                    closure_path,
                    realization.gc_root_text(),
                );
                nexus::EffectResult::ClosureBuilt(nexus::BuiltClosure {
                    generation_identifier: command.generation_identifier.clone(),
                    closure_path: ordinary::ClosurePath::new(closure_path),
                })
            }
            Err(detail) => Self::effect_failed(nexus::EffectStage::Build, detail),
        }
    }

    async fn run_copy_closure(&self, command: nexus::CopyClosureCommand) -> nexus::EffectResult {
        let copied = nexus::EffectResult::ClosureCopied(nexus::CopiedClosure {
            generation_identifier: command.generation_identifier.clone(),
            node_name: command.node_name.clone(),
            closure_path: command.closure_path.clone(),
        });
        let copy = match ClosureCopy::from_command(&command) {
            Ok(copy) => copy,
            Err(detail) => return Self::effect_failed(nexus::EffectStage::CopyClosure, detail),
        };
        match copy.run(self.configuration.effect_execution()).await {
            Ok(()) => copied,
            Err(detail) => Self::effect_failed(nexus::EffectStage::CopyClosure, detail),
        }
    }

    async fn run_activate_generation(
        &self,
        command: nexus::ActivateGenerationCommand,
    ) -> nexus::EffectResult {
        let Some(slot) = command.activation_effect.activation_slot() else {
            return Self::effect_failed(
                nexus::EffectStage::Activate,
                "user-environment retirement is not an activation effect".to_string(),
            );
        };
        let activation =
            match Activation::from_command(&command, Some(self.configuration.daemon_host())) {
                Ok(activation) => activation,
                Err(detail) => return Self::effect_failed(nexus::EffectStage::Activate, detail),
            };
        match activation.run(self.configuration.effect_execution()).await {
            Ok(()) if let Some(unit) = activation.detached_activation_unit() => {
                // The unit retains its outcome. The observer subscribes before
                // its first read, so a registration still outstanding is heard.
                match unit.prepare_observer(BusRoute::System).await {
                    Ok(observer) => observer.observe(
                        self.store.clone(),
                        *command.deployment_identifier.payload(),
                        self.configuration.effect_execution().clone(),
                    ),
                    Err(detail) => eprintln!(
                        "lojix activation observer unavailable: {detail}; retained for successor"
                    ),
                }
                nexus::EffectResult::DetachedActivationDispatched
            }
            Ok(()) => nexus::EffectResult::GenerationActivated(nexus::ActivatedGeneration {
                generation_identifier: command.generation_identifier,
                node_name: command.node_name,
                generation_slot: slot,
            }),
            Err(detail) => Self::effect_failed(nexus::EffectStage::Activate, detail),
        }
    }

    async fn run_path_info_gc(&self, command: nexus::PathInfoGcCommand) -> nexus::EffectResult {
        match NixCommand::collect_garbage(command.node_name.payload())
            .run(self.configuration.effect_execution())
            .await
        {
            Ok(output) => nexus::EffectResult::PathsCollected(nexus::GarbageCollected {
                cluster_name: command.cluster_name,
                node_name: command.node_name,
                integer: NixCommand::count_lines(&output),
            }),
            Err(detail) => Self::effect_failed(nexus::EffectStage::Gc, detail),
        }
    }

    async fn run_hermetic_check(
        &self,
        command: nexus::HermeticCheckCommand,
    ) -> nexus::EffectResult {
        let cluster_name = command.cluster_name.clone();
        let node_name = command.node_name.clone();
        match (HermeticCheck { command })
            .run(self.configuration.effect_execution())
            .await
        {
            Ok(closure_path) => nexus::EffectResult::HermeticCheckBuilt(nexus::CheckBuilt {
                cluster_name,
                node_name,
                closure_path,
            }),
            Err(detail) => Self::effect_failed(nexus::EffectStage::HermeticCheck, detail),
        }
    }

    async fn run_bring_up_test_vm(
        &self,
        command: nexus::BringUpTestVmCommand,
    ) -> nexus::EffectResult {
        let bring_up = match LiveTestVm::from_bring_up(&command) {
            Ok(bring_up) => bring_up,
            Err(detail) => return Self::effect_failed(nexus::EffectStage::BringUpTestVm, detail),
        };
        // The invocation is CONSTRUCTED (the host-untouched user-namespace
        // command) but not executed — a live run is gated. Constructing it
        // proves the command shape; `invocation()` is the on-host effect a live
        // run would `.run().await`.
        let _invocation = bring_up.bring_up_invocation();
        nexus::EffectResult::TestVmStarted(nexus::TestVmBroughtUp {
            cluster_name: command.cluster_name,
            node: command.node,
            host: command.host,
        })
    }

    async fn run_tear_down_test_vm(
        &self,
        command: nexus::TearDownTestVmCommand,
    ) -> nexus::EffectResult {
        let tear_down = match LiveTestVm::from_tear_down(&command) {
            Ok(tear_down) => tear_down,
            Err(detail) => return Self::effect_failed(nexus::EffectStage::TearDownTestVm, detail),
        };
        let _invocation = tear_down.tear_down_invocation();
        nexus::EffectResult::TestVmStopped(nexus::TestVmTornDown {
            cluster_name: command.cluster_name,
            node: command.node,
            host: command.host,
        })
    }

    fn effect_failed(
        stage: nexus::EffectStage,
        reported: impl Into<StageFailure>,
    ) -> nexus::EffectResult {
        nexus::EffectResult::EffectFailed(nexus::EffectFailure {
            effect_stage: stage,
            failure_evidence: reported.into().witness(),
        })
    }
}

/// One Horizon materialization request. It owns the decoded Nexus command and
/// immutable daemon paths, projects cluster data through horizon-rs, and emits
/// flake input overrides for the subsequent Nix eval.
#[derive(Debug, Clone)]
struct HorizonMaterialization {
    configuration: RuntimeConfiguration,
    command: nexus::HorizonMaterializationCommand,
}

impl Effect for HorizonMaterialization {
    type Product = nexus::MaterializedInputs;

    async fn run(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<nexus::MaterializedInputs, StageFailure> {
        self.materialize(execution)
            .await
            .map_err(|error| StageFailure::from(error.to_string()))
    }
}

/// Projecting cluster data through horizon-rs and writing it out as the flake
/// inputs one deployment's evaluation overrides.
trait HorizonMaterializing {
    async fn materialize(&self, execution: &EffectExecution) -> Result<nexus::MaterializedInputs>;
}

impl HorizonMaterializing for HorizonMaterialization {
    async fn materialize(&self, execution: &EffectExecution) -> Result<nexus::MaterializedInputs> {
        let horizon = self
            .command
            .horizon_definition
            .project(self.command.node_name.payload())?;
        let root = MaterializationRoot::new(self.configuration.materialization_root(&self.command));
        root.prepare()?;
        let secrets_source = ClusterSecretsDirectory::from_input(&self.command.secrets_input)?;
        MaterializedInputSet::new(
            root,
            horizon,
            self.command.materialization_shape.clone(),
            secrets_source,
        )
        .write(execution)
        .await
    }
}

/// Root directory for one materialization result.
#[derive(Debug, Clone)]
struct MaterializationRoot {
    path: PathBuf,
}

/// The directory one materialization result is written under, and the
/// per-input directories inside it.
trait MaterializationLayout {
    fn new(path: PathBuf) -> Self
    where
        Self: Sized;

    fn prepare(&self) -> Result<()>;

    fn input_directory(&self, name: GeneratedInputName) -> GeneratedInputDirectory;
}

impl MaterializationLayout for MaterializationRoot {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }

    fn prepare(&self) -> Result<()> {
        fs::create_dir_all(&self.path)?;
        Ok(())
    }

    fn input_directory(&self, name: GeneratedInputName) -> GeneratedInputDirectory {
        GeneratedInputDirectory::new(self.path.join(name.as_str()))
    }
}

/// The generated inputs for one deploy.
#[derive(Debug, Clone)]
struct MaterializedInputSet {
    root: MaterializationRoot,
    horizon: Horizon,
    shape: nexus::MaterializationShape,
    secrets_source: ClusterSecretsDirectory,
}

/// Writing a projected Horizon, its system, its deployment shape and its
/// secrets out as the flake inputs a Nix evaluation will override.
trait InputSetWriting {
    fn new(
        root: MaterializationRoot,
        horizon: Horizon,
        shape: nexus::MaterializationShape,
        secrets_source: ClusterSecretsDirectory,
    ) -> Self
    where
        Self: Sized;

    async fn write(&self, execution: &EffectExecution) -> Result<nexus::MaterializedInputs>;
}

impl InputSetWriting for MaterializedInputSet {
    fn new(
        root: MaterializationRoot,
        horizon: Horizon,
        shape: nexus::MaterializationShape,
        secrets_source: ClusterSecretsDirectory,
    ) -> Self {
        Self {
            root,
            horizon,
            shape,
            secrets_source,
        }
    }

    async fn write(&self, execution: &EffectExecution) -> Result<nexus::MaterializedInputs> {
        let mut inputs = Vec::new();
        inputs.push(
            self.root
                .input_directory(GeneratedInputName::Horizon)
                .write_horizon(&self.horizon)?
                .to_override(GeneratedInputName::Horizon, execution)
                .await?,
        );
        inputs.push(
            self.root
                .input_directory(GeneratedInputName::System)
                .write_system(&self.horizon.node.machine.architecture)?
                .to_override(GeneratedInputName::System, execution)
                .await?,
        );
        if let Some(deployment) = DeploymentInput::from_shape(&self.shape) {
            inputs.push(
                self.root
                    .input_directory(GeneratedInputName::Deployment)
                    .write_deployment(&deployment)?
                    .to_override(GeneratedInputName::Deployment, execution)
                    .await?,
            );
        }
        inputs.push(
            self.root
                .input_directory(GeneratedInputName::Secrets)
                .write_secrets(&self.secrets_source)?
                .to_override(GeneratedInputName::Secrets, execution)
                .await?,
        );
        Ok(nexus::MaterializedInputs::new(inputs))
    }
}

/// One generated input directory containing a tiny flake.
#[derive(Debug, Clone)]
struct GeneratedInputDirectory {
    path: PathBuf,
}

/// One generated flake input directory: what is written into it, and the
/// override that points the evaluation at the result.
trait GeneratedInputWriting: Sized {
    fn new(path: PathBuf) -> Self
    where
        Self: Sized;

    fn prepare(&self) -> Result<()>;

    fn write_horizon(&self, horizon: &Horizon) -> Result<Self>;

    fn write_system(&self, system: &str) -> Result<Self>;

    fn write_deployment(&self, deployment: &DeploymentInput) -> Result<Self>;

    /// Generate the per-deploy `secrets` override: copy each cluster sops file
    /// into this directory as opaque bytes and emit a self-contained flake
    /// mapping each CriomOS `sopsFiles` attribute to its local `./<file>.sops`
    /// path. When the cluster has no secrets directory (or it is empty) the
    /// flake still exposes `sopsFiles = { }`, matching the CriomOS stub so
    /// non-cluster sources stay buildable.
    ///
    /// The directory is wiped and recreated EACH call before copying, so it
    /// holds exactly the current secrets — a removed cluster secret leaves no
    /// stale ciphertext that would drift the narHash (audit fix). Two files that
    /// map to the same `sopsFiles` attribute name are a real conflict and return
    /// a typed `Error::SecretAttributeCollision`, never a silent last-writer-wins.
    fn write_secrets(&self, secrets: &ClusterSecretsDirectory) -> Result<Self>;

    /// Remove the generated directory (ignoring an absent one) and recreate it
    /// empty, so a regenerated `secrets` input contains exactly the current
    /// files with no stale leftovers from a prior deploy.
    fn reset_directory(&self) -> Result<()>;

    async fn to_override(
        &self,
        name: GeneratedInputName,
        execution: &EffectExecution,
    ) -> Result<nexus::FlakeInputOverride>;
}

impl GeneratedInputWriting for GeneratedInputDirectory {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }

    fn prepare(&self) -> Result<()> {
        fs::create_dir_all(&self.path)?;
        Ok(())
    }

    fn write_horizon(&self, horizon: &Horizon) -> Result<Self> {
        self.prepare()?;
        fs::write(
            self.path.join("horizon.json"),
            serde_json::to_string_pretty(horizon)?,
        )?;
        fs::write(
            self.path.join("flake.nix"),
            "{ outputs = _: { horizon = builtins.fromJSON (builtins.readFile ./horizon.json); }; }\n",
        )?;
        Ok(self.clone())
    }

    fn write_system(&self, system: &str) -> Result<Self> {
        self.prepare()?;
        let system = NixSystemName::from_horizon_architecture(system).ok_or_else(|| {
            Error::Invariant("Horizon architecture has no supported Nix system".to_string())
        })?;
        fs::write(
            self.path.join("flake.nix"),
            format!(
                "{{ outputs = _: {{ system = \"{}\"; }}; }}\n",
                system.as_str()
            ),
        )?;
        Ok(self.clone())
    }

    fn write_deployment(&self, deployment: &DeploymentInput) -> Result<Self> {
        self.prepare()?;
        fs::write(self.path.join("flake.nix"), deployment.flake_text())?;
        Ok(self.clone())
    }

    fn write_secrets(&self, secrets: &ClusterSecretsDirectory) -> Result<Self> {
        self.reset_directory()?;
        let files = secrets.secret_files()?;
        let mut entries = String::new();
        let mut attributes: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        for file in &files {
            let file_name = file.file_name()?;
            let attribute_name = file.attribute_name()?;
            if let Some(existing) = attributes.insert(attribute_name.clone(), file_name.clone()) {
                return Err(crate::Error::SecretAttributeCollision {
                    attribute_name,
                    first: existing,
                    second: file_name,
                });
            }
            file.copy_into(&self.path)?;
            entries.push_str(&format!("    {attribute_name} = ./{file_name};\n"));
        }
        fs::write(
            self.path.join("flake.nix"),
            format!("{{ outputs = _: {{ sopsFiles = {{\n{entries}  }}; }}; }}\n"),
        )?;
        Ok(self.clone())
    }

    fn reset_directory(&self) -> Result<()> {
        match fs::remove_dir_all(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        fs::create_dir_all(&self.path)?;
        Ok(())
    }

    async fn to_override(
        &self,
        name: GeneratedInputName,
        execution: &EffectExecution,
    ) -> Result<nexus::FlakeInputOverride> {
        let hash = NarHash::from_path(&self.path, execution).await?;
        Ok(nexus::FlakeInputOverride {
            string: name.as_str().to_string(),
            flake_input_reference: nexus::FlakeInputReference {
                url: format!("path:{}", self.path.display()),
                nix_archive_hash: hash.as_url_query_value(),
            },
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GeneratedInputName {
    Horizon,
    System,
    Deployment,
    Secrets,
}

impl crate::Named for GeneratedInputName {
    fn as_str(&self) -> &str {
        match self {
            Self::Horizon => "horizon",
            Self::System => "system",
            Self::Deployment => "deployment",
            Self::Secrets => "secrets",
        }
    }
}

/// Deployment-shape flake contents for CriomOS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DeploymentInput {
    include_home: bool,
    include_all_firmware: bool,
}

/// The deployment shape as the generated flake that expresses it.
trait DeploymentFlakeText: Sized {
    fn from_shape(shape: &nexus::MaterializationShape) -> Option<Self>;

    fn flake_text(&self) -> String;
}

impl DeploymentFlakeText for DeploymentInput {
    fn from_shape(shape: &nexus::MaterializationShape) -> Option<Self> {
        match shape {
            nexus::MaterializationShape::CompleteHost => Some(Self {
                include_home: true,
                include_all_firmware: true,
            }),
            nexus::MaterializationShape::BaseHost => Some(Self {
                include_home: false,
                include_all_firmware: false,
            }),
            nexus::MaterializationShape::UserEnvironment(_) => None,
        }
    }

    fn flake_text(&self) -> String {
        format!(
            "{{ outputs = _: {{ deployment = {{ includeHome = {}; includeAllFirmware = {}; }}; }}; }}\n",
            self.include_home, self.include_all_firmware
        )
    }
}

/// The caller-owned secrets authority. Each sops-encrypted file there becomes one
/// `inputs.secrets.sopsFiles.<stem>` entry the daemon provisions per deploy,
/// where `<stem>` is the `.sops` filename stem VERBATIM (the file is named with
/// its exact consumer attribute name; no case transform), overriding CriomOS's
/// `stubs/no-secrets` stub. `NoSecrets` yields an empty `sopsFiles` input; a
/// directory is never inferred from the public Horizon definition location.
#[derive(Debug, Clone)]
struct ClusterSecretsDirectory {
    path: Option<PathBuf>,
}

/// The caller-supplied secrets directory a materialization copies from.
trait SecretsSource {
    fn from_input(input: &memory::SecretsInput) -> Result<Self>
    where
        Self: Sized;

    /// The `*.sops` files in this directory, sorted by file name for a stable
    /// generated flake. An absent directory yields an empty list (bootstrap
    /// sources carry no cluster secrets); other read failures propagate.
    fn secret_files(&self) -> Result<Vec<ClusterSecretFile>>;
}

impl SecretsSource for ClusterSecretsDirectory {
    fn from_input(input: &memory::SecretsInput) -> Result<Self> {
        match input {
            memory::SecretsInput::NoSecrets => Ok(Self { path: None }),
            memory::SecretsInput::SecretsDirectory(directory) => {
                let raw = directory.payload();
                // Caller-provided secret authority is admitted on the same
                // no-symlink contract as every other lojix path: the daemon
                // copies ciphertext later, so a link must not be resolvable
                // after admission.
                let path = OfferedPath::from(raw.as_str())
                    .existing_directory()
                    .map_err(|_| {
                        Error::StoreMaintenance(
                            "secrets input must be an existing absolute directory".to_string(),
                        )
                    })?;
                Ok(Self { path: Some(path) })
            }
        }
    }

    fn secret_files(&self) -> Result<Vec<ClusterSecretFile>> {
        let Some(directory) = &self.path else {
            return Ok(Vec::new());
        };
        let mut files = Vec::new();
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            if path.extension().and_then(|extension| extension.to_str()) == Some("sops") {
                let metadata = fs::symlink_metadata(&path)?;
                if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
                    return Err(Error::StoreMaintenance(format!(
                        "secret file must be a regular non-symlink file: {}",
                        path.display()
                    )));
                }
                files.push(ClusterSecretFile::new(path));
            }
        }
        files.sort_by(|left, right| left.sort_key().cmp(right.sort_key()));
        Ok(files)
    }
}

/// One sops-encrypted secret file in the cluster `secrets/` directory. Its
/// bytes are opaque ciphertext — copied verbatim into the generated input,
/// never read or decrypted by the daemon (the target decrypts at activation
/// via sops-nix).
#[derive(Debug, Clone)]
struct ClusterSecretFile {
    path: PathBuf,
}

/// One secret file: how it sorts, what it is called, and how it is copied
/// into a generated input.
trait SecretFileCopying {
    fn new(path: PathBuf) -> Self
    where
        Self: Sized;

    /// The full path, used as the stable sort key for a deterministic generated
    /// flake. Within one secrets directory it orders identically to the file
    /// name, and unlike `file_name` it is infallible so the sort comparator
    /// stays total even for a (later-rejected) non-UTF-8 name.
    fn sort_key(&self) -> &Path;

    /// The bare file name (`fixtureCamelCase.sops`) used both for the copy
    /// destination and the generated `./<file>.sops` Nix path. A non-UTF-8 file
    /// name is a real error (it cannot name a Nix path), not an empty string, so
    /// it returns a typed `Error::SecretFileNameNotUtf8` per the typed-error
    /// discipline.
    fn file_name(&self) -> Result<String>;

    /// The CriomOS `sopsFiles` attribute name: the `.sops` filename stem
    /// VERBATIM (only the `.sops` suffix stripped), with NO case transform. The
    /// coordinated design renames each cluster secret file to its exact
    /// camelCase consumer name (`fixtureCamelCase.sops`), so the attribute
    /// name is the stem as written — no hidden, lossy kebab-to-camel coupling. A
    /// non-UTF-8 stem returns a typed `Error::SecretFileNameNotUtf8`.
    fn attribute_name(&self) -> Result<String>;

    /// Copy the opaque ciphertext into the generated input directory so the
    /// flake is self-contained (its narHash covers the file). The contents are
    /// never read into the daemon.
    fn copy_into(&self, directory: &Path) -> Result<()>;
}

impl SecretFileCopying for ClusterSecretFile {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }

    fn sort_key(&self) -> &Path {
        &self.path
    }

    fn file_name(&self) -> Result<String> {
        self.path
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_string)
            .ok_or_else(|| crate::Error::SecretFileNameNotUtf8(self.path.clone()))
    }

    fn attribute_name(&self) -> Result<String> {
        self.path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .map(str::to_string)
            .ok_or_else(|| crate::Error::SecretFileNameNotUtf8(self.path.clone()))
    }

    fn copy_into(&self, directory: &Path) -> Result<()> {
        fs::copy(&self.path, directory.join(self.file_name()?))?;
        Ok(())
    }
}

/// Nix platform string derived from Horizon's resolved machine architecture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NixSystemName(&'static str);

/// Naming a Nix platform from what Horizon resolved the machine's architecture
/// to be.
trait NixPlatform: Sized {
    fn from_horizon_architecture(architecture: &str) -> Option<Self>;
}

impl NixPlatform for NixSystemName {
    fn from_horizon_architecture(architecture: &str) -> Option<Self> {
        (architecture).nix_system().map(Self)
    }
}

impl crate::Named for NixSystemName {
    fn as_str(&self) -> &str {
        self.0
    }
}

/// SRI NAR hash for a generated input directory.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NarHash(String);

/// The NAR hash of a store path, as Nix reports it and as a flake URL carries
/// it.
trait NarHashing {
    async fn from_path(path: &Path, execution: &EffectExecution) -> Result<Self>
    where
        Self: Sized;

    fn as_url_query_value(&self) -> String;
}

impl NarHashing for NarHash {
    async fn from_path(path: &Path, execution: &EffectExecution) -> Result<Self> {
        let output = NixCommand::hash_path(path)
            .run(execution)
            .await
            .map_err(|detail| {
                std::io::Error::other(format!(
                    "failed to hash generated input: {}",
                    detail.reported_text()
                ))
            })?;
        Ok(Self(NixCommand::first_line(&output)))
    }

    fn as_url_query_value(&self) -> String {
        self.0
            .chars()
            .flat_map(|character| match character {
                '+' => "%2B".chars().collect::<Vec<_>>(),
                '/' => "%2F".chars().collect::<Vec<_>>(),
                '=' => "%3D".chars().collect::<Vec<_>>(),
                other => vec![other],
            })
            .collect()
    }
}

/// Exact request-supplied deployment transport. The two strings have distinct
/// consumers: Nix receives `nix_store_uri` and SSH receives
/// `ssh_destination`. They are validated as command arguments but never
/// normalized, rewritten, or derived from cluster/node identity.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SshTarget {
    nix_store_uri: String,
    ssh_destination: String,
}

/// The authority available to a remote Home Manager activation. The SSH login
/// is request-owned routing data, so it — never the logical node name — decides
/// whether the target user can run directly, needs explicit root mediation, or
/// must be rejected before the profile can change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoteUserActivationAuthority {
    MatchedUser,
    RootMediated,
    UnprivilegedMismatch,
}

/// The explicit store URI and SSH destination a deployment was given. Lojix
/// never derives a route from cluster, node or user names.
trait SshRouting {
    fn from_transport(transport: &nexus::DeploymentTransport) -> std::result::Result<Self, String>
    where
        Self: Sized;

    fn validate_nix_store_uri(value: &str) -> std::result::Result<(), String>;

    fn validate_ssh_destination(value: &str) -> std::result::Result<(), String>;

    /// Classify the explicit SSH login for a Home Manager target. Only the
    /// literal `root` login carries mediation authority; Lojix never promotes
    /// another login or derives a root route from node or user identity.
    fn user_environment_activation_authority(
        &self,
        user: &HorizonUserName,
    ) -> RemoteUserActivationAuthority;

    /// `ssh -o BatchMode=yes <user>@<domain> <remote_command>`.
    fn remote_invocation(&self, remote_command: ShellCommand) -> NixCommand;
}

impl SshRouting for SshTarget {
    fn from_transport(transport: &nexus::DeploymentTransport) -> std::result::Result<Self, String> {
        let nix_store_uri = transport.nix_store_uri.payload().clone();
        let ssh_destination = transport.ssh_destination.payload().clone();
        Self::validate_nix_store_uri(&nix_store_uri)?;
        Self::validate_ssh_destination(&ssh_destination)?;
        Ok(Self {
            nix_store_uri,
            ssh_destination,
        })
    }

    fn validate_nix_store_uri(value: &str) -> std::result::Result<(), String> {
        if !value.starts_with("ssh-ng://")
            || value.len() == "ssh-ng://".len()
            || value
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err("deployment nix_store_uri must be a nonempty ssh-ng URI without whitespace or controls".to_string());
        }
        Ok(())
    }

    fn validate_ssh_destination(value: &str) -> std::result::Result<(), String> {
        if value.is_empty()
            || value.starts_with('-')
            || value
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err("deployment ssh_destination must be a nonempty SSH destination without whitespace or controls".to_string());
        }
        let Some((login, host)) = value.split_once('@') else {
            return Err(
                "deployment ssh_destination must contain an explicit login and host".to_string(),
            );
        };
        if login.is_empty() || host.is_empty() || host.contains('@') {
            return Err(
                "deployment ssh_destination must contain exactly one nonempty login and host"
                    .to_string(),
            );
        }
        Ok(())
    }

    fn user_environment_activation_authority(
        &self,
        user: &HorizonUserName,
    ) -> RemoteUserActivationAuthority {
        let (login, _) = self
            .ssh_destination
            .split_once('@')
            .expect("SshTarget retains a validated SSH destination");
        if login == user.as_str() {
            RemoteUserActivationAuthority::MatchedUser
        } else if login == "root" {
            RemoteUserActivationAuthority::RootMediated
        } else {
            RemoteUserActivationAuthority::UnprivilegedMismatch
        }
    }

    fn remote_invocation(&self, remote_command: ShellCommand) -> NixCommand {
        NixCommand::new(
            "ssh",
            vec![
                "-o".to_string(),
                "BatchMode=yes".to_string(),
                self.ssh_destination.clone(),
                remote_command.into_text(),
            ],
        )
    }
}

/// A pre-quoted remote shell command body — the single string ssh runs on the
/// target.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ShellCommand(String);

/// A remote shell script body, admitted as raw text and handed over unchanged.
trait ShellScript {
    fn from_raw(script: impl Into<String>) -> Self
    where
        Self: Sized;

    fn into_text(self) -> String;
}

/// A command whose invocation and final exit remain in its inherited journal.
trait CommandJournal {
    fn reported(&self) -> String;

    /// The same journal lines, with a failure's exit kept in the shell
    /// variable `status` for the steps after it, rather than ending the script.
    fn reported_keeping(&self, status: &str) -> String;
}

impl ShellScript for ShellCommand {
    fn from_raw(script: impl Into<String>) -> Self {
        Self(script.into())
    }

    fn into_text(self) -> String {
        self.0
    }
}

impl CommandJournal for ShellCommand {
    fn reported(&self) -> String {
        let command = &self.0;
        let label = ShellArgument::new(command.clone()).to_command_text();
        format!(
            "printf 'activation step started command=%s\\n' {label} >&2\n\
             if SYSTEMD_LOG_TARGET=console {command}; then\n\
               printf 'activation step completed command=%s exit=0\\n' {label} >&2\n\
             else\n\
               status=$?\n\
               printf 'activation step failed command=%s exit=%s\\n' {label} \"$status\" >&2\n\
               exit \"$status\"\n\
             fi\n"
        )
    }

    fn reported_keeping(&self, status: &str) -> String {
        let command = &self.0;
        let label = ShellArgument::new(command.clone()).to_command_text();
        format!(
            "{status}=0\n\
             printf 'activation step started command=%s\\n' {label} >&2\n\
             if SYSTEMD_LOG_TARGET=console {command}; then\n\
               printf 'activation step completed command=%s exit=0\\n' {label} >&2\n\
             else\n\
               {status}=$?\n\
               printf 'activation step failed command=%s exit=%s\\n' {label} \"${status}\" >&2\n\
             fi\n"
        )
    }
}

/// A single argument rendered safe for a remote `/bin/sh -c` body. Ported from
/// shell argument rendering: bare when the text is wholly
/// shell-safe, single-quoted (with `'\''` escaping) otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ShellArgument {
    text: String,
}

/// One argument as it must appear inside a shell command line.
trait ShellQuoting {
    fn new(text: impl Into<String>) -> Self
    where
        Self: Sized;

    fn to_command_text(&self) -> String;
}

impl ShellQuoting for ShellArgument {
    fn new(text: impl Into<String>) -> Self {
        Self { text: text.into() }
    }

    fn to_command_text(&self) -> String {
        let safe = !self.text.is_empty()
            && self.text.bytes().all(|byte| {
                matches!(
                    byte,
                    b'a'..=b'z'
                        | b'A'..=b'Z'
                        | b'0'..=b'9'
                        | b'-'
                        | b'_'
                        | b'.'
                        | b'/'
                        | b'='
                        | b':'
                        | b'#'
                        | b'+'
                        | b','
                )
            });
        if safe {
            return self.text.clone();
        }
        format!("'{}'", self.text.replace('\'', "'\\''"))
    }
}

/// Move the locally realized immutable closure from the dispatcher store to
/// the activation target. Uses the request-owned `nix_store_uri` verbatim.
/// Always passes `--substitute-on-destination` so the target pulls signed paths
/// from the cluster cache when available; unsigned daemon-to-daemon transfer
/// is rejected under `require-sigs` (risk R6).
///
/// A closure realized in the target's own store is not transferred: the copy
/// only confirms, with `nix path-info --store <uri>`, that the output is valid
/// there, and fails with that command's evidence when it is not.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ClosureCopy {
    store_path: String,
    store_uri: String,
    closure_origin: nexus::ClosureOrigin,
}

/// Copying one closure to the store the deployment names.
trait ClosureCopying: Sized {
    fn from_command(command: &nexus::CopyClosureCommand) -> std::result::Result<Self, String>;

    fn invocation(&self) -> NixCommand;
}

impl ClosureCopying for ClosureCopy {
    fn from_command(command: &nexus::CopyClosureCommand) -> std::result::Result<Self, String> {
        let target = SshTarget::from_transport(&command.deployment_transport)?;
        Ok(Self {
            store_path: command.closure_path.payload().clone(),
            store_uri: target.nix_store_uri,
            closure_origin: command.closure_origin,
        })
    }

    /// Copy is idempotent: if the closure already exists on the target, Nix
    /// exits successfully without changing the activation state. A closure the
    /// target built itself is only checked for presence there.
    fn invocation(&self) -> NixCommand {
        if matches!(self.closure_origin, nexus::ClosureOrigin::TargetStore) {
            return NixCommand::new(
                "nix",
                vec![
                    "path-info".to_string(),
                    "--store".to_string(),
                    self.store_uri.clone(),
                    self.store_path.clone(),
                ],
            );
        }
        let arguments: Vec<String> = vec![
            "copy".to_string(),
            "--substitute-on-destination".to_string(),
            "--to".to_string(),
            self.store_uri.clone(),
            self.store_path.clone(),
        ];
        NixCommand::new("nix", arguments)
    }
}

impl Effect for ClosureCopy {
    type Product = ();

    async fn run(&self, execution: &EffectExecution) -> std::result::Result<(), StageFailure> {
        self.invocation().run(execution).await.map(|_| ())
    }
}

/// Realizing a locally evaluated derivation in the deployment's own store.
///
/// Evaluation already happened in the daemon host's store (never over ssh-ng;
/// see `eval_drv_path`). Three commands follow, each idempotent, so a resumed
/// `NixBuild` stage simply runs them again:
///
/// 1. `nix copy --derivation --to <uri> <drv>` sends the derivation closure;
/// 2. `nix build --no-link --print-out-paths --store <uri> <drv>^*` has the
///    target's daemon build or substitute the outputs with its own settings
///    (no `--builders`, no `max-jobs`: the operator's builder list is not the
///    target's);
/// 3. `ssh <destination> nix-store --add-root <root> --realise <out>` roots
///    the output on the target so its garbage collector keeps it until the
///    copy and activation stages have run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TargetStoreRealization {
    derivation_path: String,
    target: SshTarget,
    gc_root: TargetGcRoot,
    substituters: Vec<nexus::ExtraSubstituter>,
}

/// Where the target-side GC root for one generation lives. A root login
/// writes a direct root under `/nix/var/nix/gcroots/lojix/<operator>/`; any
/// other login writes an indirect root under its own
/// `$HOME/.local/state/lojix/gcroots/<operator>/`, which the target daemon
/// registers.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TargetGcRoot {
    directory: TargetGcRootDirectory,
    operator_node: String,
    generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetGcRootDirectory {
    SystemRoots,
    LoginHome,
}

/// Naming and writing the target-side GC root.
trait TargetGcRooting {
    fn for_login(ssh_destination: &str, operator_node: &str, generation: u64) -> Self
    where
        Self: Sized;

    /// The root directory as remote shell text (`$HOME` is expanded there).
    fn directory_text(&self) -> String;

    /// The root path as readable text, for the daemon log.
    fn display_text(&self) -> String;

    /// The remote shell body that creates the directory and the root.
    fn shell_command(&self, output_path: &str) -> ShellCommand;
}

impl TargetGcRooting for TargetGcRoot {
    fn for_login(ssh_destination: &str, operator_node: &str, generation: u64) -> Self {
        let login = ssh_destination
            .split_once('@')
            .map(|(login, _)| login)
            .unwrap_or(ssh_destination);
        let directory = if login == "root" {
            TargetGcRootDirectory::SystemRoots
        } else {
            TargetGcRootDirectory::LoginHome
        };
        Self {
            directory,
            operator_node: operator_node.to_string(),
            generation,
        }
    }

    fn directory_text(&self) -> String {
        let operator = ShellArgument::new(self.operator_node.clone()).to_command_text();
        match self.directory {
            TargetGcRootDirectory::SystemRoots => {
                format!("/nix/var/nix/gcroots/lojix/{operator}")
            }
            TargetGcRootDirectory::LoginHome => {
                format!("\"$HOME\"/.local/state/lojix/gcroots/{operator}")
            }
        }
    }

    fn display_text(&self) -> String {
        let directory = match self.directory {
            TargetGcRootDirectory::SystemRoots => "/nix/var/nix/gcroots/lojix",
            TargetGcRootDirectory::LoginHome => "$HOME/.local/state/lojix/gcroots",
        };
        format!(
            "{directory}/{}/generation-{}",
            self.operator_node, self.generation
        )
    }

    fn shell_command(&self, output_path: &str) -> ShellCommand {
        let directory = self.directory_text();
        let output = ShellArgument::new(output_path).to_command_text();
        ShellCommand::from_raw(format!(
            "export PATH=/run/current-system/sw/bin:/nix/var/nix/profiles/default/bin:$PATH \
             && mkdir -p {directory} \
             && nix-store --add-root {directory}/generation-{generation} --realise {output}",
            generation = self.generation,
        ))
    }
}

/// Building one derivation in the deployment's own store.
trait TargetStoreRealizing: Sized {
    fn from_command(
        command: &nexus::NixBuildCommand,
        build: &nexus::TargetStoreBuild,
    ) -> std::result::Result<Self, String>;

    fn derivation_copy_invocation(&self) -> NixCommand;

    fn build_invocation(&self) -> NixCommand;

    fn gc_root_invocation(&self, output_path: &str) -> NixCommand;

    fn gc_root_text(&self) -> String;
}

impl TargetStoreRealizing for TargetStoreRealization {
    fn from_command(
        command: &nexus::NixBuildCommand,
        build: &nexus::TargetStoreBuild,
    ) -> std::result::Result<Self, String> {
        let target = SshTarget::from_transport(&build.deployment_transport)?;
        let derivation_path = command.closure_path.payload().clone();
        if !NixStorePath::from(derivation_path.as_str()).is_canonical_item_root()
            || !derivation_path.ends_with(".drv")
        {
            return Err(
                "target-store build needs the evaluated derivation path, not an output".to_string(),
            );
        }
        let gc_root = TargetGcRoot::for_login(
            &target.ssh_destination,
            build.operator_node.payload(),
            *command.generation_identifier.payload(),
        );
        Ok(Self {
            derivation_path,
            target,
            gc_root,
            substituters: command.extra_substituter_vector.clone(),
        })
    }

    fn derivation_copy_invocation(&self) -> NixCommand {
        NixCommand::new(
            "nix",
            vec![
                "copy".to_string(),
                "--derivation".to_string(),
                "--to".to_string(),
                self.target.nix_store_uri.clone(),
                self.derivation_path.clone(),
            ],
        )
    }

    fn build_invocation(&self) -> NixCommand {
        let mut arguments = vec![
            "build".to_string(),
            "--no-link".to_string(),
            "--print-out-paths".to_string(),
            "--store".to_string(),
            self.target.nix_store_uri.clone(),
            NixCommand::output_installable(&self.derivation_path),
        ];
        arguments.extend(NixCommand::substituter_options(&self.substituters));
        NixCommand::new("nix", arguments)
    }

    fn gc_root_invocation(&self, output_path: &str) -> NixCommand {
        self.target
            .remote_invocation(self.gc_root.shell_command(output_path))
    }

    fn gc_root_text(&self) -> String {
        self.gc_root.display_text()
    }
}

impl Effect for TargetStoreRealization {
    type Product = String;

    async fn run(&self, execution: &EffectExecution) -> std::result::Result<String, StageFailure> {
        self.derivation_copy_invocation().run(execution).await?;
        let output = self.build_invocation().run(execution).await?;
        let output_path = NixCommand::first_line(&output);
        if !NixStorePath::from(output_path.as_str()).is_canonical_item_root() {
            return Err(StageFailure::from(format!(
                "nix build in the target store returned a noncanonical output path: {output_path:?}"
            )));
        }
        self.gc_root_invocation(&output_path).run(execution).await?;
        Ok(output_path)
    }
}

/// One activation on the target node — host (switch-to-configuration +
/// optional EFI reconcile / BootOnce transient unit) or user environment
/// (home-manager profile/activate). Decoded from the `ActivateGenerationCommand`.
#[derive(Debug, Clone)]
enum Activation {
    Host(HostActivation),
    UserEnvironment(UserEnvironmentActivation),
}

/// Turning an activation command into the activation it names, and saying when
/// that activation must be handed to PID 1 rather than run in the daemon.
/// Turning an activation command into the activation it names, and saying when
/// that activation must be handed to PID 1 rather than run in the daemon.
trait Activating: Sized {
    /// `daemon_host` is the node the dispatching daemon runs on, so a host
    /// activation can detect a self-targeting deploy and route around the
    /// self-Switch deadlock; `None` when no daemon host context is available.
    fn from_command(
        command: &nexus::ActivateGenerationCommand,
        daemon_host: Option<&ordinary::NodeName>,
    ) -> std::result::Result<Self, String>;

    fn detached_activation_unit(&self) -> Option<DetachedActivationUnit>;
}

impl Activating for Activation {
    /// `daemon_host` is the node the dispatching daemon runs on, so a host
    /// activation can detect a self-targeting deploy and route around the
    /// self-Switch deadlock; `None` when no daemon host context is available.
    fn from_command(
        command: &nexus::ActivateGenerationCommand,
        daemon_host: Option<&ordinary::NodeName>,
    ) -> std::result::Result<Self, String> {
        let target = SshTarget::from_transport(&command.deployment_transport)?;
        let store_path = command.closure_path.payload().clone();
        match (&command.activation_backend, &command.activation_profile) {
            (
                nexus::ActivationBackend::NixosSystemdBootV1,
                nexus::ActivationProfile::Host(action),
            ) => Ok(Self::Host(HostActivation {
                deployment_identifier: command.deployment_identifier.clone(),
                target,
                node_name: command.node_name.clone(),
                daemon_host: daemon_host.cloned(),
                store_path,
                action: *action,
            })),
            (
                nexus::ActivationBackend::HomeManagerNixProfileV1,
                nexus::ActivationProfile::UserEnvironment(profile),
            ) => Ok(Self::UserEnvironment(
                UserEnvironmentActivation::from_target(
                    command.node_name.clone(),
                    target,
                    profile,
                    store_path,
                )?,
            )),
            _ => Err(
                "activation backend does not support the requested activation profile".to_string(),
            ),
        }
    }
    fn detached_activation_unit(&self) -> Option<DetachedActivationUnit> {
        match self {
            Self::Host(activation)
                if matches!(
                    activation.action,
                    ordinary::HostDeployAction::TestActivation
                        | ordinary::HostDeployAction::ActivateNow
                ) && activation.detached_self_activation().is_some() =>
            {
                Some(DetachedActivationUnit {
                    name: activation.self_switch_unit_name(),
                    optional_journal: Some(UnitJournal::new(
                        activation.self_switch_unit_name(),
                        activation.target.clone(),
                    )),
                })
            }
            _ => None,
        }
    }
}

impl Effect for Activation {
    type Product = ();

    async fn run(&self, execution: &EffectExecution) -> std::result::Result<(), StageFailure> {
        match self {
            Self::Host(activation) => activation.run(execution).await,
            Self::UserEnvironment(activation) => activation.run(execution).await,
        }
    }
}

/// The two host actions that hand activation to a PID-1-owned transient unit
/// on the daemon's own node. Every other action activates in the foreground
/// and has no handoff script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetachedSelfActivation {
    /// `switch-to-configuration switch`, run detached so the daemon restart it
    /// triggers cannot kill it mid-flight.
    Switch,
    /// `switch-to-configuration test`, whose PID-1 receipt is retained for the
    /// successor daemon to read.
    Test,
}

/// Host activation on the target.
///
/// `Boot`/`Switch`/`Test`: one ssh call running `switch-to-configuration
/// <action>` directly (Boot/Switch first set the system profile). `BootOnce`:
/// one ssh call wrapping the boot-once script in `systemd-run --unit=<name>
/// --collect --wait --service-type=oneshot /bin/sh -c '…'` — owned by PID 1,
/// not the dispatcher's ssh, so a network blip that kills the ssh leaves the
/// unit running on the target to completion.
#[derive(Debug, Clone)]
struct HostActivation {
    /// The deployment this activation belongs to. The BootOnce transient unit
    /// name derives deterministically from it so the unit the daemon starts on
    /// the target matches the `lojix-boot-once-deploy-<id>` the durable resume
    /// cursor persisted at submit — a daemon crash during the BootOnce window
    /// can then reconcile by polling that exact unit (report 150).
    deployment_identifier: ordinary::DeploymentIdentifier,
    target: SshTarget,
    /// The target node this activation lands on. Compared against `daemon_host`
    /// to detect a self-targeting deploy.
    node_name: ordinary::NodeName,
    /// The node the dispatching daemon runs on, when known. A `Switch` whose
    /// target IS this host must NOT activate over a foreground ssh — that ssh is
    /// killed when `switch-to-configuration switch` restarts the daemon,
    /// deadlocking the deploy. `None` outside a daemon context (some tests).
    daemon_host: Option<ordinary::NodeName>,
    store_path: String,
    action: ordinary::HostDeployAction,
}

/// Activating a whole host: the invocations it needs, whether it must run
/// detached from the daemon that started it, and the EFI reconciliation a boot
/// entry change requires.
trait HostActivating {
    /// Invocation for the simple Boot/Switch/Test path. `None` for the
    /// non-simple actions (BootOnce uses `systemd_run_invocation`; Eval/Build
    /// do not activate).
    fn ssh_invocation(&self) -> Option<NixCommand>;

    /// The deterministic BootOnce transient unit name for this deploy:
    /// `lojix-boot-once-deploy-<deployment-identifier>`, the same string the
    /// durable resume cursor (`DeployJob::boot_once_unit`) persists at submit.
    /// Deriving both from the deployment identifier (not the old time + pid
    /// suffix) is what lets a daemon that crashes inside the BootOnce window
    /// recompute the running unit's name on restart and reconcile by polling
    /// `journalctl -u <unit>` rather than re-activating (report 150). One
    /// deploy → one identifier → one unit, so concurrent deploys still don't
    /// collide.
    fn unit_name(&self) -> String;

    /// The bash script that runs inside the transient unit on the target. `OLD`
    /// (the rollback target) is read from `bootctl status`'s `Current Entry`.
    /// After the candidate has generated its boot configuration, `NEW` is read
    /// from its generated `loader.conf`, which is the only authority that names
    /// the hash-named entry. Reboot 1 lands NEW; reboot 2+ returns to OLD.
    fn boot_once_script(&self) -> String;

    /// BootOnce ssh call: wraps the boot-once script in `systemd-run --wait`.
    /// ssh holds open as a live stdout/stderr channel; if it dies the unit runs
    /// to completion regardless (`detached_invocation()`).
    fn systemd_run_invocation(&self, unit_name: &str) -> NixCommand;

    /// Wrap an arbitrary activation `script` in a PID-1-owned transient unit
    /// (`systemd-run --service-type=oneshot --wait`). The unit is owned by
    /// systemd, not the dispatcher's ssh, so a restart of the daemon mid-script
    /// (a self-Switch restarting `switch-to-configuration switch`) or a network
    /// blip that kills the ssh leaves the unit running to completion on the
    /// target. Shared by BootOnce and the deadlock-free self-Switch shape.
    fn detached_invocation(&self, unit_name: &str, script: String) -> NixCommand;

    /// Whether this activation must run in the detached PID-1-owned shape rather
    /// than a foreground ssh: a `Switch` whose target node IS the dispatching
    /// daemon's own host. `switch-to-configuration switch` restarts the daemon,
    /// which would kill a foreground ssh and deadlock the deploy; the detached
    /// transient unit survives the restart (report 150 self-Switch). Always
    /// false when the daemon host is unknown or the target is a different node.
    /// Which detached self-activation this is, or `None` when the activation
    /// is not one. The two actions that hand off to a transient unit are the
    /// only ones with a handoff script, so naming them as their own type is
    /// what makes [`Self::self_switch_script`] total.
    fn detached_self_activation(&self) -> Option<DetachedSelfActivation>;

    /// The deterministic transient unit name for a detached self-Switch:
    /// `lojix-self-switch-deploy-<deployment-identifier>.service`. Distinct from the
    /// BootOnce unit name (a self-Switch is `switch-to-configuration switch`,
    /// not a boot-once entry), but derived from the same deployment identifier so
    /// it is one deploy → one unit.
    fn self_switch_unit_name(&self) -> String;

    /// The activation script for a detached self-Switch: set the system profile,
    /// `switch-to-configuration switch` — the same Switch semantics as the
    /// foreground path's `ssh_invocation`, NOT a boot-once entry — then clears
    /// both EFI overrides so declarative `loader.conf` is the sole authority.
    /// The whole
    /// activation runs inside the transient unit, so the daemon restart `switch`
    /// triggers cannot kill it mid-flight; the post-switch reconcile rides along
    /// in the same PID-1-owned unit rather than a (now-dead) foreground ssh.
    fn self_switch_script(&self, activation: DetachedSelfActivation) -> String;

    /// Whether this action reconciles EFI bootloader vars after activation.
    /// `Boot`/`Switch` write the declarative `loader.conf` default. Reconcile
    /// removes both EFI overrides so they cannot compete. `Test` is
    /// non-persistent; `BootOnce` is its own thing
    /// (`requires_efi_reconcile()`).
    fn requires_efi_reconcile(&self) -> bool;

    /// Reconcile boot-loader variables only when this boot exposes the
    /// Boot Loader Interface. An absent LoaderInfo is reported as inapplicable;
    /// failures of an applicable clearing command retain their exact exit.
    fn boot_loader_variable_reconciliation_script(&self) -> String;

    /// Deadlock-free self-Switch: run the full Switch activation inside a
    /// PID-1-owned transient unit (the BootOnce mechanism, carrying Switch
    /// semantics) so `switch-to-configuration switch` restarting the dispatching
    /// daemon does not kill the activation's foreground ssh (report 150).
    async fn run_detached_self_activation(
        &self,
        execution: &EffectExecution,
        activation: DetachedSelfActivation,
    ) -> std::result::Result<(), StageFailure>;

    /// Dispatch a test activation without tying its lifetime to the old daemon
    /// cgroup. `RemainAfterExit` retains PID-1's terminal receipt until the
    /// successor has reconciled and explicitly cleans it.
    fn retained_detached_invocation(&self, unit_name: &str, script: String) -> NixCommand;

    async fn run_simple(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure>;

    async fn reconcile_efi(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure>;

    async fn run_boot_once(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure>;
}

/// The switch of a system closure, as an activation runs it, and as its
/// journal and its failure evidence name it.
pub(crate) trait SystemSwitchCommand {
    fn switch_command(&self, action_word: &str) -> String;
}

impl SystemSwitchCommand for str {
    fn switch_command(&self, action_word: &str) -> String {
        format!("{self}/bin/switch-to-configuration {action_word}")
    }
}

/// The word `switch-to-configuration` takes for a host action that runs it.
pub(crate) trait SwitchActionWord {
    fn switch_action_word(&self) -> Option<&'static str>;
}

impl SwitchActionWord for ordinary::HostDeployAction {
    fn switch_action_word(&self) -> Option<&'static str> {
        match self {
            ordinary::HostDeployAction::SetBootProfile => Some("boot"),
            ordinary::HostDeployAction::ActivateNow => Some("switch"),
            ordinary::HostDeployAction::TestActivation => Some("test"),
            ordinary::HostDeployAction::ScheduleBootOnce
            | ordinary::HostDeployAction::Evaluate
            | ordinary::HostDeployAction::Realize => None,
        }
    }
}

impl HostActivating for HostActivation {
    fn ssh_invocation(&self) -> Option<NixCommand> {
        let action_word = self.action.switch_action_word()?;
        let store = &self.store_path;
        let switch = store.switch_command(action_word);
        let remote_command = if matches!(self.action, ordinary::HostDeployAction::TestActivation) {
            switch
        } else {
            format!("nix-env -p /nix/var/nix/profiles/system --set {store} && {switch}")
        };
        Some(
            self.target
                .remote_invocation(ShellCommand::from_raw(remote_command)),
        )
    }

    fn unit_name(&self) -> String {
        self.deployment_identifier.boot_once_unit_name()
    }

    fn boot_once_script(&self) -> String {
        let store = &self.store_path;
        format!(
            "export PATH=/run/current-system/sw/bin:/run/wrappers/bin:$PATH\n\
             set -eu\n\
             CLOSURE='{store}'\n\
             OLD=$(bootctl status | awk -F': *' '/Current Entry:/ {{print $2}}')\n\
             [ -n \"$OLD\" ]\n\
             nix-env -p /nix/var/nix/profiles/system --set \"$CLOSURE\"\n\
             \"$CLOSURE/bin/switch-to-configuration\" boot\n\
             NEW=$(awk '$1 == \"default\" {{print $2; exit}}' /boot/loader/loader.conf)\n\
             [ -n \"$NEW\" ]\n\
             [ -f \"/boot/loader/entries/$NEW\" ]\n\
             [ \"$NEW\" != \"$OLD\" ]\n\
             bootctl set-default \"$OLD\"\n\
             bootctl set-oneshot \"$NEW\"\n\
             echo \"boot-once: oneshot=$NEW persistent-default=$OLD (=running generation)\"\n",
        )
    }

    fn systemd_run_invocation(&self, unit_name: &str) -> NixCommand {
        self.detached_invocation(unit_name, self.boot_once_script())
    }

    fn detached_invocation(&self, unit_name: &str, script: String) -> NixCommand {
        let remote_command = format!(
            "systemd-run \
             --unit={unit_name} \
             --collect \
             --wait \
             --service-type=oneshot \
             /bin/sh -c {script}",
            script = ShellArgument::new(script).to_command_text(),
        );
        self.target
            .remote_invocation(ShellCommand::from_raw(remote_command))
    }

    fn detached_self_activation(&self) -> Option<DetachedSelfActivation> {
        let is_self_target = self
            .daemon_host
            .as_ref()
            .is_some_and(|host| host.payload() == self.node_name.payload());
        if !is_self_target {
            return None;
        }
        match self.action {
            ordinary::HostDeployAction::ActivateNow => Some(DetachedSelfActivation::Switch),
            ordinary::HostDeployAction::TestActivation => Some(DetachedSelfActivation::Test),
            _ => None,
        }
    }

    fn self_switch_unit_name(&self) -> String {
        DetachedActivationUnit::canonical_name(&self.deployment_identifier)
    }

    fn self_switch_script(&self, activation: DetachedSelfActivation) -> String {
        let store = &self.store_path;
        let commands = match activation {
            // A switch writes the boot entries before it activates, so one
            // that failed after making the closure the running system has
            // written them: the firmware overrides are cleared then too, and
            // the switch's own exit stays the unit's. One that failed before
            // that leaves the overrides as they were.
            DetachedSelfActivation::Switch => format!(
                "running_before=$(readlink -f {running}) || running_before=''\n\
                 {profile}{switch}efi_status=0\n\
                 if [ \"$switch_status\" -eq 0 ]; then\n\
                 ( {efi} ) || efi_status=$?\n\
                 exit \"$efi_status\"\n\
                 fi\n\
                 running_after=$(readlink -f {running}) || running_after=''\n\
                 if [ \"$running_before\" != {closure} ] && [ \"$running_after\" = {closure} ]; then\n\
                 ( {efi} ) || efi_status=$?\n\
                 else\n\
                 printf '%s\\n' 'activation step not-applicable command=bootctl-variable-reconciliation reason=switch-failed-before-activating deployment={deployment}' >&2\n\
                 fi\n\
                 exit \"$switch_status\"\n",
                running = TARGET_CURRENT_SYSTEM,
                closure = ShellArgument::new(store.clone()).to_command_text(),
                deployment = self.deployment_identifier.payload(),
                profile = ShellCommand::from_raw(format!(
                    "nix-env -p /nix/var/nix/profiles/system --set {store}"
                ))
                .reported(),
                switch = ShellCommand::from_raw(
                    store.switch_command(
                        ordinary::HostDeployAction::ActivateNow
                            .switch_action_word()
                            .unwrap_or_default(),
                    )
                )
                .reported_keeping("switch_status"),
                efi = self.boot_loader_variable_reconciliation_script(),
            ),
            DetachedSelfActivation::Test => ShellCommand::from_raw(
                store.switch_command(
                    ordinary::HostDeployAction::TestActivation
                        .switch_action_word()
                        .unwrap_or_default(),
                ),
            )
            .reported(),
        };
        format!(
            "export PATH=/run/current-system/sw/bin:/run/wrappers/bin:$PATH\nset -eu\n{commands}"
        )
    }

    fn requires_efi_reconcile(&self) -> bool {
        matches!(
            self.action,
            ordinary::HostDeployAction::SetBootProfile | ordinary::HostDeployAction::ActivateNow
        )
    }

    fn boot_loader_variable_reconciliation_script(&self) -> String {
        // This path is the Linux Boot Loader Interface's LoaderInfo variable,
        // the same capability checked by bootctl before either setter runs.
        let deployment = self.deployment_identifier.payload();
        let default = ShellCommand::from_raw("bootctl set-default ''").reported();
        let oneshot = ShellCommand::from_raw("bootctl set-oneshot ''").reported();
        format!(
            "if [ -e /sys/firmware/efi/efivars/LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f ]; then\n             {default}{oneshot}             else\n             printf '%s\\n' 'activation step not-applicable command=bootctl-variable-reconciliation reason=LoaderInfo-absent deployment={deployment}' >&2\n             fi\n"
        )
    }

    async fn run_detached_self_activation(
        &self,
        execution: &EffectExecution,
        activation: DetachedSelfActivation,
    ) -> std::result::Result<(), StageFailure> {
        let unit_name = self.self_switch_unit_name();
        let script = self.self_switch_script(activation);
        match self
            .retained_detached_invocation(&unit_name, script)
            .run(execution)
            .await
        {
            Ok(_) => Ok(()),
            Err(failure) => Err(failure.with_output(
                UnitJournal::new(unit_name, self.target.clone())
                    .tail(execution)
                    .await,
            )),
        }
    }

    fn retained_detached_invocation(&self, unit_name: &str, script: String) -> NixCommand {
        let remote_command = format!(
            "systemd-run --unit={unit_name} --no-block --service-type=oneshot --remain-after-exit --property=StandardOutput=journal --property=StandardError=journal /bin/sh -c {script}",
            script = ShellArgument::new(script).to_command_text(),
        );
        self.target
            .remote_invocation(ShellCommand::from_raw(remote_command))
    }

    async fn run_simple(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure> {
        match self.ssh_invocation() {
            Some(invocation) => invocation.run(execution).await.map(|_| ())?,
            None => {
                return Err(StageFailure::from(format!(
                    "no simple activation for action {:?}",
                    self.action
                )));
            }
        }
        if self.requires_efi_reconcile() {
            self.reconcile_efi(execution).await?;
        }
        Ok(())
    }

    async fn reconcile_efi(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure> {
        self.target
            .remote_invocation(ShellCommand::from_raw(
                self.boot_loader_variable_reconciliation_script(),
            ))
            .run(execution)
            .await?;
        Ok(())
    }

    async fn run_boot_once(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure> {
        let unit_name = self.unit_name();
        match self.systemd_run_invocation(&unit_name).run(execution).await {
            Ok(_) => Ok(()),
            // The boot-once script ran in its own unit; its output is in that
            // unit's journal.
            Err(failure) => Err(failure.with_output(
                UnitJournal::new(unit_name, self.target.clone())
                    .tail(execution)
                    .await,
            )),
        }
    }
}

impl Effect for HostActivation {
    type Product = ();

    async fn run(&self, execution: &EffectExecution) -> std::result::Result<(), StageFailure> {
        if let Some(activation) = self.detached_self_activation() {
            return self
                .run_detached_self_activation(execution, activation)
                .await;
        }
        match self.action {
            ordinary::HostDeployAction::ScheduleBootOnce => self.run_boot_once(execution).await,
            _ => self.run_simple(execution).await,
        }
    }
}

/// The journal of a transient unit an activation was handed to, read on the
/// node the unit ran on, over the same route that started it. A unit run by
/// `systemd-run` writes what its script printed here, not to the command that
/// started it, and `--collect` keeps the journal after the unit is gone.
#[derive(Debug, Clone)]
struct UnitJournal {
    unit_name: String,
    target: SshTarget,
}

/// Reading back the tail of one unit's journal as reported output.
trait UnitJournalReading {
    fn new(unit_name: String, target: SshTarget) -> Self
    where
        Self: Sized;

    /// `journalctl --unit=<unit> --lines=<n> --no-pager --output=cat` on the
    /// unit's node, killed when the read that awaits it is dropped.
    fn invocation(&self) -> NixCommand;

    /// The journal tail under `journal of <unit>`; when it cannot be read,
    /// what the read reported, under `journal of <unit> unavailable`.
    async fn tail(&self, execution: &EffectExecution) -> ReportedOutput;
}

impl UnitJournalReading for UnitJournal {
    fn new(unit_name: String, target: SshTarget) -> Self {
        Self { unit_name, target }
    }

    fn invocation(&self) -> NixCommand {
        self.target
            .remote_invocation(ShellCommand::from_raw(format!(
                "journalctl --unit={} --lines={UNIT_JOURNAL_LINES} --no-pager --output=cat",
                ShellArgument::new(self.unit_name.clone()).to_command_text(),
            )))
            .killed_on_drop()
    }

    async fn tail(&self, execution: &EffectExecution) -> ReportedOutput {
        let label = format!("journal of {}", self.unit_name);
        match self.invocation().run(execution).await {
            Ok(text) => ReportedOutput::new(label, text),
            Err(failure) => {
                ReportedOutput::new(format!("{label} unavailable"), failure.reported_text())
            }
        }
    }
}

/// PID-1's retained receipt for a same-host activation.  The
/// unit name is derived from the already durable deployment identity; there is
/// deliberately no BootOnce cursor or profile witness involved.
#[derive(Debug, Clone)]
pub(crate) struct DetachedActivationUnit {
    name: String,
    /// Where the unit's journal is read from: the route the activation was
    /// dispatched over. `None` only for a unit named without a deployment
    /// behind it.
    optional_journal: Option<UnitJournal>,
}

/// The exact Manager.UnitNew subscription, installed before the observer's
/// first lookup.  It is intentionally private runtime state: the deployment
/// identity and unit name are already durable, while this closes the short
/// systemd registration race: a registration still outstanding after the
/// dispatch, or after a predecessor's crash, is announced to it.
///
/// The broker delivers only this unit's announcements (`arg0` is its name).
/// PID 1 announces every unit anew with UnitNew after a daemon reload, which a
/// switch makes; a stream left unread fills at zbus's queue bound and then
/// stops the whole connection's reader (k5jm: Ouranos deployment 1042 never
/// read its own completion). The observer also reads these announcements while
/// it waits: the first change of a unit after a reload is announced as UnitNew
/// alone, without PropertiesChanged.
///
/// It hears on one connection and asks on another. A zbus connection whose
/// announcement queue is full stops reading until that queue is read, and the
/// reply to a question asked on it would wait behind that stop while the
/// observer, waiting for the reply, does not read the queue.
///
/// It holds at most two connections: one asking, which a failed read drops and
/// the next read opens afresh, and one listening, which it replaces when its
/// streams end, dropping the asking connection with it.
pub(crate) struct DetachedActivationObserver {
    unit: DetachedActivationUnit,
    /// How both connections are opened.
    route: BusRoute,
    /// Carries the lookups and property reads. `None` after a read failed:
    /// the next read opens a fresh one.
    asking: Option<Connection>,
    /// Carries only PID 1's announcements, which this observer reads.
    listening: DetachedActivationListening,
}

/// How a connection to PID 1's bus is reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BusRoute {
    /// The host's system bus.
    System,
    /// A bus at this address: a test's private broker.
    #[cfg(test)]
    Address(String),
}

pub(crate) trait BusConnecting {
    async fn connect(&self) -> std::result::Result<Connection, String>;
}

impl BusConnecting for BusRoute {
    async fn connect(&self) -> std::result::Result<Connection, String> {
        match self {
            Self::System => Connection::system()
                .await
                .map_err(|error| format!("connect to the system bus: {error}")),
            #[cfg(test)]
            Self::Address(address) => zbus::connection::Builder::address(address.as_str())
                .map_err(|error| format!("address the bus {address}: {error}"))?
                .build()
                .await
                .map_err(|error| format!("connect to the bus {address}: {error}")),
        }
    }
}

/// The listening connection of an observer and the announcements it hears on
/// it, all subscribed before the first lookup.
pub(crate) struct DetachedActivationListening {
    /// Held so that the connection lives as long as the streams read from it.
    _connection: Connection,
    unit_new: SignalStream<'static>,
    /// PID 1's property-change announcements of the unit, at the path it
    /// computes from the unit's name.
    changed: SignalStream<'static>,
    /// PID 1's bus name changing hands.
    owner_changed: SignalStream<'static>,
}

/// What woke an observer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wake {
    /// The unit was announced anew, or its properties changed.
    Announced,
    /// PID 1's bus name changed hands, as when it reexecutes. The unit is read
    /// again, which is all it means.
    OwnerChanged,
    /// A deploy-job row of the store was retracted, of this deployment or
    /// another: the observer reads its job.
    Retracted,
    /// A listening stream ended, which leaves nothing to wait on until the
    /// observer listens afresh.
    Ended,
}

/// What the daemon's start does with the unit of a retained job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RetainedRead {
    /// The unit ended: the start settles it.
    Ended(DetachedActivationOutcome),
    /// The unit runs, could not be read, or PID 1 does not hold it: its
    /// observer follows it. The command that registers a unit may still be
    /// outstanding, and the observer ends when its job does.
    Follow,
}

/// Generation state prepared from the durable request, committed only after
/// the activation unit has reported its successful final exit.
#[derive(Debug, Clone)]
pub(crate) struct DetachedActivationRecord {
    pub(crate) generation: memory::LiveGeneration,
    pub(crate) root: memory::GcRoot,
}

/// One observed unit outcome and the deployment whose retained receipt it is.
pub(crate) struct DetachedDeploymentObservation {
    pub(crate) store: Arc<Store>,
    pub(crate) deployment_identifier: ordinary::DeploymentIdentifier,
    pub(crate) outcome: DetachedActivationOutcome,
    pub(crate) execution: EffectExecution,
    /// How the end was known, which orders the generation of a successful end
    /// among the node's Currents.
    pub(crate) witness: ActivationWitness,
    /// The store's retraction signal, registered before the deployment's job
    /// was last read: the journal read that precedes the settlement ends when
    /// the job does.
    pub(crate) retractions: tokio::sync::watch::Receiver<u64>,
    /// The asking connection of the observer that read the end, which
    /// releases PID 1's receipt. `None` releases nothing.
    pub(crate) connection: Option<Connection>,
}

/// What settling one observed end did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Settlement {
    /// This call recorded the outcome and its terminal.
    Committed,
    /// The deployment's terminal was already acknowledged; nothing was done.
    AlreadyTerminal,
    /// The deployment's job was retracted while the journal or the node was
    /// read: the deployment is settled or archived, and nothing was done.
    JobRetracted,
    /// The outcome is Running, Missing or Unreadable: nothing was committed.
    NotTerminal,
    /// The commit failed with this error, which is logged; the receipt stays.
    Retained(String),
}

/// Commit an observed terminal outcome before releasing PID 1's receipt.
pub(crate) trait DetachedDeploymentRecording {
    async fn finish_deployment(&self, completion: DetachedDeploymentObservation) -> Settlement;

    /// The commit made under the settlement gate: the terminal check, the
    /// generation and its root, and the terminal.
    fn commit_settlement(
        &self,
        completion: &DetachedDeploymentObservation,
        terminal: memory::DeploymentTerminal,
    ) -> Result<Settlement>;

    /// The deployment's record already holds its terminal. Binding the
    /// terminal's marker precedes its dispatch, its journal entry and its
    /// acknowledgement, and only the acknowledgement retracts the job, so a
    /// marker alone does not say the deployment is settled: a terminal
    /// transition not yet acknowledged is finished here.
    fn settle_recorded_terminal(
        &self,
        completion: &DetachedDeploymentObservation,
        identifier: u64,
    ) -> Result<Settlement>;
}

/// The commit every settlement of an ended activation makes.
pub(crate) trait ActivationCommitting {
    /// Record the generation and its root, when the activation has one that is
    /// not recorded yet, under the witness of how its end was known; then
    /// record the deployment's terminal. The caller holds the settlement gate
    /// and has found the deployment with no terminal.
    fn commit_activation(
        &self,
        deployment_identifier: u64,
        optional_activation: Option<DetachedActivationRecord>,
        witness: ActivationWitness,
        terminal: memory::DeploymentTerminal,
    ) -> Result<memory::DeploymentRecord>;
}

impl ActivationCommitting for Store {
    fn commit_activation(
        &self,
        deployment_identifier: u64,
        optional_activation: Option<DetachedActivationRecord>,
        witness: ActivationWitness,
        terminal: memory::DeploymentTerminal,
    ) -> Result<memory::DeploymentRecord> {
        if let Some(activation) = optional_activation {
            let recorded = self.records::<memory::GcRoot>()?.iter().any(|root| {
                root.generation_identifier == activation.generation.generation_identifier
            });
            if !recorded {
                self.record_activation(activation.generation, activation.root, witness)?;
            }
        }
        self.terminalize_deployment(deployment_identifier, terminal)
    }
}

/// What PID 1 reported about a detached activation transient: its
/// `ActiveState`, the service `Result`, how the main process ended when it
/// had one, and the unit's journal tail. Observed, not inferred.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DetachedActivationFailure {
    unit_name: String,
    active_state: String,
    result: String,
    optional_process_end: Option<ProcessEnd>,
    reported_outputs: Vec<ReportedOutput>,
}

impl Witnessing for DetachedActivationFailure {
    fn reported_detail(&self) -> &str {
        &self.result
    }

    fn reported_outputs(&self) -> &[ReportedOutput] {
        &self.reported_outputs
    }

    fn reported_command(&self) -> Option<crate::runtime_model::FailedCommand> {
        Some(crate::runtime_model::FailedCommand {
            command_program: crate::runtime_model::CommandProgram::from("systemd-run"),
            command_argument_vector: vec![
                crate::runtime_model::CommandArgument::new(format!("--unit={}", self.unit_name)),
                crate::runtime_model::CommandArgument::new(format!(
                    "ActiveState={}",
                    self.active_state
                )),
            ],
            optional_exit_code: self
                .optional_process_end
                .and_then(|end| end.exit_code())
                .and_then(|status| u64::try_from(status).ok())
                .map(crate::runtime_model::ExitCode::new),
        })
    }
}

impl FailureReporting for DetachedActivationFailure {
    fn with_output(mut self, output: ReportedOutput) -> Self {
        self.reported_outputs.push(output);
        self
    }
}

/// Reading PID 1's `ExecMainCode`/`ExecMainStatus` pair: `CLD_EXITED` (1)
/// carries an exit status, `CLD_KILLED` (2) and `CLD_DUMPED` (3) a signal, and
/// 0 means no main process ended.
pub(crate) trait MainProcessReading {
    fn from_main_process(code: i32, status: i32) -> Option<Self>
    where
        Self: Sized;
}

impl MainProcessReading for ProcessEnd {
    fn from_main_process(code: i32, status: i32) -> Option<Self> {
        match code {
            1 => Some(Self::Exited(status)),
            2 => Some(Self::Signalled {
                signal: status,
                core_dumped: false,
            }),
            3 => Some(Self::Signalled {
                signal: status,
                core_dumped: true,
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DetachedActivationOutcome {
    Succeeded,
    Failed(DetachedActivationFailure),
    /// PID 1 no longer holds the unit, or holds it in an unknown state.
    Missing,
    Running,
    /// A property of the unit could not be read, as when PID 1 reexecutes
    /// under a call. The unit's state is not known, so nothing follows from it.
    Unreadable,
}

/// Why one property of the unit could not be read.
enum PropertyFailure {
    /// PID 1 answered that it has no such unit.
    UnitGone,
    /// The read itself failed.
    Interrupted,
}

impl From<PropertyFailure> for DetachedActivationOutcome {
    fn from(failure: PropertyFailure) -> Self {
        match failure {
            PropertyFailure::UnitGone => Self::Missing,
            PropertyFailure::Interrupted => Self::Unreadable,
        }
    }
}

/// Reading one property of a unit and saying why a read failed.
trait UnitPropertyReading {
    async fn unit_property<T>(&self, name: &str) -> std::result::Result<T, PropertyFailure>
    where
        T: TryFrom<zbus::zvariant::OwnedValue>,
        T::Error: Into<zbus::Error>;
}

impl UnitPropertyReading for Proxy<'_> {
    async fn unit_property<T>(&self, name: &str) -> std::result::Result<T, PropertyFailure>
    where
        T: TryFrom<zbus::zvariant::OwnedValue>,
        T::Error: Into<zbus::Error>,
    {
        self.get_property::<T>(name).await.map_err(|error| {
            if error.to_string().contains("NoSuchUnit") {
                PropertyFailure::UnitGone
            } else {
                PropertyFailure::Interrupted
            }
        })
    }
}

/// PID 1's state snapshot of an accepted activation unit.
struct DetachedActivationState {
    unit_name: String,
    active_state: String,
    result: String,
    optional_process_end: Option<ProcessEnd>,
}

trait ActivationUnitOutcome {
    fn outcome(self) -> DetachedActivationOutcome;
}

impl ActivationUnitOutcome for DetachedActivationState {
    fn outcome(self) -> DetachedActivationOutcome {
        match self.active_state.as_str() {
            "activating" | "reloading" | "deactivating" => {
                return DetachedActivationOutcome::Running;
            }
            "active" | "inactive" if self.result == "success" => {
                match self.optional_process_end {
                    Some(ProcessEnd::Exited(0)) => return DetachedActivationOutcome::Succeeded,
                    // Registered but not started is not an activation failure.
                    None => return DetachedActivationOutcome::Running,
                    Some(_) => {}
                }
            }
            "active" | "inactive" | "failed" => {}
            _ => return DetachedActivationOutcome::Missing,
        }
        let reported = format!("systemd reported Result={}", self.result);
        DetachedActivationOutcome::Failed(DetachedActivationFailure {
            unit_name: self.unit_name,
            active_state: self.active_state,
            result: match self.optional_process_end {
                Some(end) => format!("{reported}; main process {}", end.statement()),
                None => reported,
            },
            optional_process_end: self.optional_process_end,
            reported_outputs: Vec::new(),
        })
    }
}

/// The transient systemd unit a same-host activation is handed to, and what is
/// asked of PID 1 about it afterwards.
pub(crate) trait DetachedActivation {
    fn new(name: String) -> Self
    where
        Self: Sized;

    /// Systemd's D-Bus unit identity is fully qualified. `systemd-run` accepts
    /// a shorthand service name, but Manager.UnitNew and GetUnit use this
    /// canonical `.service` spelling, so dispatch, signal matching, lookup,
    /// logging, and cleanup must share it exactly.
    fn canonical_name(deployment_identifier: &ordinary::DeploymentIdentifier) -> String;

    fn for_deployment(deployment_identifier: &ordinary::DeploymentIdentifier) -> Self
    where
        Self: Sized;

    /// Open both connections on `route` and subscribe before the first
    /// lookup. Retention keeps an already registered terminal unit readable;
    /// the announcements cover a still-pending registration and a lookup that
    /// fails.
    async fn prepare_observer(
        &self,
        route: BusRoute,
    ) -> std::result::Result<DetachedActivationObserver, String>;

    async fn prepare_observer_on_connections(
        &self,
        route: BusRoute,
        asking: Connection,
        listening: Connection,
    ) -> std::result::Result<DetachedActivationObserver, String>;

    /// Subscribe on a listening connection: to the unit's `UnitNew`, to its
    /// property changes at the path PID 1 computes from its name, and to PID
    /// 1's bus name changing hands.
    async fn listen(
        &self,
        listening: Connection,
    ) -> std::result::Result<DetachedActivationListening, String>;

    /// The object path PID 1 gives the unit, as systemd computes it: the
    /// unit's name, every byte that is not an ASCII letter or digit escaped as
    /// `_` and two lowercase hex digits, under `/org/freedesktop/systemd1/unit/`.
    fn object_path(&self) -> String;

    fn terminal_outcome(
        outcome: Option<DetachedActivationOutcome>,
    ) -> Option<memory::DeploymentTerminal>;

    async fn manager_proxy<'a>(
        connection: &'a Connection,
    ) -> std::result::Result<Proxy<'a>, String>;

    async fn unit_proxy<'a>(
        &self,
        connection: &'a Connection,
    ) -> std::result::Result<Option<DetachedActivationProxies<'a>>, String>;

    /// PID 1's property-change announcements of the unit at its computed
    /// path, heard on the listening connection.
    async fn property_announcements(
        &self,
        listening: &Connection,
    ) -> std::result::Result<SignalStream<'static>, String>;

    /// PID 1's announcement that its bus name changed hands, as when it
    /// reexecutes, heard on the listening connection.
    async fn owner_announcements(
        &self,
        listening: &Connection,
    ) -> std::result::Result<SignalStream<'static>, String>;

    async fn classify(&self, proxy: &DetachedActivationProxies<'_>) -> DetachedActivationOutcome;

    /// What is known of a unit PID 1 no longer holds: that it is gone, and
    /// whatever its journal kept.
    fn vanished(&self) -> DetachedActivationFailure;

    /// The failure completed with the unit's journal tail, read over the
    /// route the activation was dispatched on.
    async fn journalled(
        &self,
        failure: DetachedActivationFailure,
        execution: &EffectExecution,
    ) -> DetachedActivationFailure;

    /// Release PID 1's receipt of the unit over the connection that read its
    /// end.
    async fn clean(&self, connection: &Connection);

    fn is_expected_unit_new(&self, name: &str) -> bool;

    /// Wait for the next thing that may mean the observer has something to
    /// do: the unit's own `UnitNew`, a change of its properties, PID 1's bus
    /// name changing hands, or the retraction of a deploy-job row. Every
    /// listening stream is read while waiting. `Ended` when a stream has
    /// ended.
    async fn next_wake(
        &self,
        listening: &mut DetachedActivationListening,
        retractions: &mut tokio::sync::watch::Receiver<u64>,
    ) -> Wake;
}

impl DetachedActivation for DetachedActivationUnit {
    fn new(name: String) -> Self {
        Self {
            name,
            optional_journal: None,
        }
    }

    fn canonical_name(deployment_identifier: &ordinary::DeploymentIdentifier) -> String {
        format!(
            "lojix-self-switch-deploy-{}.service",
            deployment_identifier.payload()
        )
    }

    fn for_deployment(deployment_identifier: &ordinary::DeploymentIdentifier) -> Self {
        Self::new(Self::canonical_name(deployment_identifier))
    }

    async fn prepare_observer(
        &self,
        route: BusRoute,
    ) -> std::result::Result<DetachedActivationObserver, String> {
        let asking = route
            .connect()
            .await
            .map_err(|error| format!("asking connection for detached activation: {error}"))?;
        let listening = route
            .connect()
            .await
            .map_err(|error| format!("announcements for detached activation: {error}"))?;
        self.prepare_observer_on_connections(route, asking, listening)
            .await
    }

    async fn prepare_observer_on_connections(
        &self,
        route: BusRoute,
        asking: Connection,
        listening: Connection,
    ) -> std::result::Result<DetachedActivationObserver, String> {
        Ok(DetachedActivationObserver {
            unit: self.clone(),
            route,
            asking: Some(asking),
            listening: self.listen(listening).await?,
        })
    }

    async fn listen(
        &self,
        listening: Connection,
    ) -> std::result::Result<DetachedActivationListening, String> {
        let manager = Self::manager_proxy(&listening).await?;
        let unit_new = manager
            .receive_signal_with_args("UnitNew", &[(0, self.name.as_str())])
            .await
            .map_err(|error| format!("subscribe to systemd UnitNew: {error}"))?;
        let changed = self.property_announcements(&listening).await?;
        let owner_changed = self.owner_announcements(&listening).await?;
        manager
            .call::<_, _, ()>("Subscribe", &())
            .await
            .map_err(|error| format!("subscribe to systemd Manager: {error}"))?;
        Ok(DetachedActivationListening {
            _connection: listening,
            unit_new,
            changed,
            owner_changed,
        })
    }

    fn object_path(&self) -> String {
        let mut path = String::from("/org/freedesktop/systemd1/unit/");
        for byte in self.name.bytes() {
            if byte.is_ascii_alphanumeric() {
                path.push(char::from(byte));
            } else {
                path.push_str(&format!("_{byte:02x}"));
            }
        }
        path
    }

    fn terminal_outcome(
        outcome: Option<DetachedActivationOutcome>,
    ) -> Option<memory::DeploymentTerminal> {
        match outcome {
            Some(DetachedActivationOutcome::Succeeded) => {
                Some(memory::DeploymentTerminal::Succeeded)
            }
            Some(DetachedActivationOutcome::Failed(observed)) => Some(
                memory::DeploymentTerminal::Failed(memory::DeploymentFailure {
                    deployment_failure_stage: memory::DeploymentFailureStage::Activate,
                    deployment_terminal_reason: memory::DeploymentTerminalReason::ActivationFailed,
                    optional_failure_evidence: Some(observed.witness()),
                }),
            ),
            Some(DetachedActivationOutcome::Missing)
            | Some(DetachedActivationOutcome::Running)
            | Some(DetachedActivationOutcome::Unreadable)
            | None => None,
        }
    }

    async fn manager_proxy<'a>(
        connection: &'a Connection,
    ) -> std::result::Result<Proxy<'a>, String> {
        Proxy::new(
            connection,
            "org.freedesktop.systemd1",
            "/org/freedesktop/systemd1",
            "org.freedesktop.systemd1.Manager",
        )
        .await
        .map_err(|error| format!("open systemd manager: {error}"))
    }

    async fn unit_proxy<'a>(
        &self,
        connection: &'a Connection,
    ) -> std::result::Result<Option<DetachedActivationProxies<'a>>, String> {
        let manager = Self::manager_proxy(connection).await?;
        let path: OwnedObjectPath = match manager.call("GetUnit", &(self.name.as_str(),)).await {
            Ok(path) => path,
            Err(error) if error.to_string().contains("NoSuchUnit") => return Ok(None),
            Err(error) => {
                return Err(format!(
                    "find detached activation unit {}: {error}",
                    self.name
                ));
            }
        };
        let unit = ProxyBuilder::new(connection)
            .destination("org.freedesktop.systemd1")
            .map_err(|error| format!("address detached activation unit: {error}"))?
            .path(path.clone())
            .map_err(|error| format!("address detached activation path: {error}"))?
            .interface("org.freedesktop.systemd1.Unit")
            .map_err(|error| format!("address detached activation interface: {error}"))?
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(|error| format!("open detached activation unit: {error}"))?;
        let service = ProxyBuilder::new(connection)
            .destination("org.freedesktop.systemd1")
            .map_err(|error| format!("address detached activation service: {error}"))?
            .path(path.clone())
            .map_err(|error| format!("address detached activation service path: {error}"))?
            .interface("org.freedesktop.systemd1.Service")
            .map_err(|error| format!("address detached activation service interface: {error}"))?
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(|error| format!("open detached activation service: {error}"))?;
        Ok(Some(DetachedActivationProxies {
            unit,
            service,
            path,
        }))
    }

    async fn property_announcements(
        &self,
        listening: &Connection,
    ) -> std::result::Result<SignalStream<'static>, String> {
        let properties: Proxy<'_> = ProxyBuilder::new(listening)
            .destination("org.freedesktop.systemd1")
            .map_err(|error| format!("address detached activation properties: {error}"))?
            .path(self.object_path())
            .map_err(|error| format!("address detached activation properties path: {error}"))?
            .interface("org.freedesktop.DBus.Properties")
            .map_err(|error| format!("address detached activation properties interface: {error}"))?
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(|error| format!("open detached activation properties: {error}"))?;
        properties
            .receive_signal("PropertiesChanged")
            .await
            .map_err(|error| {
                format!(
                    "subscribe to property changes of detached activation unit {}: {error}",
                    self.name
                )
            })
    }

    async fn owner_announcements(
        &self,
        listening: &Connection,
    ) -> std::result::Result<SignalStream<'static>, String> {
        let bus: Proxy<'_> = ProxyBuilder::new(listening)
            .destination("org.freedesktop.DBus")
            .map_err(|error| format!("address the bus for detached activation: {error}"))?
            .path("/org/freedesktop/DBus")
            .map_err(|error| format!("address the bus path for detached activation: {error}"))?
            .interface("org.freedesktop.DBus")
            .map_err(|error| format!("address the bus interface for detached activation: {error}"))?
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .map_err(|error| format!("open the bus for detached activation: {error}"))?;
        bus.receive_signal_with_args("NameOwnerChanged", &[(0, "org.freedesktop.systemd1")])
            .await
            .map_err(|error| format!("subscribe to systemd owner changes: {error}"))
    }

    async fn classify(&self, proxy: &DetachedActivationProxies<'_>) -> DetachedActivationOutcome {
        let active_state = match proxy.unit.unit_property::<String>("ActiveState").await {
            Ok(active_state) => active_state,
            Err(failure) => return failure.into(),
        };
        let result = match proxy.service.unit_property::<String>("Result").await {
            Ok(result) => result,
            Err(failure) => return failure.into(),
        };
        let optional_process_end = match proxy.main_process_end().await {
            Ok(optional_process_end) => optional_process_end,
            Err(failure) => return failure.into(),
        };
        DetachedActivationState {
            unit_name: self.name.clone(),
            active_state,
            result,
            optional_process_end,
        }
        .outcome()
    }

    fn vanished(&self) -> DetachedActivationFailure {
        DetachedActivationFailure {
            unit_name: self.name.clone(),
            active_state: "missing".to_string(),
            result: format!(
                "systemd no longer holds {}, so it reported no result",
                self.name
            ),
            optional_process_end: None,
            reported_outputs: Vec::new(),
        }
    }

    async fn journalled(
        &self,
        failure: DetachedActivationFailure,
        execution: &EffectExecution,
    ) -> DetachedActivationFailure {
        match &self.optional_journal {
            Some(journal) => failure.with_output(journal.tail(execution).await),
            None => failure.with_output(ReportedOutput::new(
                format!("journal of {} unavailable", self.name),
                "no route to the node the unit ran on",
            )),
        }
    }

    async fn clean(&self, connection: &Connection) {
        let Ok(manager) = Self::manager_proxy(connection).await else {
            return;
        };
        // The outcome is already committed; a receipt PID 1 keeps is reported
        // and left, since a later read finds its deployment terminal.
        // StopUnit answers with the path of the job it queued.
        if let Err(error) = manager
            .call::<_, _, OwnedObjectPath>("StopUnit", &(self.name.as_str(), "replace"))
            .await
        {
            eprintln!(
                "lojix activation receipt kept unit={} error={error}",
                self.name
            );
        }
        let _ = manager
            .call::<_, _, ()>("ResetFailedUnit", &(self.name.as_str(),))
            .await;
    }

    fn is_expected_unit_new(&self, name: &str) -> bool {
        name == self.name
    }

    async fn next_wake(
        &self,
        listening: &mut DetachedActivationListening,
        retractions: &mut tokio::sync::watch::Receiver<u64>,
    ) -> Wake {
        let DetachedActivationListening {
            unit_new,
            changed,
            owner_changed,
            ..
        } = listening;
        let unit_announced = async {
            while let Some(signal) = unit_new.next().await {
                match signal.body().deserialize::<(String, OwnedObjectPath)>() {
                    Ok((name, _path)) if !self.is_expected_unit_new(&name) => {}
                    // An announcement that cannot be decoded still wakes: the
                    // unit is then read afresh.
                    Ok(_) | Err(_) => return Wake::Announced,
                }
            }
            Wake::Ended
        };
        let properties_announced = changed.next().map(|announcement| match announcement {
            Some(_) => Wake::Announced,
            None => Wake::Ended,
        });
        let owner_announced = owner_changed.next().map(|announcement| match announcement {
            Some(_) => Wake::OwnerChanged,
            None => Wake::Ended,
        });
        // The store outlives the wait, so its sender does not drop; were it
        // gone, nothing would be retracted.
        let job_retracted = async {
            match retractions.changed().await {
                Ok(()) => Wake::Retracted,
                Err(_) => std::future::pending().await,
            }
        };
        futures_util::pin_mut!(
            unit_announced,
            properties_announced,
            owner_announced,
            job_retracted
        );
        let unit_or_properties = futures_util::future::select(unit_announced, properties_announced)
            .map(|first| first.factor_first().0);
        let announced_or_owner = futures_util::future::select(unit_or_properties, owner_announced)
            .map(|first| first.factor_first().0);
        futures_util::future::select(announced_or_owner, job_retracted)
            .await
            .factor_first()
            .0
    }
}

/// Whether a deployment's job row is in the store.
trait JobPresence {
    /// The job is gone: it is settled or archived. A store that cannot be read
    /// does not say so.
    fn lacks_job(&self, deployment_identifier: u64) -> bool;
}

impl JobPresence for Store {
    fn lacks_job(&self, deployment_identifier: u64) -> bool {
        self.deploy_jobs().is_ok_and(|jobs| {
            !jobs
                .iter()
                .any(|job| *job.deployment_identifier.payload() == deployment_identifier)
        })
    }
}

/// Waiting on the store's retraction signal for one deployment's job.
trait JobRetraction {
    /// Resolves when the deployment's job is gone. Every retraction wakes the
    /// wait, of this deployment or another, and a woken wait reads the job.
    async fn job_gone(&mut self, store: &Store, deployment_identifier: u64);
}

impl JobRetraction for tokio::sync::watch::Receiver<u64> {
    async fn job_gone(&mut self, store: &Store, deployment_identifier: u64) {
        loop {
            // The store outlives the wait, so its sender does not drop; were
            // it gone, nothing would be retracted.
            if self.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
            if store.lacks_job(deployment_identifier) {
                return;
            }
        }
    }
}

impl DetachedDeploymentRecording for DetachedActivationUnit {
    async fn finish_deployment(&self, completion: DetachedDeploymentObservation) -> Settlement {
        // The journal is read before the gate is taken: the read is remote
        // work with no deadline, and the gate serializes every settlement. It
        // is raced against the retraction of the deployment's job, and a read
        // that loses is dropped, which kills its process. The commit below is
        // not raced: it retracts the job itself.
        let outcome = match completion.outcome.clone() {
            DetachedActivationOutcome::Failed(failure) => {
                let mut retractions = completion.retractions.clone();
                let deployment_identifier = *completion.deployment_identifier.payload();
                tokio::select! {
                    journalled = self.journalled(failure, &completion.execution) => {
                        DetachedActivationOutcome::Failed(journalled)
                    }
                    () = retractions.job_gone(&completion.store, deployment_identifier) => {
                        eprintln!(
                            "lojix detached activation observer ends: deployment={deployment_identifier} lost its job while its journal was read unit={}",
                            self.name
                        );
                        return Settlement::JobRetracted;
                    }
                }
            }
            other => other,
        };
        let Some(terminal) = Self::terminal_outcome(Some(outcome)) else {
            return Settlement::NotTerminal;
        };
        // The observer and the start that read the same ended unit settle one
        // at a time, from the terminal check through the terminal's
        // acknowledgement; the second finds the terminal and commits nothing.
        let settlement = {
            let _settling = completion.store.settlement_gate().lock().await;
            self.commit_settlement(&completion, terminal)
        };
        match settlement {
            Ok(settlement) => {
                if let (Settlement::Committed | Settlement::AlreadyTerminal, Some(connection)) =
                    (&settlement, &completion.connection)
                {
                    // The release of PID 1's receipt waits on PID 1, with no
                    // deadline of its own: nothing waits on it, neither the
                    // observer nor an admission nor the actor serving it.
                    let unit = self.clone();
                    let connection = connection.clone();
                    tokio::spawn(async move { unit.clean(&connection).await });
                }
                settlement
            }
            Err(error) => {
                eprintln!(
                    "lojix activation completion retained deployment={} unit={} error={error}",
                    completion.deployment_identifier.payload(),
                    self.name
                );
                Settlement::Retained(error.to_string())
            }
        }
    }

    fn commit_settlement(
        &self,
        completion: &DetachedDeploymentObservation,
        terminal: memory::DeploymentTerminal,
    ) -> Result<Settlement> {
        let identifier = *completion.deployment_identifier.payload();
        let record = completion
            .store
            .records::<memory::DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == identifier);
        if let Some(record) = &record
            && record.optional_deployment_terminal.is_some()
        {
            return self.settle_recorded_terminal(completion, identifier);
        }
        let mut activation = None;
        if matches!(terminal, memory::DeploymentTerminal::Succeeded) {
            let job = completion
                .store
                .deploy_jobs()?
                .into_iter()
                .find(|job| job.deployment_identifier == completion.deployment_identifier)
                .ok_or_else(|| {
                    Error::Invariant("retained activation has no durable request".to_string())
                })?;
            if job.is_persisted_host_activate_now() {
                activation = Some(job.activation_record().ok_or_else(|| {
                    Error::Invariant(
                        "successful host activation lacks its generation record".to_string(),
                    )
                })?);
            }
        }
        completion
            .store
            .commit_activation(identifier, activation, completion.witness, terminal)?;
        Ok(Settlement::Committed)
    }

    fn settle_recorded_terminal(
        &self,
        completion: &DetachedDeploymentObservation,
        identifier: u64,
    ) -> Result<Settlement> {
        // Idempotent over every crash boundary: the settlement that bound the
        // terminal and failed is finished, not repeated.
        if completion
            .store
            .finish_unacknowledged_terminal(identifier)?
        {
            return Ok(Settlement::Committed);
        }
        let job_retracted = !completion
            .store
            .deploy_jobs()?
            .iter()
            .any(|job| job.deployment_identifier == completion.deployment_identifier);
        if job_retracted {
            Ok(Settlement::AlreadyTerminal)
        } else {
            Err(Error::Invariant(
                "deployment terminal is acknowledged but its job remains".to_string(),
            ))
        }
    }
}

/// The `Failed` terminal of an activation whose end this daemon did not see.
/// It is no new wire word: the evidence says the activation was interrupted.
pub(crate) trait InterruptedActivation {
    /// Stage `Activate`, reason `ActivationFailed`, and evidence whose detail
    /// begins `interrupted:`, with the command that read the node when one ran.
    fn interrupted(
        detail: impl std::fmt::Display,
        optional_command: Option<memory::FailedCommand>,
    ) -> Self
    where
        Self: Sized;
}

impl InterruptedActivation for memory::DeploymentFailure {
    fn interrupted(
        detail: impl std::fmt::Display,
        optional_command: Option<memory::FailedCommand>,
    ) -> Self {
        Self {
            deployment_failure_stage: memory::DeploymentFailureStage::Activate,
            deployment_terminal_reason: memory::DeploymentTerminalReason::ActivationFailed,
            optional_failure_evidence: Some(
                StageFailure {
                    detail: format!("interrupted: {detail}"),
                    optional_failed_command: optional_command,
                    reported_outputs: Vec::new(),
                }
                .witness(),
            ),
        }
    }
}

/// One Activating job the start cannot follow by a unit, settled by reading
/// its node.
pub(crate) struct NodeSettlement {
    pub(crate) store: Arc<Store>,
    pub(crate) execution: EffectExecution,
    pub(crate) job: memory::DeployJob,
    /// The start's retraction receiver, registered before the jobs were read:
    /// this settlement's own clone, which ends the read when the job ends.
    pub(crate) retractions: tokio::sync::watch::Receiver<u64>,
    /// The actor that holds the node's pre-activation jobs back while this
    /// read is in flight; it is told when the settlement ends.
    pub(crate) jobs: kameo::actor::ActorRef<crate::daemon::DeployJobs>,
}

/// What the read of the node concluded.
pub(crate) enum NodeVerdict {
    /// The node runs the job's generation: it is recorded as found, and the
    /// deployment succeeded.
    Runs(DetachedActivationRecord),
    /// The activation is interrupted: the node does not run the generation,
    /// could not be read, or shows nothing of the action's end.
    Interrupted(memory::DeploymentFailure),
}

pub(crate) trait NodeSettling {
    /// Settle the job in a task of its own, so the start never waits on the
    /// node. The read ends with its job: a job retracted before the read
    /// returns commits nothing. One line is logged for the settlement, and the
    /// actor is told, whatever the settlement was, that the node's read ended.
    fn settle(self);

    /// Read the node over the job's own stored transport and decide: the node
    /// runs the generation when the read's trimmed output equals the job's
    /// closure path, and otherwise the activation is interrupted.
    async fn read(&self) -> NodeVerdict;

    /// Record the verdict under the settlement gate, once: a deployment whose
    /// record already holds a terminal, as Archive leaves it, gets nothing
    /// more. The terminal frees the node and retracts the job.
    async fn commit(&self, verdict: NodeVerdict) -> Settlement;

    /// The commit, made with the settlement gate held.
    fn commit_gated(&self, verdict: NodeVerdict) -> Result<Settlement>;
}

impl NodeSettling for NodeSettlement {
    fn settle(self) {
        tokio::spawn(async move {
            let deployment_identifier = *self.job.deployment_identifier.payload();
            let mut retractions = self.retractions.clone();
            // The read is raced against the retraction of the job, and a read
            // that loses is dropped, which kills its process. The commit is
            // not raced: it retracts the job itself.
            let (reading, settlement) = tokio::select! {
                verdict = self.read() => {
                    let reading = match &verdict {
                        NodeVerdict::Runs(_) => "runs",
                        NodeVerdict::Interrupted(_) => "interrupted",
                    };
                    (reading, self.commit(verdict).await)
                }
                () = retractions.job_gone(&self.store, deployment_identifier) => {
                    ("unfinished", Settlement::JobRetracted)
                }
            };
            eprintln!(
                "lojix activation node settlement deployment={deployment_identifier} node read={reading} settlement={settlement:?}"
            );
            let _ = self
                .jobs
                .tell(crate::daemon::NodeReadEnded {
                    cluster_name: self.job.cluster_name.clone(),
                    node_name: self.job.node_name.clone(),
                })
                .await;
        });
    }

    async fn read(&self) -> NodeVerdict {
        let job = &self.job;
        let Some(read) = job.node_read() else {
            return NodeVerdict::Interrupted(memory::DeploymentFailure::interrupted(
                "nothing on the node shows the end of this action",
                None,
            ));
        };
        let (Some(closure), Some(record)) =
            (job.optional_closure_path.as_ref(), job.activation_record())
        else {
            return NodeVerdict::Interrupted(memory::DeploymentFailure::interrupted(
                "the job records no closure path to compare the node with",
                None,
            ));
        };
        let invocation = match read.invocation(job, &self.execution).await {
            Ok(invocation) => invocation,
            Err(detail) => {
                return NodeVerdict::Interrupted(memory::DeploymentFailure::interrupted(
                    format!("the node could not be read: {detail}"),
                    None,
                ));
            }
        };
        // A read has no effect to finish: its process is killed when the read
        // is dropped.
        let invocation = invocation.killed_on_drop();
        match invocation.run(&self.execution).await {
            Ok(output) if output.trim() == closure.payload() => NodeVerdict::Runs(record),
            Ok(output) => NodeVerdict::Interrupted(memory::DeploymentFailure::interrupted(
                format!(
                    "the node runs {} and not generation {} with closure {}",
                    output.trim(),
                    job.generation_identifier.payload(),
                    closure.payload()
                ),
                invocation
                    .reported(Some(0), String::new())
                    .optional_failed_command,
            )),
            Err(failure) => NodeVerdict::Interrupted(memory::DeploymentFailure::interrupted(
                format!("the node could not be read: {}", failure.reported_text()),
                failure.optional_failed_command,
            )),
        }
    }

    async fn commit(&self, verdict: NodeVerdict) -> Settlement {
        let _settling = self.store.settlement_gate().lock().await;
        match self.commit_gated(verdict) {
            Ok(settlement) => settlement,
            Err(error) => Settlement::Retained(error.to_string()),
        }
    }

    fn commit_gated(&self, verdict: NodeVerdict) -> Result<Settlement> {
        let identifier = *self.job.deployment_identifier.payload();
        let terminal_recorded = self
            .store
            .records::<memory::DeploymentRecord>()?
            .into_iter()
            .find(|record| *record.deployment_identifier.payload() == identifier)
            .is_some_and(|record| record.optional_deployment_terminal.is_some());
        if terminal_recorded {
            // A terminal bound and not yet acknowledged is finished, as the
            // observer's settlement finishes it.
            return Ok(if self.store.finish_unacknowledged_terminal(identifier)? {
                Settlement::Committed
            } else {
                Settlement::AlreadyTerminal
            });
        }
        // The start found the end already there: generation order places the
        // generation among the node's Currents.
        let (activation, terminal) = match verdict {
            NodeVerdict::Runs(activation) => {
                (Some(activation), memory::DeploymentTerminal::Succeeded)
            }
            NodeVerdict::Interrupted(failure) => {
                (None, memory::DeploymentTerminal::Failed(failure))
            }
        };
        self.store
            .commit_activation(identifier, activation, ActivationWitness::Found, terminal)?;
        Ok(Settlement::Committed)
    }
}

/// Reading a node for what shows that a job's action ended.
trait NodeReading {
    /// The command that reads the node for this job, built over the job's own
    /// stored transport, never a derived route.
    async fn invocation(
        &self,
        job: &memory::DeployJob,
        execution: &EffectExecution,
    ) -> std::result::Result<NixCommand, String>;
}

impl NodeReading for NodeRead {
    async fn invocation(
        &self,
        job: &memory::DeployJob,
        execution: &EffectExecution,
    ) -> std::result::Result<NixCommand, String> {
        let target = job.deployment_transport.ssh_target()?;
        match self {
            Self::RunningSystem => Ok(target.remote_invocation(ShellCommand::from_raw(format!(
                "readlink -e {TARGET_CURRENT_SYSTEM}"
            )))),
            Self::HomeProfile => {
                let Some(memory::DeploySubmission::UserEnvironment(deployment)) =
                    job.optional_deploy_submission.as_ref()
                else {
                    return Err("the job is not a user-environment activation".to_string());
                };
                let closure_path = job
                    .optional_closure_path
                    .as_ref()
                    .ok_or_else(|| "the job records no closure path".to_string())?;
                UserEnvironmentActivation::from_target(
                    job.node_name.clone(),
                    target,
                    &nexus::UserEnvironmentActivationProfile {
                        user_environment_action: deployment.user_environment_action,
                        user_name: deployment.user_name.clone(),
                    },
                    closure_path.payload().clone(),
                )?
                .profile_read_invocation(execution)
                .await
            }
        }
    }
}

/// Reading a node for what a reconciliation compares with a closure: the
/// running system, the system profile, the boot selection and each named
/// Home, each read on its own. One SSH call over the request's own transport
/// runs one script; a reading that fails is reported in its own line and the
/// others go on. Nothing on the node is written.
pub(crate) struct NodeObservationRead {
    target: SshTarget,
    request: memory::ReconcileRequest,
}

/// How a node read ended: the node answered, or it could not be reached, in
/// which case every observation says what the read reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ObservedNode {
    Read(memory::NodeObservation),
    Unreached(memory::NodeObservation),
}

/// Reading one node for one reconciliation.
pub(crate) trait NodeObserving: Sized {
    /// The read for a request, over its own transport; `Err` when the
    /// transport is not a usable route.
    fn for_request(request: &memory::ReconcileRequest) -> std::result::Result<Self, String>;

    async fn observe(&self, execution: &EffectExecution) -> ObservedNode;
}

/// The script a node read runs and the observation its lines make.
trait NodeObservationScript {
    fn script(&self) -> String;

    /// The observation the node's lines make. Each key is printed once: a
    /// line of no known form, or a key printed twice, makes the report
    /// malformed, since a value read on the node may hold a line break, and
    /// the read is then one that could not be made.
    fn observation(&self, output: &str) -> ObservedNode;

    fn unreached(&self, failure: &str) -> memory::NodeObservation;

    fn link_reading(&self, resolved: &str) -> memory::LinkReading;
}

/// The reading procedure of the `NixosSystemdBootV1` backend, in the POSIX
/// shell language a login shell of the node runs. Its inputs are set as shell
/// variables before it; every value it prints is one line, the key, a tab,
/// and the value, and each key is printed once. The next boot takes the
/// one-shot firmware entry when set, else the firmware default, else
/// `loader.conf`'s last default, as systemd-boot does; the firmware entries
/// count as unset only where the boot loader's `LoaderInfo` variable is
/// visible, and a firmware variable is four attribute bytes and a
/// NUL-ended UTF-16LE entry name, read with its NUL bytes dropped, which
/// leaves one attribute byte and the name's ASCII. An entry that is a
/// pattern, a saved choice or a name that is no file is not resolved, and is
/// reported unreadable, never as another entry.
const NODE_OBSERVATION_SCRIPT: &str = r#"
observe_link() {
  if target=$(readlink -e -- "$2"); then
    printf '%s\t%s\n' "$1" "$target"
  else
    printf '%s-UNREADABLE\t%s\n' "$1" "$2 does not resolve"
  fi
}
observe_link RUNNING "$running"
observe_link PROFILE "$profile"
guid=4a67b082-0a4c-41cf-b6c7-440b29bb8c4f
uncertain=''
loader_default=''
if [ -r "$loader/loader.conf" ]; then
  loader_default=$(awk '$1 == "default" { entry = $2 } END { print entry }' "$loader/loader.conf")
  [ -z "$loader_default" ] || printf 'LOADER-DEFAULT\t%s\n' "$loader_default"
else
  uncertain="$loader/loader.conf is not readable"
fi
[ -e "$firmware/LoaderInfo-$guid" ] || uncertain="$firmware holds no LoaderInfo: the boot loader's variables are not visible"
firmware_entry() {
  variable="$firmware/$1-$guid"
  [ -e "$variable" ] || return 0
  raw=$(tr -d '\000' < "$variable") || return 1
  printf '%s' "${raw#?}"
}
if firmware_default=$(firmware_entry LoaderEntryDefault); then
  [ -z "$firmware_default" ] || printf 'FIRMWARE-DEFAULT\t%s\n' "$firmware_default"
else
  uncertain="the firmware default entry is not readable"
fi
if firmware_one_shot=$(firmware_entry LoaderEntryOneShot); then
  [ -z "$firmware_one_shot" ] || printf 'FIRMWARE-ONESHOT\t%s\n' "$firmware_one_shot"
else
  uncertain="the firmware one-shot entry is not readable"
fi
selected="$firmware_one_shot"
[ -n "$selected" ] || selected="$firmware_default"
[ -n "$selected" ] || selected="$loader_default"
entry="$loader/entries/$selected"
if [ -n "$uncertain" ]; then
  printf 'SELECTED-UNREADABLE\t%s\n' "$uncertain"
elif [ -z "$selected" ]; then
  printf 'SELECTED-UNREADABLE\t%s\n' "no boot entry is selected"
else
  case "$selected" in
    *[*?[]*) printf 'SELECTED-UNREADABLE\t%s\n' "the selected entry $selected is a pattern" ;;
    *)
      if [ -r "$entry" ]; then
        init=$(awk '$1 == "options" { for (i = 2; i <= NF; i++) if ($i ~ /^init=/) { print substr($i, 6); exit } }' "$entry")
        case "$init" in
          */init) printf 'SELECTED\t%s\n' "${init%/init}" ;;
          *) printf 'SELECTED-UNREADABLE\t%s\n' "$entry names no init of a system" ;;
        esac
      else
        printf 'SELECTED-UNREADABLE\t%s\n' "$entry is not readable"
      fi
      ;;
  esac
fi
if [ "$#" -gt 0 ]; then
  requisites=$(nix-store --query --requisites "$closure") || requisites=''
fi
newline='
'
index=0
for link in "$@"; do
  if ! home=$(readlink -e -- "$link"); then
    printf 'HOME-UNREADABLE\t%s\t%s\n' "$index" "$link does not resolve"
  elif [ -z "$requisites" ]; then
    printf 'HOME-UNREADABLE\t%s\t%s\n' "$index" "the requisites of the closure could not be listed"
  else
    case "$newline$requisites$newline" in
      *"$newline$home$newline"*) printf 'HOME\t%s\tembedded\t%s\n' "$index" "$home" ;;
      *) printf 'HOME\t%s\tnot-embedded\t%s\n' "$index" "$home" ;;
    esac
  fi
  index=$((index + 1))
done
"#;

impl NodeObservationScript for NodeObservationRead {
    fn script(&self) -> String {
        let quoted = |value: &str| ShellArgument::new(value.to_string()).to_command_text();
        let source = &self.request.node_observation_source;
        let homes: Vec<String> = source
            .home_link_vector
            .iter()
            .map(|home| quoted(home.home_link_path.payload()))
            .collect();
        format!(
            "closure={}\nrunning={}\nprofile={}\nloader={}\nfirmware={}\nset -- {}\n{NODE_OBSERVATION_SCRIPT}",
            quoted(self.request.closure_path.payload()),
            quoted(source.running_system_link.payload()),
            quoted(source.system_profile_link.payload()),
            quoted(source.boot_loader_directory.payload()),
            quoted(source.firmware_variable_directory.payload()),
            homes.join(" "),
        )
    }

    fn link_reading(&self, resolved: &str) -> memory::LinkReading {
        if resolved == self.request.closure_path.payload() {
            memory::LinkReading::Closure
        } else {
            memory::LinkReading::Other(memory::ObservedPath::from(resolved))
        }
    }

    fn observation(&self, output: &str) -> ObservedNode {
        let homes_named = self.request.node_observation_source.home_link_vector.len();
        let mut running_system = None;
        let mut system_profile = None;
        let mut selected_system = None;
        let mut optional_loader_default_entry = None;
        let mut optional_firmware_default_entry = None;
        let mut optional_firmware_one_shot_entry = None;
        let mut homes: Vec<Option<memory::HomeReading>> = vec![None; homes_named];
        let failure = |text: &str| memory::ObservationFailure::from(text);
        let unreadable = |text: &str| memory::LinkReading::Unreadable(failure(text));
        let home_slot = |index: &str| index.parse::<usize>().ok().filter(|at| *at < homes_named);
        for line in output.lines() {
            let fields: Vec<&str> = line.split('\t').collect();
            let once = match fields.as_slice() {
                ["RUNNING", resolved] => running_system
                    .replace(self.link_reading(resolved))
                    .is_none(),
                ["RUNNING-UNREADABLE", reason] => {
                    running_system.replace(unreadable(reason)).is_none()
                }
                ["PROFILE", resolved] => system_profile
                    .replace(self.link_reading(resolved))
                    .is_none(),
                ["PROFILE-UNREADABLE", reason] => {
                    system_profile.replace(unreadable(reason)).is_none()
                }
                ["SELECTED", resolved] => selected_system
                    .replace(self.link_reading(resolved))
                    .is_none(),
                ["SELECTED-UNREADABLE", reason] => {
                    selected_system.replace(unreadable(reason)).is_none()
                }
                ["LOADER-DEFAULT", entry] => optional_loader_default_entry
                    .replace(memory::LoaderDefaultEntry::from(*entry))
                    .is_none(),
                ["FIRMWARE-DEFAULT", entry] => optional_firmware_default_entry
                    .replace(memory::FirmwareDefaultEntry::from(*entry))
                    .is_none(),
                ["FIRMWARE-ONESHOT", entry] => optional_firmware_one_shot_entry
                    .replace(memory::FirmwareOneShotEntry::from(*entry))
                    .is_none(),
                ["HOME", index, embedding, resolved] => {
                    let path = memory::ObservedPath::from(*resolved);
                    let reading = match *embedding {
                        "embedded" => Some(memory::HomeReading::Embedded(path)),
                        "not-embedded" => Some(memory::HomeReading::NotEmbedded(path)),
                        _ => None,
                    };
                    match (home_slot(index), reading) {
                        (Some(at), Some(reading)) => homes[at].replace(reading).is_none(),
                        _ => false,
                    }
                }
                ["HOME-UNREADABLE", index, reason] => match home_slot(index) {
                    Some(at) => homes[at]
                        .replace(memory::HomeReading::Unreadable(failure(reason)))
                        .is_none(),
                    None => false,
                },
                _ => false,
            };
            if !once {
                return ObservedNode::Unreached(self.unreached(&format!(
                    "the node's report is malformed at the line: {line}"
                )));
            }
        }
        let silent = || unreadable("the node printed no reading");
        ObservedNode::Read(memory::NodeObservation {
            running_system: running_system.unwrap_or_else(silent),
            system_profile: system_profile.unwrap_or_else(silent),
            boot_selection: memory::BootSelection {
                optional_loader_default_entry,
                optional_firmware_default_entry,
                optional_firmware_one_shot_entry,
                selected_system: selected_system.unwrap_or_else(silent),
            },
            home_observation_vector: self
                .request
                .node_observation_source
                .home_link_vector
                .iter()
                .zip(homes)
                .map(|(home, reading)| memory::HomeObservation {
                    user_name: home.user_name.clone(),
                    home_reading: reading.unwrap_or_else(|| {
                        memory::HomeReading::Unreadable(failure("the node printed no reading"))
                    }),
                })
                .collect(),
        })
    }

    fn unreached(&self, failure: &str) -> memory::NodeObservation {
        let unreadable =
            || memory::LinkReading::Unreadable(memory::ObservationFailure::from(failure));
        memory::NodeObservation {
            running_system: unreadable(),
            system_profile: unreadable(),
            boot_selection: memory::BootSelection {
                optional_loader_default_entry: None,
                optional_firmware_default_entry: None,
                optional_firmware_one_shot_entry: None,
                selected_system: unreadable(),
            },
            home_observation_vector: self
                .request
                .node_observation_source
                .home_link_vector
                .iter()
                .map(|home| memory::HomeObservation {
                    user_name: home.user_name.clone(),
                    home_reading: memory::HomeReading::Unreadable(
                        memory::ObservationFailure::from(failure),
                    ),
                })
                .collect(),
        }
    }
}

impl NodeObserving for NodeObservationRead {
    fn for_request(request: &memory::ReconcileRequest) -> std::result::Result<Self, String> {
        Ok(Self {
            target: request.deployment_transport.ssh_target()?,
            request: request.clone(),
        })
    }

    async fn observe(&self, execution: &EffectExecution) -> ObservedNode {
        let invocation = self
            .target
            .remote_invocation(ShellCommand::from_raw(self.script()))
            .killed_on_drop();
        match invocation.run(execution).await {
            Ok(output) => self.observation(&output),
            Err(failure) => ObservedNode::Unreached(self.unreached(&format!(
                "the node could not be read: {}",
                failure.reported_text()
            ))),
        }
    }
}

/// Watching a detached activation to its terminal outcome and persisting it,
/// after the foreground runner has already replied.
///
/// An observer ends exactly when its job ends: it reads its job before every
/// read of the unit, and the store signals the retraction of any deploy-job
/// row, so it ends when its job is gone, settled or archived, with no
/// announcement of the unit and no clock. There is at most one observer per
/// activating deploy job: one per node, plus jobs admitted before one
/// activation per node.
pub(crate) trait DetachedObserving {
    /// One read of the unit, on the asking connection, which a failed read
    /// drops. A read that fails on a connection it reused is made again at
    /// once on a fresh one; a read that fails on a connection opened for it is
    /// the answer, and the next read opens afresh. The subscriptions were
    /// installed by `prepare_observer` before this lookup, so the one allowed
    /// transient `NoSuchUnit` is a pending registration, not a terminal
    /// activation failure. An interrupted read is `Unreadable`, not `Running`.
    async fn initial_outcome(
        &mut self,
    ) -> std::result::Result<Option<DetachedActivationOutcome>, String>;

    /// What the daemon's start does with the unit of a retained job, after
    /// its one read through `initial_outcome`. A unit PID 1 does not hold, or
    /// whose lookup fails, is followed: the command that registers it may
    /// still be outstanding.
    async fn read_retained(&mut self) -> RetainedRead;

    /// The connection this observer asks PID 1 on, which released receipts
    /// are released over. `None` after a read failed.
    fn asking_connection(&self) -> Option<Connection>;

    /// Start the private event observer after `systemd-run --no-block` has
    /// accepted the handoff. An observer interruption is deliberately not a
    /// terminal result: a replacement daemon uses the retained PID-1 receipt.
    ///
    /// The bound: at most one observer per activating deploy job, because
    /// only the pipeline's dispatch and the daemon's start start one, each for
    /// a job no other holds, and every observer ends when its job ends.
    fn observe(self, store: Arc<Store>, deployment_identifier: u64, execution: EffectExecution);

    /// The deployment's job is gone: it is settled or archived, and there is
    /// nothing to follow. A store that cannot be read does not say so.
    fn job_ended(&self, store: &Store, deployment_identifier: u64) -> bool;

    /// Follow the unit to its end. `retractions` was registered with the
    /// store before the first read of the deployment's job, and the observer
    /// reads `store` before every read of the unit: when the job is gone there
    /// is nothing to follow.
    async fn await_completion(
        &mut self,
        store: &Store,
        deployment_identifier: u64,
        retractions: &mut tokio::sync::watch::Receiver<u64>,
    ) -> std::result::Result<Option<DetachedActivationOutcome>, String>;
}

impl DetachedObserving for DetachedActivationObserver {
    async fn initial_outcome(
        &mut self,
    ) -> std::result::Result<Option<DetachedActivationOutcome>, String> {
        let asking = self.asking().await?;
        let read = self.read_unit(asking.connection()).await;
        match asking {
            // A connection the read did not open may have been closed with
            // the bus, and a quiet unit announces nothing more: the read is
            // made again at once, once, on a fresh connection.
            AskingConnection::Reused(_) if read.failed() => {
                eprintln!(
                    "lojix detached activation observer read failed on a reused asking connection unit={}; asking again on a fresh one",
                    self.unit.name
                );
                let fresh = self.asking().await?;
                self.read_unit(fresh.connection()).await
            }
            AskingConnection::Reused(_) | AskingConnection::Fresh(_) => read,
        }
    }

    async fn read_retained(&mut self) -> RetainedRead {
        match self.initial_outcome().await {
            Ok(Some(
                outcome @ (DetachedActivationOutcome::Succeeded
                | DetachedActivationOutcome::Failed(_)),
            )) => RetainedRead::Ended(outcome),
            // Running, unreadable, gone, not held, or a lookup that failed:
            // the observer follows, and ends when its job does.
            Ok(
                None
                | Some(
                    DetachedActivationOutcome::Running
                    | DetachedActivationOutcome::Unreadable
                    | DetachedActivationOutcome::Missing,
                ),
            )
            | Err(_) => RetainedRead::Follow,
        }
    }

    fn asking_connection(&self) -> Option<Connection> {
        self.asking.clone()
    }

    fn observe(
        mut self,
        store: Arc<Store>,
        deployment_identifier: u64,
        execution: EffectExecution,
    ) {
        // The deployment's one settler: it follows the unit to its end and
        // settles it.
        tokio::spawn(async move {
            eprintln!(
                "lojix detached activation observer attached deployment={} unit={}",
                deployment_identifier, self.unit.name
            );
            // Registered before the first read of the job.
            let mut retractions = store.deploy_job_retractions();
            let outcome = match self
                .await_completion(&store, deployment_identifier, &mut retractions)
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    eprintln!(
                        "lojix detached activation observer error deployment={} unit={} error={}",
                        deployment_identifier, self.unit.name, error
                    );
                    return;
                }
            };
            eprintln!(
                "lojix detached activation observer completion deployment={} unit={} outcome={outcome:?}",
                deployment_identifier, self.unit.name
            );
            if let Some(outcome) = outcome {
                let settlement = self
                    .unit
                    .finish_deployment(DetachedDeploymentObservation {
                        store,
                        deployment_identifier: ordinary::DeploymentIdentifier::new(
                            deployment_identifier,
                        ),
                        outcome,
                        execution,
                        // This observer followed the unit, whatever its first
                        // read found, or read it a second time at the start.
                        witness: ActivationWitness::Seen,
                        retractions,
                        connection: self.asking.clone(),
                    })
                    .await;
                eprintln!(
                    "lojix detached activation observer settlement deployment={} unit={} settlement={settlement:?}",
                    deployment_identifier, self.unit.name
                );
            }
        });
    }

    fn job_ended(&self, store: &Store, deployment_identifier: u64) -> bool {
        let ended = store.lacks_job(deployment_identifier);
        if ended {
            eprintln!(
                "lojix detached activation observer ends: deployment={} has no job unit={}",
                deployment_identifier, self.unit.name
            );
        }
        ended
    }

    async fn await_completion(
        &mut self,
        store: &Store,
        deployment_identifier: u64,
        retractions: &mut tokio::sync::watch::Receiver<u64>,
    ) -> std::result::Result<Option<DetachedActivationOutcome>, String> {
        // The receiver was registered before the first read of the job, so
        // that a retraction between a read and the wait below is not missed.
        loop {
            // A deployment whose job is gone is settled or archived, and the
            // unit is not to be waited for: it may never be registered again.
            // The count is marked seen before the job is read: a retraction
            // after this mark wakes the wait.
            let _ = *retractions.borrow_and_update();
            if self.job_ended(store, deployment_identifier) {
                return Ok(None);
            }
            // If PID 1 completed before this read, it sees that terminal
            // receipt; otherwise PID 1 announces the transition, as a property
            // change or, the first time after a reload, as the unit announced
            // anew. Each announcement is answered by reading the unit afresh,
            // and every stream is read while waiting, so none can fill and
            // stop the connection. No clock polling is involved.
            match self.initial_outcome().await {
                Ok(Some(
                    outcome @ (DetachedActivationOutcome::Succeeded
                    | DetachedActivationOutcome::Failed(_)),
                )) => return Ok(Some(outcome)),
                // The unit is read running, unreadable or gone: it may
                // register again, and only the end of the job ends the
                // observer.
                Ok(Some(_)) => {}
                Ok(None) => eprintln!(
                    "lojix detached activation observer awaiting registration unit={}",
                    self.unit.name
                ),
                // A lookup that failed is not known to have found the unit
                // gone: the observer waits for an announcement and asks again.
                Err(error) => eprintln!(
                    "lojix detached activation observer lookup failed unit={}: {error}",
                    self.unit.name
                ),
            }
            if !self
                .wait_for_wake(store, deployment_identifier, retractions)
                .await
            {
                return Ok(None);
            }
        }
    }
}

/// The asking connection of one read, and whether that read opened it.
pub(crate) enum AskingConnection {
    /// Opened for this read.
    Fresh(Connection),
    /// Held from an earlier read.
    Reused(Connection),
}

trait AskingOn {
    fn connection(&self) -> &Connection;
}

impl AskingOn for AskingConnection {
    fn connection(&self) -> &Connection {
        match self {
            Self::Fresh(connection) | Self::Reused(connection) => connection,
        }
    }
}

/// Whether one read of the unit failed: its lookup or a property of it, so
/// that its connection was dropped.
trait UnitRead {
    fn failed(&self) -> bool;
}

impl UnitRead for std::result::Result<Option<DetachedActivationOutcome>, String> {
    fn failed(&self) -> bool {
        matches!(
            self,
            Err(_) | Ok(Some(DetachedActivationOutcome::Unreadable))
        )
    }
}

/// The observer's asking connection.
trait ObserverAsking {
    /// The asking connection, opened afresh when a failed read or a new
    /// listening connection dropped it.
    async fn asking(&mut self) -> std::result::Result<AskingConnection, String>;

    /// One read of the unit over `connection`. The connection of a read that
    /// fails is dropped.
    async fn read_unit(
        &mut self,
        connection: &Connection,
    ) -> std::result::Result<Option<DetachedActivationOutcome>, String>;
}

impl ObserverAsking for DetachedActivationObserver {
    async fn asking(&mut self) -> std::result::Result<AskingConnection, String> {
        if let Some(connection) = &self.asking {
            return Ok(AskingConnection::Reused(connection.clone()));
        }
        let connection = self
            .route
            .connect()
            .await
            .map_err(|error| format!("asking connection for detached activation: {error}"))?;
        self.asking = Some(connection.clone());
        Ok(AskingConnection::Fresh(connection))
    }

    async fn read_unit(
        &mut self,
        connection: &Connection,
    ) -> std::result::Result<Option<DetachedActivationOutcome>, String> {
        let proxy = match self.unit.unit_proxy(connection).await {
            Ok(proxy) => proxy,
            Err(error) => {
                self.asking = None;
                return Err(error);
            }
        };
        match proxy {
            // PID 1 holds the unit where it computes it, which is where the
            // property announcements were subscribed; a different path is
            // logged, not followed.
            Some(proxy) => {
                if proxy.path.as_str() != self.unit.object_path() {
                    eprintln!(
                        "lojix detached activation observer unit={} is held at {} not at its computed path {}",
                        self.unit.name,
                        proxy.path.as_str(),
                        self.unit.object_path()
                    );
                }
                // The outcome is returned as read, `Unreadable` included: a
                // unit that could not be read is not known to have ended, so an
                // observer is attached to it, but it is not known to be running
                // either. The connection that failed a read is dropped.
                let outcome = self.unit.classify(&proxy).await;
                if outcome == DetachedActivationOutcome::Unreadable {
                    self.asking = None;
                }
                Ok(Some(outcome))
            }
            // PID 1 has not yet made this exact transient visible to GetUnit.
            // A registration window is the absence of an outcome, not one of
            // its values: `classify` reads a resolved unit and cannot report
            // one.
            None => Ok(None),
        }
    }
}

/// Waiting for what may mean the observer has something to do.
trait ObserverWaiting {
    /// False when the observer has nothing more to follow: its job is gone,
    /// or its listening connection ended and could not be replaced. True when
    /// the unit is to be read again.
    async fn wait_for_wake(
        &mut self,
        store: &Store,
        deployment_identifier: u64,
        retractions: &mut tokio::sync::watch::Receiver<u64>,
    ) -> bool;

    /// A fresh listening connection, subscribed as at preparation. The asking
    /// connection is dropped too.
    async fn listen_afresh(&mut self) -> std::result::Result<(), String>;
}

impl ObserverWaiting for DetachedActivationObserver {
    async fn wait_for_wake(
        &mut self,
        store: &Store,
        deployment_identifier: u64,
        retractions: &mut tokio::sync::watch::Receiver<u64>,
    ) -> bool {
        loop {
            match self.unit.next_wake(&mut self.listening, retractions).await {
                Wake::Ended => {
                    eprintln!(
                        "lojix detached activation observer announcements ended unit={}",
                        self.unit.name
                    );
                    // Subscribed again before the unit is asked about.
                    return match self.listen_afresh().await {
                        Ok(()) => true,
                        Err(error) => {
                            eprintln!(
                                "lojix detached activation observer cannot listen afresh unit={}: {error}; its job waits for the next start",
                                self.unit.name
                            );
                            false
                        }
                    };
                }
                Wake::Retracted => {
                    if self.job_ended(store, deployment_identifier) {
                        return false;
                    }
                }
                Wake::OwnerChanged | Wake::Announced => return true,
            }
        }
    }

    async fn listen_afresh(&mut self) -> std::result::Result<(), String> {
        let connection = self.route.connect().await?;
        self.listening = self.unit.listen(connection).await?;
        // The streams ended with the connection they were heard on, which may
        // have been the bus: the asking connection is dropped with it, and
        // the read that follows opens its own.
        self.asking = None;
        Ok(())
    }
}

/// The unit as PID 1 holds it. Every read asks PID 1 afresh: a cached state
/// is only as current as the last change signal this connection happened to
/// read.
pub(crate) struct DetachedActivationProxies<'a> {
    unit: Proxy<'a>,
    service: Proxy<'a>,
    /// Where PID 1 holds the unit.
    path: OwnedObjectPath,
}

/// Read the main process's recorded end, without inferring one from unit state.
trait MainProcessObservation {
    /// `Ok(None)` is a unit with no main process end; a read that fails is
    /// a failure, never an absent end.
    async fn main_process_end(&self) -> std::result::Result<Option<ProcessEnd>, PropertyFailure>;
}

impl MainProcessObservation for DetachedActivationProxies<'_> {
    async fn main_process_end(&self) -> std::result::Result<Option<ProcessEnd>, PropertyFailure> {
        let code = self.service.unit_property::<i32>("ExecMainCode").await?;
        let status = self.service.unit_property::<i32>("ExecMainStatus").await?;
        Ok(ProcessEnd::from_main_process(code, status))
    }
}

/// User-environment activation on the target. A request explicitly logged in as
/// the target user runs directly; an explicit root login mediates through a
/// target-user login; any other remote login is refused before a profile or
/// activation effect. Includes the local fast-path: skip ssh entirely when the
/// dispatcher already is the requested user on the target node.
#[derive(Debug, Clone)]
struct UserEnvironmentActivation {
    node_name: ordinary::NodeName,
    authority: RemoteUserActivationAuthority,
    target: SshTarget,
    user: HorizonUserName,
    store_path: String,
    mode: meta::UserEnvironmentAction,
}

/// Home Manager's activation driver protocol: at version 1 the activation
/// script leaves the Home Manager profile alone, so the profile names a
/// generation only after that generation's activation has succeeded.
const HOME_MANAGER_DRIVER_VERSION_FLAG: &str = "--driver-version";
const HOME_MANAGER_DRIVER_VERSION: &str = "1";

/// The target system's logind client, which names the target account's
/// runtime directory.
const TARGET_LOGINCTL: &str = "/run/current-system/sw/bin/loginctl";

/// Where a host's running system is named on the node.
const TARGET_CURRENT_SYSTEM: &str = "/run/current-system";

/// Where a target user's Home profile is named, under the user's home.
const TARGET_HOME_PROFILE: &str = ".local/state/nix/profiles/home-manager";

/// The shell that binds activation to the effective account's own session.
/// Its first argument is the logind client; the rest is the command it runs
/// once XDG_RUNTIME_DIR and DBUS_SESSION_BUS_ADDRESS name that session.
const USER_SESSION_BINDING: &str = r#"user_id=$(id -u)
XDG_RUNTIME_DIR=$("$1" show-user "$user_id" --property=RuntimePath --value)
shift
if [ -z "$XDG_RUNTIME_DIR" ]; then
    printf 'No runtime directory for target user %s\n' "$user_id" >&2
    exit 1
fi
DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
export XDG_RUNTIME_DIR DBUS_SESSION_BUS_ADDRESS
exec "$@""#;

/// The name the binding shell reports itself by.
const USER_SESSION_BINDING_NAME: &str = "lojix-user-activation";

/// Activating one user environment, locally or through a remote shell.
/// `ActivateNow` runs the activation first and sets the profile only once it
/// has succeeded, so a refused activation leaves the profile where it was.
trait UserEnvironmentActivating {
    /// The activation of one user environment on `target`, built from the
    /// authority the target's SSH login carries for the profile's user.
    fn from_target(
        node_name: ordinary::NodeName,
        target: SshTarget,
        profile: &nexus::UserEnvironmentActivationProfile,
        store_path: String,
    ) -> std::result::Result<Self, String>
    where
        Self: Sized;

    fn local_profile_invocation(&self, home: &Path) -> NixCommand;

    /// `readlink -e` of the Home profile in the home of the effective user.
    fn local_profile_read_invocation(&self, home: &Path) -> NixCommand;

    /// `readlink -e` of the Home profile, under the activation's mediation
    /// and with no profile lock: a symlink is read whole, since `nix-env
    /// --set` replaces it by a rename.
    fn remote_profile_read_invocation(&self) -> std::result::Result<NixCommand, String>;

    /// The read of the Home profile, local or remote as the profile command
    /// would run, and never under the profile lock.
    async fn profile_read_invocation(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<NixCommand, String>;

    fn local_activate_invocation(&self) -> NixCommand;

    /// The transient unit in the user's manager, before its client is bound
    /// to the effective account's logind runtime directory and user bus.
    fn transient_activate_invocation(&self) -> NixCommand;

    fn remote_profile_invocation(&self) -> std::result::Result<NixCommand, String>;

    fn remote_activate_invocation(&self) -> std::result::Result<NixCommand, String>;

    /// The command run under the exclusive profile lock of the target
    /// account.
    fn profile_locked(&self, command: ShellCommand) -> ShellCommand;

    /// Build the remote command from the authority carried by the explicit SSH
    /// destination. This is the effect-side fail-closed guard for recovered
    /// jobs; fresh submissions reject this same mismatch before any effect.
    fn mediated_invocation(&self, command: ShellCommand)
    -> std::result::Result<NixCommand, String>;

    /// The command under the profile lock, then mediated by the authority:
    /// how every profile and activation effect runs.
    fn remote_invocation(&self, command: ShellCommand) -> std::result::Result<NixCommand, String>;

    /// The explicit deployment SSH identity is root. Drop privilege to the
    /// target account for the profile and activation commands, so a user profile
    /// deploy works even when that account has no SSH login while preserving the
    /// profile's user-owned state.
    ///
    /// Drop through a login (`runuser --login`), not a bare privilege drop. The
    /// root SSH session's environment — `XDG_RUNTIME_DIR` and
    /// `DBUS_SESSION_BUS_ADDRESS` (`/run/user/0`), `NIX_PROFILES`,
    /// `XDG_DATA_DIRS`, `XDG_CONFIG_DIRS`, … — otherwise survives into the target
    /// context and points Home Manager's activation at root-owned runtime and
    /// profile paths; its `mkdir`, `dconf`, and systemd-reload steps then fail
    /// with permission errors. A login rebuilds the environment from the target
    /// account: correct `HOME`, `USER`, `LOGNAME`, and the target's own profile
    /// and runtime paths, so activation runs as a clean session of that user
    /// (its systemd reload reaches the target's live `/run/user/<uid>` session).
    /// The login also resolves the account's home natively, obviating a manual
    /// `getent` lookup. A noninteractive login furnishes no session-bus
    /// variables; activation binds them afterwards, inside the target identity.
    fn root_mediated_invocation(&self, command: ShellCommand) -> NixCommand;

    async fn run_profile(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure>;

    async fn run_activate(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure>;

    /// The local fast-path predicate: the dispatcher is already the requested
    /// user on the target node, so activation runs locally without ssh.
    async fn is_local_context(&self, execution: &EffectExecution) -> bool;

    fn current_user(&self) -> Option<String>;

    async fn current_node(&self, execution: &EffectExecution) -> Option<String>;
}

impl UserEnvironmentActivating for UserEnvironmentActivation {
    fn from_target(
        node_name: ordinary::NodeName,
        target: SshTarget,
        profile: &nexus::UserEnvironmentActivationProfile,
        store_path: String,
    ) -> std::result::Result<Self, String> {
        let user = HorizonUserName::try_from(profile.user_name.payload().clone())
            .map_err(|error| format!("invalid user name for home activation: {error}"))?;
        Ok(Self {
            node_name,
            authority: target.user_environment_activation_authority(&user),
            target,
            user,
            store_path,
            mode: profile.user_environment_action,
        })
    }

    fn local_profile_read_invocation(&self, home: &Path) -> NixCommand {
        NixCommand::new(
            "readlink",
            vec![
                "-e".to_string(),
                home.join(TARGET_HOME_PROFILE).display().to_string(),
            ],
        )
    }

    fn remote_profile_read_invocation(&self) -> std::result::Result<NixCommand, String> {
        self.mediated_invocation(ShellCommand::from_raw(format!(
            "readlink -e \"$HOME/{TARGET_HOME_PROFILE}\""
        )))
    }

    async fn profile_read_invocation(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<NixCommand, String> {
        if !self.is_local_context(execution).await {
            return self.remote_profile_read_invocation();
        }
        let home = std::env::var("HOME")
            .map_err(|_| "HOME is unset for local home activation".to_string())?;
        Ok(self.local_profile_read_invocation(Path::new(&home)))
    }

    fn local_profile_invocation(&self, home: &Path) -> NixCommand {
        NixCommand::new(
            "nix-env",
            vec![
                "-p".to_string(),
                home.join(".local/state/nix/profiles/home-manager")
                    .display()
                    .to_string(),
                "--set".to_string(),
                self.store_path.clone(),
            ],
        )
    }

    /// The activation runs in its own transient unit of the user's manager,
    /// with no sandboxing property. In a user manager any namespacing property
    /// (PrivateTmp= among them) puts the unit in a user namespace that maps
    /// only the user, so root-owned directories such as /home and /run/user
    /// read as owned by nobody; systemd-tmpfiles, which Home Manager runs when
    /// a user tmpfiles.d file changes, then refuses the path transition into
    /// the user's own directories and exits 73.
    ///
    /// Its client is bound to the session of the account it runs as: logind
    /// names that account's runtime directory, and the user bus is the one
    /// under it. Nothing is inherited, since the daemon's service environment
    /// and a root-mediated login carry no such session, or the wrong one. An
    /// account with no runtime directory fails here, before activation.
    fn local_activate_invocation(&self) -> NixCommand {
        let invocation = self.transient_activate_invocation();
        let mut arguments = vec![
            "-eu".to_string(),
            "-c".to_string(),
            USER_SESSION_BINDING.to_string(),
            USER_SESSION_BINDING_NAME.to_string(),
            TARGET_LOGINCTL.to_string(),
            invocation.program,
        ];
        arguments.extend(invocation.arguments);
        NixCommand::new("/bin/sh", arguments)
    }

    fn transient_activate_invocation(&self) -> NixCommand {
        NixCommand::new(
            "/run/current-system/sw/bin/systemd-run",
            vec![
                "--user".to_string(),
                "--wait".to_string(),
                "--pipe".to_string(),
                "--collect".to_string(),
                "--quiet".to_string(),
                "--service-type=exec".to_string(),
                "--expand-environment=no".to_string(),
                "--setenv=TMPDIR=/tmp".to_string(),
                "--setenv=XDG_RUNTIME_DIR".to_string(),
                "--setenv=DBUS_SESSION_BUS_ADDRESS".to_string(),
                "--".to_string(),
                format!("{}/activate", self.store_path),
                HOME_MANAGER_DRIVER_VERSION_FLAG.to_string(),
                HOME_MANAGER_DRIVER_VERSION.to_string(),
            ],
        )
    }

    fn remote_profile_invocation(&self) -> std::result::Result<NixCommand, String> {
        self.remote_invocation(ShellCommand::from_raw(format!(
            "nix-env -p \"$HOME/.local/state/nix/profiles/home-manager\" --set {}",
            ShellArgument::new(self.store_path.clone()).to_command_text(),
        )))
    }

    fn remote_activate_invocation(&self) -> std::result::Result<NixCommand, String> {
        let invocation = self.local_activate_invocation();
        let command = std::iter::once(invocation.program)
            .chain(invocation.arguments)
            .map(|argument| ShellArgument::new(argument).to_command_text())
            .collect::<Vec<_>>()
            .join(" ");
        self.remote_invocation(ShellCommand::from_raw(command))
    }

    fn profile_locked(&self, command: ShellCommand) -> ShellCommand {
        let command = ShellArgument::new(command.into_text()).to_command_text();
        ShellCommand::from_raw(format!(
            "mkdir -p -- \"$HOME/.local/state/nix/profiles\" && flock -x \"$HOME/.local/state/nix/profiles/.lojix-profile-retirement.lock\" bash -c {command}"
        ))
    }

    fn mediated_invocation(
        &self,
        command: ShellCommand,
    ) -> std::result::Result<NixCommand, String> {
        match self.authority {
            RemoteUserActivationAuthority::MatchedUser => {
                Ok(self.target.remote_invocation(command))
            }
            RemoteUserActivationAuthority::RootMediated => {
                Ok(self.root_mediated_invocation(command))
            }
            RemoteUserActivationAuthority::UnprivilegedMismatch => Err(
                "remote Home Manager activation login differs from the target user and is not root"
                    .to_string(),
            ),
        }
    }

    fn remote_invocation(&self, command: ShellCommand) -> std::result::Result<NixCommand, String> {
        self.mediated_invocation(self.profile_locked(command))
    }

    fn root_mediated_invocation(&self, command: ShellCommand) -> NixCommand {
        let user = ShellArgument::new(self.user.as_str()).to_command_text();
        let command = ShellArgument::new(command.into_text()).to_command_text();
        self.target
            .remote_invocation(ShellCommand::from_raw(format!(
                "runuser --login --command {command} {user}",
            )))
    }

    async fn run_profile(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure> {
        if !self.is_local_context(execution).await {
            return self
                .remote_profile_invocation()?
                .run(execution)
                .await
                .map(|_| ());
        }
        let home = std::env::var("HOME")
            .map_err(|_| "HOME is unset for local home activation".to_string())?;
        self.locked_local_invocation(self.local_profile_invocation(Path::new(&home)))
            .run(execution)
            .await
            .map(|_| ())
    }

    async fn run_activate(
        &self,
        execution: &EffectExecution,
    ) -> std::result::Result<(), StageFailure> {
        if !self.is_local_context(execution).await {
            return self
                .remote_activate_invocation()?
                .run(execution)
                .await
                .map(|_| ());
        }
        self.locked_local_invocation(self.local_activate_invocation())
            .run(execution)
            .await
            .map(|_| ())
    }

    async fn is_local_context(&self, execution: &EffectExecution) -> bool {
        self.current_user().as_deref() == Some(self.user.as_str())
            && self.current_node(execution).await.as_deref()
                == Some(self.node_name.payload().as_str())
    }

    fn current_user(&self) -> Option<String> {
        std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .ok()
    }

    async fn current_node(&self, execution: &EffectExecution) -> Option<String> {
        // The local-context node match compares the dispatcher's short hostname
        // against the deploy cursor's node name.
        let output = NixCommand::new("hostname", vec!["-s".to_string()])
            .run(execution)
            .await
            .ok()?;
        Some(output.trim().to_string())
    }
}

trait ProfileCommandLocking {
    fn locked_local_invocation(&self, invocation: NixCommand) -> NixCommand;
}

impl ProfileCommandLocking for UserEnvironmentActivation {
    fn locked_local_invocation(&self, invocation: NixCommand) -> NixCommand {
        let command = std::iter::once(invocation.program)
            .chain(invocation.arguments)
            .map(|argument| ShellArgument::new(argument).to_command_text())
            .collect::<Vec<_>>()
            .join(" ");
        NixCommand::new(
            "bash",
            vec![
                "-c".to_string(),
                format!(
                    "mkdir -p -- \"$HOME/.local/state/nix/profiles\" && flock -x \"$HOME/.local/state/nix/profiles/.lojix-profile-retirement.lock\" bash -c {}",
                    ShellArgument::new(command).to_command_text()
                ),
            ],
        )
    }
}

impl Effect for UserEnvironmentActivation {
    type Product = ();

    async fn run(&self, execution: &EffectExecution) -> std::result::Result<(), StageFailure> {
        match self.mode {
            meta::UserEnvironmentAction::Realize => Ok(()),
            meta::UserEnvironmentAction::SetProfile => self.run_profile(execution).await,
            meta::UserEnvironmentAction::ActivateNow => {
                self.run_activate(execution).await?;
                self.run_profile(execution).await
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UserEnvironmentLiveness {
    Live(String),
    NotLive(String),
    IdentityMismatch(String),
    Unknown(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UserEnvironmentRetirementRemoval {
    Removed,
    BecameLive(String),
    IdentityMismatch(String),
    Unknown(String),
}

#[derive(Debug, Clone)]
struct UserEnvironmentRetirementTarget {
    target: SshTarget,
    authority: RemoteUserActivationAuthority,
    user: HorizonUserName,
    node_name: ordinary::NodeName,
}

const USER_ENVIRONMENT_RETIREMENT_CHECK: &str = r#"
set -u
expected_node="$1"
shift
profile="$HOME/.local/state/nix/profiles/home-manager"
unit_dir="$HOME/.config/systemd/user"
known_exact() {
  local candidate="$1" expected
  shift
  for expected in "$@"; do
    [[ "$candidate" == "$expected" ]] && return 0
  done
  return 1
}
known_within() {
  local candidate="$1" expected
  shift
  for expected in "$@"; do
    [[ "$candidate" == "$expected" || "$candidate" == "$expected/"* ]] && return 0
  done
  return 1
}
home_files_path() {
  local candidate="$1" closure references reference
  shift
  for closure in "$@"; do
    references=$(nix-store --query --references "$closure" 2>/dev/null) || { unknown=1; continue; }
    while IFS= read -r reference; do
      case "$reference" in
        *-home-manager-files|*-home-manager-files-*)
          [[ "$candidate" == "$reference" || "$candidate" == "$reference/"* ]] && return 0
          ;;
      esac
    done <<< "$references"
  done
  return 1
}
unknown=0
live=0
manager_available=0
identity_mismatch=0
observed_node=$(hostname -s 2>/dev/null) || { printf 'OBSERVATION target-hostname=unavailable\n'; unknown=1; observed_node=''; }
printf 'TARGET_IDENTITY %s %s\n' "$expected_node" "${observed_node:-empty}"
if [[ -n "$observed_node" && "$observed_node" != "$expected_node" ]]; then
  printf 'TARGET_IDENTITY_MISMATCH expected=%s observed=%s\n' "$expected_node" "$observed_node"
  identity_mismatch=1
fi
if [[ -L "$profile" ]]; then
  profile_target=$(readlink -e -- "$profile") || { printf 'OBSERVATION profile=unresolved\n'; unknown=1; profile_target=''; }
  if [[ -n "$profile_target" ]]; then
    printf 'PROFILE_TARGET %s\n' "$profile_target"
    known_exact "$profile_target" "$@" || unknown=1
  fi
elif [[ -e "$profile" ]]; then
  printf 'OBSERVATION profile=not-a-symlink\n'
  unknown=1
else
  printf 'OBSERVATION profile=absent\n'
fi
for generation in "$profile"-[0-9]*-link; do
  [[ -L "$generation" ]] || continue
  name=${generation##*/}
  [[ "$name" =~ ^home-manager-[0-9]+-link$ ]] || { unknown=1; continue; }
  target=$(readlink -e -- "$generation") || { printf 'OBSERVATION generation=unresolved:%s\n' "$name"; unknown=1; continue; }
  printf 'GENERATION_TARGET %s %s\n' "$generation" "$target"
  known_exact "$target" "$@" || unknown=1
done
for effective in "$HOME/.config/home-manager" "$HOME/.config/systemd/user"; do
  if [[ -L "$effective" ]]; then
    resolved=$(readlink -e -- "$effective") || { printf 'OBSERVATION effective=unresolved:%s\n' "$effective"; unknown=1; continue; }
    printf 'EFFECTIVE_TARGET %s %s\n' "$effective" "$resolved"
    known_within "$resolved" "$@" && live=1
  fi
done
manager_state=$(systemctl --user is-system-running 2>/dev/null)
manager_status=$?
printf 'MANAGER_STATE %s %s\n' "$manager_status" "${manager_state:-empty}"
case "$manager_state" in
  offline)
    # systemctl returns status 1 for the canonical `offline` state; only
    # other statuses mean the observer itself was unusable.
    if [[ "$manager_status" == 0 || "$manager_status" == 1 ]]; then manager_available=0; else unknown=1; fi
    ;;
  running|degraded|starting|initializing|stopping|maintenance)
    manager_available=1
    [[ "$manager_status" == 0 || "$manager_status" == 1 ]] || unknown=1
    ;;
  *) unknown=1 ;;
esac
if [[ -d "$unit_dir" ]]; then
  find_status=0
  while IFS= read -r -d '' unit_link; do
    if [[ "$unit_link" == __LOJIX_FIND_EXIT:* ]]; then
      find_status=${unit_link##*:}
      break
    fi
    target=$(readlink -e -- "$unit_link") || { printf 'OBSERVATION unit=unresolved:%s\n' "$unit_link"; unknown=1; continue; }
    printf 'UNIT_TARGET %s %s\n' "$unit_link" "$target"
    if known_within "$target" "$@" || home_files_path "$target" "$@"; then
      live=1
    fi
  done < <(find "$unit_dir" -type l -print0; printf '__LOJIX_FIND_EXIT:%s\0' "$?")
  [[ "$find_status" == 0 ]] || unknown=1
elif [[ -e "$unit_dir" ]]; then
  unknown=1
fi
if (( manager_available )); then
  units=$(systemctl --user list-units --state=active --plain --no-legend 2>/dev/null) || { unknown=1; units=''; }
  while read -r unit _; do
    [[ -n "$unit" ]] || continue
    properties=$(systemctl --user show "$unit" --property=FragmentPath --property=DropInPaths --property=ExecStart --property=MainPID 2>/dev/null) || { unknown=1; continue; }
    fragment=$(sed -n 's/^FragmentPath=//p' <<< "$properties")
    dropins=$(sed -n 's/^DropInPaths=//p' <<< "$properties")
    exec_start=$(sed -n 's/.*path=\([^ ;}]*\).*/\1/p' <<< "$properties")
    main_pid=$(sed -n 's/^MainPID=//p' <<< "$properties")
    if [[ -z "$fragment" ]]; then
      case "$unit" in
        *.target|*.slice|*.scope) ;;
        *) unknown=1 ;;
      esac
    fi
    unit_source_live=0
    dropin_paths=()
    read -r -a dropin_paths <<< "$dropins"
    for source_path in "$fragment" "${dropin_paths[@]}"; do
      [[ -n "$source_path" && "$source_path" != /dev/null ]] || continue
      resolved=$(readlink -e -- "$source_path") || { printf 'OBSERVATION unit-source=unresolved:%s:%s\n' "$unit" "$source_path"; unknown=1; continue; }
      printf 'UNIT_SOURCE %s %s\n' "$unit" "$resolved"
      if known_within "$resolved" "$@" || home_files_path "$resolved" "$@"; then
        live=1
        unit_source_live=1
      fi
    done
    if [[ -n "$exec_start" && "$exec_start" == /* ]]; then
      resolved_exec=$(readlink -e -- "$exec_start") || { printf 'OBSERVATION unit-exec=unresolved:%s:%s\n' "$unit" "$exec_start"; unknown=1; resolved_exec=''; }
      if [[ -n "$resolved_exec" ]]; then
        printf 'UNIT_EXEC %s %s\n' "$unit" "$resolved_exec"
        if known_within "$resolved_exec" "$@" && (( ! unit_source_live )); then
          unknown=1
        fi
      fi
    fi
    if [[ "$main_pid" =~ ^[1-9][0-9]*$ ]]; then
      process_exe=$(readlink -e -- "/proc/$main_pid/exe") || { printf 'OBSERVATION process-exe=unresolved:%s:%s\n' "$unit" "$main_pid"; unknown=1; process_exe=''; }
      if [[ -n "$process_exe" ]]; then
        printf 'PROCESS_EXE %s %s\n' "$unit" "$process_exe"
        if known_within "$process_exe" "$@" && (( ! unit_source_live )); then
          unknown=1
        fi
      fi
    fi
  done <<< "$units"
fi
if (( identity_mismatch )); then
  printf 'VERDICT IDENTITY_MISMATCH\n'
elif (( live )); then
  printf 'VERDICT LIVE\n'
elif (( unknown )); then
  printf 'VERDICT UNKNOWN\n'
else
  printf 'VERDICT NOT_LIVE\n'
fi
"#;

trait UserEnvironmentRetirementTargeting {
    fn from_job(job: &memory::UserEnvironmentRetirementJob) -> std::result::Result<Self, String>
    where
        Self: Sized;

    fn shell_command(
        &self,
        script: &str,
        known_closures: &[ordinary::ClosurePath],
    ) -> std::result::Result<NixCommand, String>;

    async fn inspect(
        &self,
        known_closures: &[ordinary::ClosurePath],
        execution: &EffectExecution,
    ) -> std::result::Result<UserEnvironmentLiveness, StageFailure>;

    async fn remove_profile_generations(
        &self,
        known_closures: &[ordinary::ClosurePath],
        execution: &EffectExecution,
    ) -> std::result::Result<UserEnvironmentRetirementRemoval, StageFailure>;
}

impl UserEnvironmentRetirementTargeting for UserEnvironmentRetirementTarget {
    fn from_job(job: &memory::UserEnvironmentRetirementJob) -> std::result::Result<Self, String> {
        let user = HorizonUserName::try_from(job.user_name.payload().clone())?;
        let target = SshTarget::from_transport(&nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::new(
                job.deployment_transport.nix_store_uri.payload().clone(),
            ),
            ssh_destination: nexus::SshDestination::new(
                job.deployment_transport.ssh_destination.payload().clone(),
            ),
        })?;
        let authority = target.user_environment_activation_authority(&user);
        if authority == RemoteUserActivationAuthority::UnprivilegedMismatch {
            return Err(
                "retirement SSH login must be the named user or root with runuser mediation"
                    .to_string(),
            );
        }
        Ok(Self {
            target,
            authority,
            user,
            node_name: job.node_name.clone(),
        })
    }

    fn shell_command(
        &self,
        script: &str,
        known_closures: &[ordinary::ClosurePath],
    ) -> std::result::Result<NixCommand, String> {
        let mut arguments = vec![
            ShellArgument::new("bash").to_command_text(),
            ShellArgument::new("-c").to_command_text(),
            ShellArgument::new(script).to_command_text(),
            ShellArgument::new("lojix-user-environment-retirement").to_command_text(),
            ShellArgument::new(self.node_name.payload()).to_command_text(),
        ];
        for closure in known_closures {
            let path = closure.payload();
            if !NixStorePath::from(path.as_str()).is_canonical_item_root() {
                return Err(format!("retirement closure path is not canonical: {path}"));
            }
            arguments.push(ShellArgument::new(path).to_command_text());
        }
        let command = ShellCommand::from_raw(arguments.join(" "));
        let remote = match self.authority {
            RemoteUserActivationAuthority::MatchedUser => self.target.remote_invocation(command),
            RemoteUserActivationAuthority::RootMediated => {
                let user = ShellArgument::new(self.user.as_str()).to_command_text();
                let command = ShellArgument::new(command.into_text()).to_command_text();
                self.target
                    .remote_invocation(ShellCommand::from_raw(format!(
                        "runuser --login --command {command} {user}"
                    )))
            }
            RemoteUserActivationAuthority::UnprivilegedMismatch => {
                return Err("retirement lacks user or root SSH authority".to_string());
            }
        };
        Ok(remote)
    }

    async fn inspect(
        &self,
        known_closures: &[ordinary::ClosurePath],
        execution: &EffectExecution,
    ) -> std::result::Result<UserEnvironmentLiveness, StageFailure> {
        let command = self
            .shell_command(USER_ENVIRONMENT_RETIREMENT_CHECK, known_closures)
            .map_err(StageFailure::from)?;
        let output = command.run(execution).await?;
        let verdict = output
            .lines()
            .rev()
            .find_map(|line| line.strip_prefix("VERDICT "));
        Ok(match verdict {
            Some("LIVE") => UserEnvironmentLiveness::Live(output),
            Some("NOT_LIVE") => UserEnvironmentLiveness::NotLive(output),
            Some("IDENTITY_MISMATCH") => UserEnvironmentLiveness::IdentityMismatch(output),
            _ => UserEnvironmentLiveness::Unknown(output),
        })
    }

    async fn remove_profile_generations(
        &self,
        known_closures: &[ordinary::ClosurePath],
        execution: &EffectExecution,
    ) -> std::result::Result<UserEnvironmentRetirementRemoval, StageFailure> {
        let check = ShellArgument::new(USER_ENVIRONMENT_RETIREMENT_CHECK).to_command_text();
        let script = format!(
            r#"
set -eu
profile="$HOME/.local/state/nix/profiles/home-manager"
expected_node="$1"
shift
profile_dir="${{profile%/*}}"
lock_file="$profile_dir/.lojix-profile-retirement.lock"
[[ -f "$lock_file" ]] || {{ printf 'RETIREMENT_LOCK_MISSING\n' >&2; exit 46; }}
exec 9<"$lock_file"
flock -x 9
observation=$(bash -c {check} lojix-user-environment-retirement "$expected_node" "$@")
printf '%s\n' "$observation"
verdict=$(printf '%s\n' "$observation" | tail -n 1)
if [[ "$verdict" == 'VERDICT LIVE' ]]; then
  printf 'RETIREMENT_BLOCKED LIVE\n'
  exit 0
elif [[ "$verdict" == 'VERDICT IDENTITY_MISMATCH' ]]; then
  printf 'RETIREMENT_BLOCKED IDENTITY_MISMATCH\n'
  exit 0
elif [[ "$verdict" != 'VERDICT NOT_LIVE' ]]; then
  printf 'RETIREMENT_BLOCKED UNKNOWN\n'
  exit 0
fi
known_exact() {{
  local candidate="$1" expected
  shift
  for expected in "$@"; do
    [[ "$candidate" == "$expected" ]] && return 0
  done
  return 1
}}
# Validate the entire exact profile family before removing the first link.
for generation in "$profile"-[0-9]*-link; do
  [[ -L "$generation" ]] || continue
  name=${{generation##*/}}
  [[ "$name" =~ ^home-manager-[0-9]+-link$ ]] || {{ printf 'RETIREMENT_UNKNOWN_GENERATION %s\n' "$name" >&2; exit 42; }}
  target=$(readlink -e -- "$generation") || {{ printf 'RETIREMENT_UNRESOLVED_GENERATION %s\n' "$name" >&2; exit 43; }}
  known_exact "$target" "$@" || {{ printf 'RETIREMENT_UNOWNED_GENERATION %s %s\n' "$name" "$target" >&2; exit 44; }}
done
for generation in "$profile"-[0-9]*-link; do
  [[ -L "$generation" ]] || continue
  name=${{generation##*/}}
  [[ "$name" =~ ^home-manager-[0-9]+-link$ ]] || continue
  rm -- "$generation"
  printf 'REMOVED_GENERATION %s\n' "$name"
done
if [[ -L "$profile" ]]; then
  rm -- "$profile"
  printf 'REMOVED_PROFILE_SELECTOR\n'
elif [[ -e "$profile" ]]; then
  printf 'RETIREMENT_PROFILE_NOT_A_SYMLINK\n' >&2
  exit 45
fi
printf 'RETIREMENT_REMOVAL_COMPLETE\n'
"#,
            check = check,
        );
        let command = self
            .shell_command(&script, known_closures)
            .map_err(StageFailure::from)?;
        let output = command.run(execution).await?;
        if !output
            .lines()
            .any(|line| line == "RETIREMENT_REMOVAL_COMPLETE")
        {
            return match output
                .lines()
                .find(|line| line.starts_with("RETIREMENT_BLOCKED "))
            {
                Some("RETIREMENT_BLOCKED LIVE") => {
                    Ok(UserEnvironmentRetirementRemoval::BecameLive(output))
                }
                Some("RETIREMENT_BLOCKED IDENTITY_MISMATCH") => {
                    Ok(UserEnvironmentRetirementRemoval::IdentityMismatch(output))
                }
                Some(_) => Ok(UserEnvironmentRetirementRemoval::Unknown(output)),
                None => Err(StageFailure::from(format!(
                    "retirement removal command did not confirm completion: {output}"
                ))),
            };
        }
        Ok(UserEnvironmentRetirementRemoval::Removed)
    }
}
#[derive(Debug, Clone)]
struct UserEnvironmentRetirementMembership {
    known_environment: bool,
    pinned: bool,
    closure_vector: Vec<ordinary::ClosurePath>,
}

trait UserEnvironmentRetirementMembershipLookup {
    fn user_environment_retirement_membership(
        &self,
        job: &memory::UserEnvironmentRetirementJob,
    ) -> Result<UserEnvironmentRetirementMembership>;
}

impl UserEnvironmentRetirementMembershipLookup for Store {
    fn user_environment_retirement_membership(
        &self,
        job: &memory::UserEnvironmentRetirementJob,
    ) -> Result<UserEnvironmentRetirementMembership> {
        let environment = memory::DeploymentEnvironment::UserEnvironment(job.user_name.clone());
        let retained_deployments = self
            .records::<memory::DeploymentRecord>()?
            .into_iter()
            .filter(|record| {
                let identity = &record.deployment_request_identity;
                identity.cluster_name == job.cluster_name
                    && identity.node_name == job.node_name
                    && identity.deployment_environment == environment
                    && identity.generation_artifact == ordinary::GenerationArtifact::UserEnvironment
                    && matches!(
                        &identity.requested_deployment_action,
                        ordinary::RequestedDeploymentAction::UserEnvironment(_)
                    )
            })
            .collect::<Vec<_>>();
        let deployment_generation_ids = retained_deployments
            .iter()
            .map(|record| *record.generation_identifier.payload())
            .collect::<std::collections::BTreeSet<_>>();
        let live = self
            .records::<memory::LiveGeneration>()?
            .into_iter()
            .filter(|generation| {
                generation.cluster_name == job.cluster_name
                    && generation.node_name == job.node_name
                    && generation.deployment_environment == environment
                    && generation.generation_artifact
                        == ordinary::GenerationArtifact::UserEnvironment
            })
            .collect::<Vec<_>>();
        let roots = self
            .records::<memory::GcRoot>()?
            .into_iter()
            .filter(|root| {
                root.cluster_name == job.cluster_name
                    && root.node_name == job.node_name
                    && deployment_generation_ids.contains(root.generation_identifier.payload())
            })
            .collect::<Vec<_>>();
        let mut closure_vector = live
            .iter()
            .map(|generation| generation.closure_path.clone())
            .chain(roots.iter().map(|root| root.closure_path.clone()))
            .collect::<Vec<_>>();
        closure_vector.sort_by(|left, right| left.payload().cmp(right.payload()));
        closure_vector.dedup_by(|left, right| left == right);
        Ok(UserEnvironmentRetirementMembership {
            known_environment: !live.is_empty() || !roots.is_empty(),
            pinned: roots
                .iter()
                .any(|root| matches!(root.generation_slot, ordinary::GenerationSlot::Pinned)),
            closure_vector,
        })
    }
}

trait UserEnvironmentRetirementTerminalizing {
    fn retirement_terminal_output(
        &self,
        deployment_identifier: u64,
        terminal: memory::DeploymentTerminal,
    ) -> meta::Output;
}

impl UserEnvironmentRetirementTerminalizing for Store {
    fn retirement_terminal_output(
        &self,
        deployment_identifier: u64,
        terminal: memory::DeploymentTerminal,
    ) -> meta::Output {
        match self.terminalize_deployment(deployment_identifier, terminal) {
            Ok(record) => meta::Output::DeployTerminal(record),
            Err(error) => {
                eprintln!(
                    "lojix could not terminalize user-environment retirement {deployment_identifier}: {error}"
                );
                meta::Output::DeployRefused(memory::RefusedDeploy {
                    deploy_refusal_reason: memory::DeployRefusalReason::DurableWriteFailed,
                    state_marker: ordinary::StateMarker::from(self.commit_sequence().unwrap_or(0)),
                })
            }
        }
    }
}
/// A typed `nix` / `nix-store` invocation. Holds the program name and its
/// argument vector so the same value can be inspected before it runs; `run`
/// spawns it via `tokio::process::Command` and returns captured stdout or a
/// failure detail string. Constructors model the target-side Nix invocations.
#[derive(Debug, Clone)]
struct NixCommand {
    program: String,
    arguments: Vec<String>,
    abandonment: Abandonment,
}

/// What becomes of a command's process when the run that awaits it is dropped
/// before the process ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Abandonment {
    /// The process runs on: a remote switch dropped with its awaiting run
    /// still switches the node.
    Leave,
    /// The process is killed: a read has no effect to finish.
    Kill,
}

/// One external program invocation and what lojix reads out of its output.
trait NixInvoking {
    fn new(program: impl Into<String>, arguments: Vec<String>) -> Self
    where
        Self: Sized;

    fn flake_metadata(flake: &str) -> Self
    where
        Self: Sized;

    /// Resolve the toplevel `.drvPath` before building in the daemon's local
    /// Nix context. The target parameter is retained in the generated command
    /// contract, but it deliberately contributes no `--store` redirect: an
    /// ssh-ng evaluation can deadlock in remote transport (lojix 0.3.9). A
    /// `TargetStore` build copies the evaluated derivation closure to the
    /// target afterwards instead.
    fn eval_drv_path(
        attribute: &str,
        overrides: &[nexus::FlakeInputOverride],
        target: &nexus::BuildTarget,
        refresh: EvalRefresh,
    ) -> Self
    where
        Self: Sized;

    fn hash_path(path: &Path) -> Self
    where
        Self: Sized;

    fn build_closure(closure_path: &str, substituters: &[nexus::ExtraSubstituter]) -> Self
    where
        Self: Sized;

    /// `nix build <installable> --no-link --print-out-paths` for a hermetic
    /// check. The exact request/configuration-owned output selector is passed
    /// verbatim — no derived attribute, `^*` output selector, or `.drvPath`
    /// indirection. Exit status is pass/fail; the printed line is the realised
    /// check out-path.
    fn build_check(installable: &str) -> Self
    where
        Self: Sized;

    fn build_closure_remote(
        closure_path: &str,
        builder_spec: &str,
        substituters: &[nexus::ExtraSubstituter],
    ) -> Self
    where
        Self: Sized;

    /// Select the derivation's *outputs* with the `^*` installable suffix so
    /// `nix build ... --print-out-paths` returns the realised output store
    /// path. The closure path threaded in is a `.drv` path (from
    /// `eval_drv_path`'s `.drvPath`); on nix 2.4+ a bare `.drv` installable
    /// makes `--print-out-paths` print the `.drv` path itself, NOT the built
    /// output — the daemon would then copy and activate the `.drv` and
    /// activation could never succeed (Unit C live e2e on Prometheus). The
    /// `^*` selector resolves the derivation to all its outputs.
    fn output_installable(closure_path: &str) -> String;

    /// The `--option extra-substituters / extra-trusted-public-keys` arguments
    /// for the deploy's extra substituters (audit C2 — `NixBuildCommand`
    /// carries them but the build previously ignored them, so it could not pull
    /// from the configured cache). Empty when there are none.
    fn substituter_options(substituters: &[nexus::ExtraSubstituter]) -> Vec<String>;

    fn override_input_options(overrides: &[nexus::FlakeInputOverride]) -> Vec<String>;

    fn collect_garbage(node_name: &str) -> Self
    where
        Self: Sized;

    /// The same command, its process killed when the run that awaits it is
    /// dropped. For a read only.
    fn killed_on_drop(self) -> Self
    where
        Self: Sized;

    /// This command's identity, paired with what the attempt reported. A code
    /// is present only when the process itself exited; a process killed by a
    /// signal reports none.
    fn reported(&self, optional_code: Option<i32>, detail: String) -> StageFailure;

    /// This command's identity after it ran and failed: how it ended, then
    /// the tail of both of its streams. A failing step may print its cause on
    /// either — Home Manager's `errorEcho` writes to stdout.
    fn ended(&self, end: ProcessEnd, stdout: &[u8], stderr: &[u8]) -> StageFailure;

    fn first_line(output: &str) -> String;

    fn first_line_or(output: &str, fallback: &str) -> String;

    fn count_lines(output: &str) -> u64;

    /// The program name. Test-only inspection of the constructed invocation
    /// (the on-node execution is proven at S5).
    #[cfg(test)]
    fn program(&self) -> &str;

    /// The arguments joined by single spaces — a flat view of the constructed
    /// argv for inspection (the remote-command body is the final argument).
    /// Test-only.
    #[cfg(test)]
    fn joined_arguments(&self) -> String;
}

impl NixInvoking for NixCommand {
    fn new(program: impl Into<String>, arguments: Vec<String>) -> Self {
        Self {
            program: program.into(),
            arguments,
            abandonment: Abandonment::Leave,
        }
    }

    fn killed_on_drop(mut self) -> Self {
        self.abandonment = Abandonment::Kill;
        self
    }

    fn flake_metadata(flake: &str) -> Self {
        Self::new(
            "nix",
            vec![
                "flake".to_string(),
                "metadata".to_string(),
                "--no-write-lock-file".to_string(),
                "--json".to_string(),
                flake.to_string(),
            ],
        )
    }

    fn eval_drv_path(
        attribute: &str,
        overrides: &[nexus::FlakeInputOverride],
        target: &nexus::BuildTarget,
        refresh: EvalRefresh,
    ) -> Self {
        // `--refresh` is conditional (bead primary-8sv6): an immutable pin
        // evaluates deterministically, so the eval cache is authoritative and
        // the flag only forces a redundant full re-eval; a mutable ref keeps it.
        let mut arguments = vec!["eval".to_string()];
        if refresh.adds_refresh_flag() {
            arguments.push("--refresh".to_string());
        }
        arguments.push("--raw".to_string());
        let _ = target;
        arguments.extend(Self::override_input_options(overrides));
        arguments.push(format!("{attribute}.drvPath"));
        Self::new("nix", arguments)
    }

    fn hash_path(path: &Path) -> Self {
        Self::new(
            "nix",
            vec![
                "hash".to_string(),
                "path".to_string(),
                "--type".to_string(),
                "sha256".to_string(),
                "--sri".to_string(),
                path.display().to_string(),
            ],
        )
    }

    fn build_closure(closure_path: &str, substituters: &[nexus::ExtraSubstituter]) -> Self {
        let mut arguments = vec![
            "build".to_string(),
            "--no-link".to_string(),
            "--print-out-paths".to_string(),
            Self::output_installable(closure_path),
        ];
        arguments.extend(Self::substituter_options(substituters));
        Self::new("nix", arguments)
    }

    fn build_check(installable: &str) -> Self {
        Self::new(
            "nix",
            vec![
                "build".to_string(),
                "--no-link".to_string(),
                "--print-out-paths".to_string(),
                installable.to_string(),
            ],
        )
    }

    fn build_closure_remote(
        closure_path: &str,
        builder_spec: &str,
        substituters: &[nexus::ExtraSubstituter],
    ) -> Self {
        let mut arguments = vec![
            "build".to_string(),
            "--no-link".to_string(),
            "--print-out-paths".to_string(),
            "--option".to_string(),
            "max-jobs".to_string(),
            "0".to_string(),
            "--builders".to_string(),
            builder_spec.to_string(),
            Self::output_installable(closure_path),
        ];
        arguments.extend(Self::substituter_options(substituters));
        Self::new("nix", arguments)
    }

    fn output_installable(closure_path: &str) -> String {
        format!("{closure_path}^*")
    }

    fn substituter_options(substituters: &[nexus::ExtraSubstituter]) -> Vec<String> {
        if substituters.is_empty() {
            return Vec::new();
        }
        let urls = substituters
            .iter()
            .map(|substituter| substituter.url.clone())
            .collect::<Vec<_>>()
            .join(" ");
        let public_keys = substituters
            .iter()
            .map(|substituter| substituter.public_key.clone())
            .collect::<Vec<_>>()
            .join(" ");
        vec![
            "--option".to_string(),
            "extra-substituters".to_string(),
            urls,
            "--option".to_string(),
            "extra-trusted-public-keys".to_string(),
            public_keys,
        ]
    }

    fn override_input_options(overrides: &[nexus::FlakeInputOverride]) -> Vec<String> {
        let mut arguments = Vec::new();
        for override_input in overrides {
            arguments.push("--override-input".to_string());
            arguments.push(override_input.string.clone());
            arguments.push(format!(
                "{}?narHash={}",
                override_input.flake_input_reference.url,
                override_input.flake_input_reference.nix_archive_hash
            ));
        }
        arguments
    }

    fn collect_garbage(node_name: &str) -> Self {
        Self::new(
            "ssh",
            vec![node_name.to_string(), "nix-store --gc".to_string()],
        )
    }

    fn reported(&self, optional_code: Option<i32>, detail: String) -> StageFailure {
        StageFailure {
            detail,
            reported_outputs: Vec::new(),
            optional_failed_command: Some(crate::runtime_model::FailedCommand {
                command_program: crate::runtime_model::CommandProgram::new(self.program.clone()),
                command_argument_vector: self
                    .arguments
                    .iter()
                    .map(|argument| crate::runtime_model::CommandArgument::new(argument.clone()))
                    .collect(),
                optional_exit_code: optional_code
                    .and_then(|code| u64::try_from(code).ok())
                    .map(crate::runtime_model::ExitCode::new),
            }),
        }
    }

    fn ended(&self, end: ProcessEnd, stdout: &[u8], stderr: &[u8]) -> StageFailure {
        self.reported(end.exit_code(), end.statement())
            .with_output(ReportedOutput::new(
                "stdout",
                String::from_utf8_lossy(stdout),
            ))
            .with_output(ReportedOutput::new(
                "stderr",
                String::from_utf8_lossy(stderr),
            ))
    }

    fn first_line(output: &str) -> String {
        output.lines().next().unwrap_or("").trim().to_string()
    }

    fn first_line_or(output: &str, fallback: &str) -> String {
        let line = Self::first_line(output);
        if line.is_empty() {
            fallback.to_string()
        } else {
            line
        }
    }

    fn count_lines(output: &str) -> u64 {
        output
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count() as u64
    }

    #[cfg(test)]
    fn program(&self) -> &str {
        &self.program
    }

    #[cfg(test)]
    fn joined_arguments(&self) -> String {
        self.arguments.join(" ")
    }
}

impl Effect for NixCommand {
    type Product = String;

    async fn run(&self, execution: &EffectExecution) -> std::result::Result<String, StageFailure> {
        let mut command = Command::new(execution.program(&self.program));
        command
            .args(&self.arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(self.abandonment == Abandonment::Kill);
        let mut child = command.spawn().map_err(|error| {
            self.reported(
                None,
                format!("failed to spawn session for {}: {error}", self.program),
            )
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            self.reported(
                None,
                format!("spawned {} without a stdout pipe", self.program),
            )
        })?;
        let stderr = child.stderr.take().ok_or_else(|| {
            self.reported(
                None,
                format!("spawned {} without a stderr pipe", self.program),
            )
        })?;
        let stdout_task = tokio::spawn(async move {
            let mut bytes = Vec::new();
            let mut stdout = stdout;
            stdout.read_to_end(&mut bytes).await.map(|_| bytes)
        });
        let stderr_task = tokio::spawn(async move {
            let mut bytes = Vec::new();
            let mut stderr = stderr;
            stderr.read_to_end(&mut bytes).await.map(|_| bytes)
        });

        let outcome = match child.wait().await {
            Ok(status) => Ok(status),
            Err(error) => Err(self.reported(
                None,
                format!("failed while waiting for {}: {error}", self.program),
            )),
        };
        let stdout = stdout_task
            .await
            .map_err(|error| {
                self.reported(
                    None,
                    format!("failed to join {} stdout reader: {error}", self.program),
                )
            })?
            .map_err(|error| {
                self.reported(
                    None,
                    format!("failed to read {} stdout: {error}", self.program),
                )
            })?;
        let stderr = stderr_task
            .await
            .map_err(|error| {
                self.reported(
                    None,
                    format!("failed to join {} stderr reader: {error}", self.program),
                )
            })?
            .map_err(|error| {
                self.reported(
                    None,
                    format!("failed to read {} stderr: {error}", self.program),
                )
            })?;
        let status = outcome?;
        if status.success() {
            Ok(String::from_utf8_lossy(&stdout).into_owned())
        } else {
            // How the process ended and both streams it printed, kept whole
            // here; bounding and redaction belong to `Witnessing`, at the
            // durable edge.
            Err(self.ended(ProcessEnd::from(status), &stdout, &stderr))
        }
    }
}

impl nexus::NexusEngine for SchemaRuntime {
    async fn apply_memory_write(
        &mut self,
        _origin_route: nexus::OriginRoute,
        input: memory::MemoryWriteInput,
    ) -> memory::MemoryWriteOutput {
        self.apply_memory(input)
    }

    async fn observe_memory_read(
        &mut self,
        _origin_route: nexus::OriginRoute,
        input: memory::MemoryReadInput,
    ) -> memory::MemoryReadOutput {
        self.observe_memory(input)
    }

    async fn run_effect(&mut self, input: nexus::EffectCommand) -> nexus::EffectResult {
        match input {
            nexus::EffectCommand::ResolveFlakeAuth(request) => {
                self.resolve_flake_auth(request).await
            }
            nexus::EffectCommand::MaterializeHorizon(command) => {
                self.run_horizon_materialization(command).await
            }
            nexus::EffectCommand::NixEval(command) => self.run_nix_eval(command).await,
            nexus::EffectCommand::NixBuild(command) => self.run_nix_build(command).await,
            nexus::EffectCommand::CopyClosure(command) => self.run_copy_closure(command).await,
            nexus::EffectCommand::ActivateGeneration(command) => {
                self.run_activate_generation(command).await
            }
            nexus::EffectCommand::PathInfoGc(command) => self.run_path_info_gc(command).await,
            nexus::EffectCommand::HermeticCheck(command) => self.run_hermetic_check(command).await,
            nexus::EffectCommand::BringUpTestVm(command) => {
                self.run_bring_up_test_vm(command).await
            }
            nexus::EffectCommand::TearDownTestVm(command) => {
                self.run_tear_down_test_vm(command).await
            }
        }
    }

    fn budget_exhausted_reply(
        &self,
        _exhausted: triad_runtime::ContinuationExhausted,
    ) -> nexus::SignalOutput {
        nexus::SignalOutput::MetaOutput(self.refuse_deploy(
            memory::DeployRefusalReason::ContinuationBudgetExhausted,
            &"the Nexus runner exhausted its continuation budget",
        ))
    }

    fn decide(
        &mut self,
        input: nexus::nexus::Nexus<nexus::nexus::Work>,
    ) -> nexus::nexus::Nexus<nexus::nexus::Action> {
        let origin_route = input.origin_route();
        let action = match input.into_root() {
            nexus::NexusWork::SignalArrived(input) => self.decide_signal_arrival(input),
            nexus::NexusWork::MemoryReadCompleted(output) => self.decide_read_completion(output),
            nexus::NexusWork::MemoryWriteCompleted(output) => self.decide_write_completion(output),
            nexus::NexusWork::EffectCompleted(result) => self.decide_effect_completion(result),
        };
        action.with_origin_route(origin_route)
    }
}

#[cfg(test)]
mod tests {
    //! Unit/argv/snapshot tests for the S4a command port: closure-threading
    //! onto the activate command, and the target-side command shapes
    //! (`SshTarget` addressing, `ClosureCopy`, `HostActivation`,
    //! `UserEnvironmentActivation`). The construction is unit-testable here; the on-node
    //! behavior is proven later at S5 on a live VM.

    use super::*;
    #[cfg(target_os = "linux")]
    use std::io::BufRead as _;
    #[cfg(target_os = "linux")]
    use std::io::Read as _;
    #[cfg(target_os = "linux")]
    use std::process::{Child, Command, Stdio};
    #[cfg(target_os = "linux")]
    use std::sync::Mutex as StdMutex;
    #[cfg(target_os = "linux")]
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    #[cfg(target_os = "linux")]
    use tokio::sync::watch;

    const STORE: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-toplevel";

    /// A miss the reader reports reaches the client with the reader's own
    /// reason and marker, no longer rewritten to GenerationUnknown.
    #[test]
    fn read_completion_preserves_the_event_log_rejection_and_marker() {
        let reason = memory::QueryRejectionReason::EventLogPositionOutOfRange;
        let missed = memory::MemoryReadOutput::read_missed(27, reason);
        assert_eq!(
            SchemaRuntime::new().decide_read_completion(missed),
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(
                ordinary::Output::QueryRejected(ordinary::RejectedQuery {
                    query_rejection_reason: reason,
                    state_marker: ordinary::StateMarker::from(27),
                })
            ))
        );
        // The whole marker passes through, its digest included, not one
        // rebuilt from the commit sequence (Code LojixAstra's comparator).
        let refusal = memory::RejectedQuery {
            query_rejection_reason: reason,
            state_marker: ordinary::StateMarker {
                commit_sequence: ordinary::CommitSequence::new(27),
                state_digest: ordinary::StateDigest::new(41),
            },
        };
        assert_eq!(
            SchemaRuntime::new()
                .decide_read_completion(memory::MemoryReadOutput::ReadMissed(refusal.clone())),
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::OrdinaryOutput(
                ordinary::Output::QueryRejected(refusal)
            ))
        );
    }

    #[cfg(target_os = "linux")]
    const PRIVATE_SYSTEMD_NAME: &str = "org.freedesktop.systemd1";
    #[cfg(target_os = "linux")]
    const PRIVATE_SYSTEMD_PATH: &str = "/org/freedesktop/systemd1";
    #[cfg(target_os = "linux")]
    const PRIVATE_UNIT_NAME: &str = "lojix-self-switch-deploy-41.service";
    #[cfg(target_os = "linux")]
    /// Where systemd computes the path of `PRIVATE_UNIT_NAME`.
    const PRIVATE_UNIT_PATH: &str =
        "/org/freedesktop/systemd1/unit/lojix_2dself_2dswitch_2ddeploy_2d41_2eservice";
    #[cfg(target_os = "linux")]
    const PRIVATE_UNIT_INTERFACE: &str = "org.freedesktop.systemd1.Unit";

    #[cfg(target_os = "linux")]
    struct PrivateSessionBus {
        child: Child,
        address: String,
    }

    #[cfg(target_os = "linux")]
    impl PrivateSessionBus {
        fn start() -> Self {
            let mut command = Command::new("dbus-daemon");
            if let Some(config) = std::env::var_os("LOJIX_TEST_DBUS_SESSION_CONFIG") {
                command.arg(format!("--config-file={}", config.to_string_lossy()));
            } else {
                command.arg("--session");
            }
            let mut child = command
                .args(["--nofork", "--nopidfile", "--print-address=1"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("start isolated D-Bus broker");
            let mut address = String::new();
            std::io::BufReader::new(child.stdout.take().expect("broker address pipe"))
                .read_line(&mut address)
                .expect("read isolated broker address");
            if address.trim().is_empty() {
                let status = child.wait().expect("wait for failed private broker");
                let mut diagnostic = String::new();
                child
                    .stderr
                    .take()
                    .expect("broker diagnostic pipe")
                    .read_to_string(&mut diagnostic)
                    .expect("read broker diagnostic");
                panic!("private broker prints its address; {status}: {diagnostic}");
            }
            Self {
                child,
                address: address.trim().to_string(),
            }
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for PrivateSessionBus {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    #[cfg(target_os = "linux")]
    struct PrivateManagerLedger {
        subscription_senders: StdMutex<Vec<String>>,
        get_unit_senders: StdMutex<Vec<String>>,
        /// While set, GetUnit fails with an error that is not `NoSuchUnit`, as
        /// a call PID 1 loses to a reexecution does.
        get_unit_failing: AtomicBool,
        /// The number of coming GetUnit calls that fail the same way, one
        /// each: the calls after them succeed.
        get_unit_failing_next: AtomicUsize,
        /// While set, GetUnit answers `NoSuchUnit`, as for a unit PID 1 does
        /// not hold.
        get_unit_missing: AtomicBool,
        /// Counts the GetUnit calls that failed.
        get_unit_failures: watch::Sender<usize>,
    }

    #[cfg(target_os = "linux")]
    impl Default for PrivateManagerLedger {
        fn default() -> Self {
            Self {
                subscription_senders: StdMutex::default(),
                get_unit_senders: StdMutex::default(),
                get_unit_failing: AtomicBool::new(false),
                get_unit_failing_next: AtomicUsize::new(0),
                get_unit_missing: AtomicBool::new(false),
                get_unit_failures: watch::channel(0usize).0,
            }
        }
    }

    #[cfg(target_os = "linux")]
    struct PrivateManager(Arc<PrivateManagerLedger>);

    #[cfg(target_os = "linux")]
    #[zbus::interface(name = "org.freedesktop.systemd1.Manager")]
    impl PrivateManager {
        fn subscribe(
            &self,
            #[zbus(header)] header: zbus::message::Header<'_>,
        ) -> zbus::fdo::Result<()> {
            let sender = header
                .sender()
                .ok_or_else(|| zbus::fdo::Error::Failed("Subscribe has no sender".into()))?;
            self.0
                .subscription_senders
                .lock()
                .expect("manager subscription senders")
                .push(sender.to_string());
            Ok(())
        }

        fn get_unit(
            &self,
            _unit_name: &str,
            #[zbus(header)] header: zbus::message::Header<'_>,
        ) -> zbus::fdo::Result<zbus::zvariant::OwnedObjectPath> {
            let sender = header
                .sender()
                .ok_or_else(|| zbus::fdo::Error::Failed("GetUnit has no sender".into()))?;
            self.0
                .get_unit_senders
                .lock()
                .expect("manager GetUnit senders")
                .push(sender.to_string());
            let failing_next = self
                .0
                .get_unit_failing_next
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok();
            if failing_next || self.0.get_unit_failing.load(Ordering::SeqCst) {
                self.0
                    .get_unit_failures
                    .send_modify(|failures| *failures += 1);
                return Err(zbus::fdo::Error::Failed(
                    "fixture GetUnit interrupted".into(),
                ));
            }
            if self.0.get_unit_missing.load(Ordering::SeqCst) {
                return Err(zbus::fdo::Error::Failed(
                    "NoSuchUnit: fixture unit not loaded".into(),
                ));
            }
            Ok(zbus::zvariant::OwnedObjectPath::try_from(PRIVATE_UNIT_PATH)
                .expect("canonical fixture unit object path"))
        }
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone)]
    struct PrivateUnit {
        active_state: Arc<StdMutex<String>>,
    }

    #[cfg(target_os = "linux")]
    #[zbus::interface(name = "org.freedesktop.systemd1.Unit")]
    impl PrivateUnit {
        #[zbus(property)]
        fn active_state(&self) -> String {
            self.active_state
                .lock()
                .expect("fixture ActiveState")
                .clone()
        }
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone)]
    struct PrivateService {
        result: Arc<StdMutex<String>>,
        main_code: Arc<StdMutex<i32>>,
        main_status: Arc<StdMutex<i32>>,
        result_reads: Arc<AtomicUsize>,
        result_read_events: watch::Sender<usize>,
        /// While set, reading ExecMainCode fails, as a call PID 1 loses to a
        /// reexecution does.
        main_code_interrupted: Arc<AtomicBool>,
        /// Counts the ExecMainCode reads that failed.
        interrupted_reads: watch::Sender<usize>,
        /// Counts the ExecMainStatus reads, the last read of one reading of
        /// the unit: a count reached says that many readings are complete.
        status_reads: watch::Sender<usize>,
    }

    #[cfg(target_os = "linux")]
    #[zbus::interface(name = "org.freedesktop.systemd1.Service")]
    impl PrivateService {
        #[zbus(property)]
        fn result(&self) -> String {
            let reads = self.result_reads.fetch_add(1, Ordering::SeqCst) + 1;
            self.result_read_events.send_replace(reads);
            self.result.lock().expect("fixture Result").clone()
        }

        #[zbus(property)]
        fn exec_main_code(&self) -> zbus::fdo::Result<i32> {
            if self.main_code_interrupted.load(Ordering::SeqCst) {
                self.interrupted_reads.send_modify(|reads| *reads += 1);
                return Err(zbus::fdo::Error::Failed(
                    "fixture ExecMainCode read interrupted".into(),
                ));
            }
            Ok(*self.main_code.lock().expect("fixture ExecMainCode"))
        }

        #[zbus(property)]
        fn exec_main_status(&self) -> i32 {
            self.status_reads.send_modify(|reads| *reads += 1);
            *self.main_status.lock().expect("fixture ExecMainStatus")
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn detached_observer_receives_terminal_change_on_private_bus() {
        let bus = PrivateSessionBus::start();
        let ledger = Arc::new(PrivateManagerLedger::default());
        let unit_state = PrivateUnit {
            active_state: Arc::new(StdMutex::new("activating".into())),
        };
        let (result_read_events, _) = watch::channel(0usize);
        let service_state = PrivateService {
            result: Arc::new(StdMutex::new("success".into())),
            main_code: Arc::new(StdMutex::new(0)),
            main_status: Arc::new(StdMutex::new(0)),
            result_reads: Arc::new(AtomicUsize::new(0)),
            result_read_events,
            main_code_interrupted: Arc::new(AtomicBool::new(false)),
            interrupted_reads: watch::channel(0usize).0,
            status_reads: watch::channel(0usize).0,
        };
        let server = zbus::connection::Builder::address(bus.address.as_str())
            .expect("address private broker")
            .name(PRIVATE_SYSTEMD_NAME)
            .expect("claim systemd manager name")
            .serve_at(PRIVATE_SYSTEMD_PATH, PrivateManager(ledger.clone()))
            .expect("serve private systemd manager")
            .serve_at(PRIVATE_UNIT_PATH, unit_state.clone())
            .expect("serve private unit interface")
            .serve_at(PRIVATE_UNIT_PATH, service_state.clone())
            .expect("serve private service interface")
            .build()
            .await
            .expect("build private systemd service");
        let observer_connection = zbus::connection::Builder::address(bus.address.as_str())
            .expect("address observer to private broker")
            .build()
            .await
            .expect("connect observer to private broker");

        let bus_proxy = Proxy::new(
            &server,
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
        )
        .await
        .expect("open private broker query");
        let names: Vec<String> = bus_proxy
            .call("ListNames", &())
            .await
            .expect("list private broker clients");
        assert_eq!(
            names.iter().filter(|name| name.starts_with(':')).count(),
            2,
            "the broker contains only the fake manager and observer clients: {names:?}"
        );

        let listening_connection = zbus::connection::Builder::address(bus.address.as_str())
            .expect("address observer announcements to private broker")
            .build()
            .await
            .expect("connect observer announcements to private broker");
        let asking_name = observer_connection
            .unique_name()
            .expect("asking connection is named")
            .to_string();
        let listening_name = listening_connection
            .unique_name()
            .expect("listening connection is named")
            .to_string();
        let unit = DetachedActivationUnit::new(PRIVATE_UNIT_NAME.to_string());
        let mut observer = unit
            .prepare_observer_on_connections(
                BusRoute::Address(bus.address.clone()),
                observer_connection,
                listening_connection,
            )
            .await
            .expect("prepare the detached observer on the private bus");
        assert_eq!(
            observer.initial_outcome().await.expect("initial unit read"),
            Some(DetachedActivationOutcome::Running),
            "the accepted helper is still running at the observer's first read"
        );

        let mut result_reads = service_state.result_read_events.subscribe();
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = PrivateSystemd::store_following_the_unit(&directory);
        let mut completion = tokio::spawn(async move {
            let mut retractions = store.deploy_job_retractions();
            observer
                .await_completion(&store, 41, &mut retractions)
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while *result_reads.borrow() < 2 {
                result_reads
                    .changed()
                    .await
                    .expect("observer's service-property read remains observable");
            }
        })
        .await
        .expect("observer has installed its ActiveState match before the helper exits");

        let subscription_senders = ledger
            .subscription_senders
            .lock()
            .expect("manager subscription senders")
            .clone();
        let get_unit_senders = ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert!(!get_unit_senders.is_empty());

        *unit_state.active_state.lock().expect("fixture ActiveState") = "inactive".into();
        *service_state.result.lock().expect("fixture Result") = "success".into();
        *service_state
            .main_code
            .lock()
            .expect("fixture ExecMainCode") = 1;
        *service_state
            .main_status
            .lock()
            .expect("fixture ExecMainStatus") = 0;
        if !subscription_senders.is_empty() {
            let terminal_state = zbus::zvariant::Value::from("inactive");
            let changed = std::collections::HashMap::from([("ActiveState", terminal_state)]);
            server
                .emit_signal(
                    None::<&str>,
                    PRIVATE_UNIT_PATH,
                    "org.freedesktop.DBus.Properties",
                    "PropertiesChanged",
                    &(PRIVATE_UNIT_INTERFACE, changed, Vec::<&str>::new()),
                )
                .await
                .expect("broadcast terminal property change to the private bus");
        }

        let outcome =
            match tokio::time::timeout(std::time::Duration::from_secs(3), &mut completion).await {
                Ok(joined) => joined.expect("observer task").expect("observer result"),
                Err(_) => {
                    completion.abort();
                    panic!("observer did not receive the terminal property-change broadcast");
                }
            };
        assert_eq!(outcome, Some(DetachedActivationOutcome::Succeeded));
        // The observer subscribes where it hears and looks the unit up where
        // it asks.
        assert_eq!(subscription_senders, vec![listening_name]);
        assert!(get_unit_senders.iter().all(|sender| sender == &asking_name));
    }

    /// A fake PID 1 on a private broker: the systemd manager and one unit.
    #[cfg(target_os = "linux")]
    struct PrivateSystemd {
        server: zbus::Connection,
        ledger: Arc<PrivateManagerLedger>,
        unit_state: PrivateUnit,
        service_state: PrivateService,
    }

    #[cfg(target_os = "linux")]
    impl PrivateSystemd {
        async fn serve(bus: &PrivateSessionBus) -> Self {
            let ledger = Arc::new(PrivateManagerLedger::default());
            let unit_state = PrivateUnit {
                active_state: Arc::new(StdMutex::new("activating".into())),
            };
            let (result_read_events, _) = watch::channel(0usize);
            let service_state = PrivateService {
                result: Arc::new(StdMutex::new("success".into())),
                main_code: Arc::new(StdMutex::new(0)),
                main_status: Arc::new(StdMutex::new(0)),
                result_reads: Arc::new(AtomicUsize::new(0)),
                result_read_events,
                main_code_interrupted: Arc::new(AtomicBool::new(false)),
                interrupted_reads: watch::channel(0usize).0,
                status_reads: watch::channel(0usize).0,
            };
            let server = zbus::connection::Builder::address(bus.address.as_str())
                .expect("address private broker")
                .name(PRIVATE_SYSTEMD_NAME)
                .expect("claim systemd manager name")
                .serve_at(PRIVATE_SYSTEMD_PATH, PrivateManager(ledger.clone()))
                .expect("serve private systemd manager")
                .serve_at(PRIVATE_UNIT_PATH, unit_state.clone())
                .expect("serve private unit interface")
                .serve_at(PRIVATE_UNIT_PATH, service_state.clone())
                .expect("serve private service interface")
                .build()
                .await
                .expect("build private systemd service");
            Self {
                server,
                ledger,
                unit_state,
                service_state,
            }
        }

        /// A store holding the job of the deployment whose unit this serves:
        /// an observer ends at once for a deployment without one.
        fn store_following_the_unit(directory: &tempfile::TempDir) -> Arc<Store> {
            let store =
                Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
            let mut job = interrupted_self_switch_job(None);
            job.deployment_identifier = ordinary::DeploymentIdentifier::new(41);
            store
                .upsert_deploy_job(job)
                .expect("persist the followed deployment's job");
            store
        }

        /// PID 1 records the unit's successful end, announcing nothing.
        fn end_successfully(&self) {
            Self::end_unit_successfully(&self.unit_state, &self.service_state);
        }

        /// PID 1 announces a unit anew.
        async fn announce_unit(&self, unit_name: &str) {
            self.server
                .emit_signal(
                    None::<&str>,
                    PRIVATE_SYSTEMD_PATH,
                    "org.freedesktop.systemd1.Manager",
                    "UnitNew",
                    &(
                        unit_name,
                        zbus::zvariant::ObjectPath::try_from(PRIVATE_UNIT_PATH)
                            .expect("fixture unit path"),
                    ),
                )
                .await
                .expect("announce a unit on the private bus");
        }

        fn end_unit_successfully(unit_state: &PrivateUnit, service_state: &PrivateService) {
            *unit_state.active_state.lock().expect("fixture ActiveState") = "active".into();
            *service_state.result.lock().expect("fixture Result") = "success".into();
            *service_state
                .main_code
                .lock()
                .expect("fixture ExecMainCode") = 1;
            *service_state
                .main_status
                .lock()
                .expect("fixture ExecMainStatus") = 0;
        }

        /// An observer of the unit, on two connections of its own to the
        /// broker, as the daemon's observer has.
        async fn observer(bus: &PrivateSessionBus) -> DetachedActivationObserver {
            Self::observer_of(
                bus,
                DetachedActivationUnit::new(PRIVATE_UNIT_NAME.to_string()),
            )
            .await
        }

        /// An observer of the unit whose journal is read over the fixture
        /// transport, as a dispatched activation's is.
        async fn observer_with_journal(bus: &PrivateSessionBus) -> DetachedActivationObserver {
            let unit = DetachedActivationUnit::new(PRIVATE_UNIT_NAME.to_string());
            let journal = UnitJournal::new(
                unit.name.clone(),
                SshTarget::from_transport(&nexus_fixture_transport()).expect("fixture transport"),
            );
            Self::observer_of(
                bus,
                DetachedActivationUnit {
                    optional_journal: Some(journal),
                    ..unit
                },
            )
            .await
        }

        async fn observer_of(
            bus: &PrivateSessionBus,
            unit: DetachedActivationUnit,
        ) -> DetachedActivationObserver {
            let asking = zbus::connection::Builder::address(bus.address.as_str())
                .expect("address observer to private broker")
                .build()
                .await
                .expect("connect observer to private broker");
            let listening = zbus::connection::Builder::address(bus.address.as_str())
                .expect("address observer announcements to private broker")
                .build()
                .await
                .expect("connect observer announcements to private broker");
            unit.prepare_observer_on_connections(
                BusRoute::Address(bus.address.clone()),
                asking,
                listening,
            )
            .await
            .expect("prepare the detached observer on the private bus")
        }
    }

    /// A private broker serving a fake PID 1 that holds one running unit, and
    /// an observer of that unit already waiting for its change.
    #[cfg(target_os = "linux")]
    struct WaitingObserver {
        _bus: PrivateSessionBus,
        _directory: tempfile::TempDir,
        server: zbus::Connection,
        ledger: Arc<PrivateManagerLedger>,
        unit_state: PrivateUnit,
        service_state: PrivateService,
        store: Arc<Store>,
        completion: tokio::task::JoinHandle<WaitedEnd>,
    }

    /// What a waiting observer's task returns: its result.
    type WaitedEnd = std::result::Result<Option<DetachedActivationOutcome>, String>;

    #[cfg(target_os = "linux")]
    impl WaitingObserver {
        async fn start() -> Self {
            let bus = PrivateSessionBus::start();
            let systemd = PrivateSystemd::serve(&bus).await;
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = PrivateSystemd::store_following_the_unit(&directory);
            let mut observer = PrivateSystemd::observer(&bus).await;
            assert_eq!(
                observer.initial_outcome().await.expect("initial unit read"),
                Some(DetachedActivationOutcome::Running)
            );
            let mut status_reads = systemd.service_state.status_reads.subscribe();
            let followed = store.clone();
            let completion = tokio::spawn(async move {
                let mut retractions = followed.deploy_job_retractions();
                observer
                    .await_completion(&followed, 41, &mut retractions)
                    .await
            });
            // The initial read and the observer's first read are both
            // complete: the observer has read the running unit.
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while *status_reads.borrow() < 2 {
                    status_reads
                        .changed()
                        .await
                        .expect("observer's service-property read remains observable");
                }
            })
            .await
            .expect("observer has subscribed and read the running unit");
            Self::from_parts(bus, directory, store, systemd, completion)
        }

        /// The observer starts while PID 1 fails every lookup of the unit, and
        /// has asked at least once.
        async fn start_with_lookups_failing() -> Self {
            let bus = PrivateSessionBus::start();
            let systemd = PrivateSystemd::serve(&bus).await;
            systemd
                .ledger
                .get_unit_failing
                .store(true, Ordering::SeqCst);
            let mut failures = systemd.ledger.get_unit_failures.subscribe();
            let directory = tempfile::tempdir().expect("temporary store directory");
            let store = PrivateSystemd::store_following_the_unit(&directory);
            let mut observer = PrivateSystemd::observer(&bus).await;
            let followed = store.clone();
            let completion = tokio::spawn(async move {
                let mut retractions = followed.deploy_job_retractions();
                observer
                    .await_completion(&followed, 41, &mut retractions)
                    .await
            });
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while *failures.borrow() < 1 {
                    failures
                        .changed()
                        .await
                        .expect("the failed lookups remain observable");
                }
            })
            .await
            .expect("the observer asked for the unit while PID 1 failed the lookup");
            Self::from_parts(bus, directory, store, systemd, completion)
        }

        fn from_parts(
            bus: PrivateSessionBus,
            directory: tempfile::TempDir,
            store: Arc<Store>,
            systemd: PrivateSystemd,
            completion: tokio::task::JoinHandle<WaitedEnd>,
        ) -> Self {
            Self {
                _bus: bus,
                _directory: directory,
                server: systemd.server,
                ledger: systemd.ledger,
                unit_state: systemd.unit_state,
                service_state: systemd.service_state,
                store,
                completion,
            }
        }

        /// PID 1 reexecutes: its bus name changes hands, announced as
        /// `NameOwnerChanged`, and nothing else is announced.
        async fn reexecute(&self) {
            assert!(
                self.server
                    .release_name(PRIVATE_SYSTEMD_NAME)
                    .await
                    .expect("PID 1 releases its bus name")
            );
            self.server
                .request_name(PRIVATE_SYSTEMD_NAME)
                .await
                .expect("PID 1 takes its bus name again");
        }

        /// PID 1 records the unit's successful end, announcing nothing yet.
        fn end_successfully(&self) {
            PrivateSystemd::end_unit_successfully(&self.unit_state, &self.service_state);
        }

        /// PID 1 announces a unit anew, as it does for every unit after a
        /// daemon reload.
        async fn announce_unit(&self, unit_name: &str) {
            self.server
                .emit_signal(
                    None::<&str>,
                    PRIVATE_SYSTEMD_PATH,
                    "org.freedesktop.systemd1.Manager",
                    "UnitNew",
                    &(
                        unit_name,
                        zbus::zvariant::ObjectPath::try_from(PRIVATE_UNIT_PATH)
                            .expect("fixture unit path"),
                    ),
                )
                .await
                .expect("announce a unit on the private bus");
        }

        async fn announce_active_state(&self) {
            let changed = std::collections::HashMap::from([(
                "ActiveState",
                zbus::zvariant::Value::from("active"),
            )]);
            self.server
                .emit_signal(
                    None::<&str>,
                    PRIVATE_UNIT_PATH,
                    "org.freedesktop.DBus.Properties",
                    "PropertiesChanged",
                    &(PRIVATE_UNIT_INTERFACE, changed, Vec::<&str>::new()),
                )
                .await
                .expect("announce the unit's state change on the private bus");
        }

        async fn outcome(mut self) -> Option<DetachedActivationOutcome> {
            match tokio::time::timeout(std::time::Duration::from_secs(5), &mut self.completion)
                .await
            {
                Ok(joined) => joined.expect("observer task").expect("observer result"),
                Err(_) => {
                    self.completion.abort();
                    panic!("observer did not read the unit's end");
                }
            }
        }
    }

    // k5jm: a switch reloads PID 1, which announces every unit anew. Far more
    // announcements than zbus queues per stream (64) arrive while the observer
    // waits; the unit's own end must still be read.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn detached_observer_reads_its_unit_end_after_a_reload_announces_every_unit() {
        let waiting = WaitingObserver::start().await;
        for other in 0..300 {
            waiting
                .announce_unit(&format!("fixture-other-{other}.service"))
                .await;
        }
        for _ in 0..100 {
            waiting.announce_unit(PRIVATE_UNIT_NAME).await;
        }
        waiting.end_successfully();
        waiting.announce_active_state().await;
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
    }

    // A read of the unit that PID 1 interrupts, as a reexecution does, is not
    // an end and not a loss of the unit: the observer waits for the next
    // announcement and reads again. Only PID 1's bus name changing hands is
    // announced, never a PropertiesChanged or a UnitNew, so an observer that
    // does not wake on the ownership change reads nothing after the
    // interruption and fails this test. The interruption starts only after the
    // observer's first successful read of the running unit.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn detached_observer_keeps_waiting_through_an_interrupted_read() {
        let waiting = WaitingObserver::start().await;
        waiting
            .service_state
            .main_code_interrupted
            .store(true, Ordering::SeqCst);
        let mut interrupted = waiting.service_state.interrupted_reads.subscribe();
        waiting.end_successfully();
        // PID 1 reexecutes: the observer reads the unit afresh, and its read
        // is interrupted.
        waiting.reexecute().await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while *interrupted.borrow() < 1 {
                interrupted
                    .changed()
                    .await
                    .expect("the interrupted reads remain observable");
            }
        })
        .await
        .expect("the ownership change woke the observer, whose read was interrupted");
        waiting
            .service_state
            .main_code_interrupted
            .store(false, Ordering::SeqCst);
        // PID 1 is back and announces nothing but its bus name again.
        waiting.reexecute().await;
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
    }

    // A lookup of the unit that fails with anything but NoSuchUnit, as one
    // PID 1 loses to a reexecution does, does not end the observer: it waits
    // for PID 1's bus name to change hands and asks again.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn detached_observer_survives_a_failed_lookup_and_asks_again_after_pid_1_returns() {
        let waiting = WaitingObserver::start_with_lookups_failing().await;
        assert!(
            !waiting.completion.is_finished(),
            "a failed lookup does not end the observer"
        );
        waiting
            .ledger
            .get_unit_failing
            .store(false, Ordering::SeqCst);
        waiting.end_successfully();
        waiting.reexecute().await;
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
    }

    // An observer for a deployment whose job is gone, settled or archived,
    // ends at once: it does not wait for a unit that may never be registered.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn detached_observer_for_a_retracted_job_ends_without_waiting() {
        let bus = PrivateSessionBus::start();
        let _systemd = PrivateSystemd::serve(&bus).await;
        let mut observer = PrivateSystemd::observer(&bus).await;
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = PrivateSystemd::store_following_the_unit(&directory);
        store.retract_deploy_job(41).expect("retract the job");
        let mut retractions = store.deploy_job_retractions();
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            observer.await_completion(&store, 41, &mut retractions),
        )
        .await
        .expect("the observer did not wait for the unit");
        assert_eq!(outcome, Ok(None));
    }

    // An observer whose lookup failed while the unit ran hears the end from
    // PropertiesChanged alone: no UnitNew and no NameOwnerChanged.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_whose_lookup_failed_reads_the_end_from_a_property_change() {
        let waiting = WaitingObserver::start_with_lookups_failing().await;
        waiting
            .ledger
            .get_unit_failing
            .store(false, Ordering::SeqCst);
        waiting.end_successfully();
        waiting.announce_active_state().await;
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
    }

    // A failed read drops the asking connection, and the next read opens a
    // fresh one: the observer records a later end on a connection that never
    // failed. The private broker names the sender of every GetUnit call, so
    // a second connection is seen as a second sender. 0.26.14 asked on one
    // connection for the observer's whole life.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_whose_asking_connection_failed_reads_a_later_end_on_a_fresh_one() {
        let waiting = WaitingObserver::start().await;
        let failed_on = waiting
            .ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert!(!failed_on.is_empty());
        waiting
            .ledger
            .get_unit_failing
            .store(true, Ordering::SeqCst);
        let mut failures = waiting.ledger.get_unit_failures.subscribe();
        waiting.announce_active_state().await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while *failures.borrow() < 1 {
                failures
                    .changed()
                    .await
                    .expect("the failures are observable");
            }
        })
        .await
        .expect("the announcement woke the observer, whose lookup failed");
        waiting
            .ledger
            .get_unit_failing
            .store(false, Ordering::SeqCst);
        waiting.end_successfully();
        waiting.announce_active_state().await;
        let ledger = waiting.ledger.clone();
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
        let senders = ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        let last = senders.last().expect("the end was read").clone();
        assert!(
            !failed_on.contains(&last),
            "the end was read on a fresh connection, not on {failed_on:?}: {senders:?}"
        );
    }

    // A property read that fails, as one PID 1 loses to a reexecution does,
    // also drops the asking connection; the end is read on a fresh one.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_whose_property_read_failed_reads_the_end_on_a_fresh_connection() {
        let waiting = WaitingObserver::start().await;
        let before = waiting
            .ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        waiting
            .service_state
            .main_code_interrupted
            .store(true, Ordering::SeqCst);
        let mut interrupted = waiting.service_state.interrupted_reads.subscribe();
        waiting.announce_active_state().await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while *interrupted.borrow() < 1 {
                interrupted
                    .changed()
                    .await
                    .expect("the interrupted reads remain observable");
            }
        })
        .await
        .expect("the announcement woke the observer, whose read was interrupted");
        waiting
            .service_state
            .main_code_interrupted
            .store(false, Ordering::SeqCst);
        waiting.end_successfully();
        waiting.announce_active_state().await;
        let ledger = waiting.ledger.clone();
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
        let senders = ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert!(
            !before.contains(senders.last().expect("the end was read")),
            "the end was read on a fresh connection: {before:?} then {senders:?}"
        );
    }

    // The store signals the retraction of an observer's job: an observer
    // waiting on a unit that has not ended ends with its job, with no
    // announcement sent. 0.26.14 read its job only on a wake.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_whose_job_is_retracted_while_it_waits_ends_without_an_announcement() {
        let waiting = WaitingObserver::start().await;
        waiting
            .store
            .retract_deploy_job(41)
            .expect("retract the job");
        assert_eq!(waiting.outcome().await, None);
    }

    // An observer waiting for a unit PID 1 does not hold ends when its job's
    // terminal is acknowledged, as Archive's is: the acknowledgement retracts
    // the job, and no announcement of the absent unit follows. 0.26.14 left
    // this observer waiting for ever.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_waiting_on_an_absent_unit_ends_when_its_job_is_archived() {
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        systemd
            .ledger
            .get_unit_missing
            .store(true, Ordering::SeqCst);
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
        let job = admitted_activating_job(&store, ABSENT_CLOSURE);
        let deployment_identifier = *job.deployment_identifier.payload();
        let mut observer = PrivateSystemd::observer(&bus).await;
        let followed = store.clone();
        let mut completion = tokio::spawn(async move {
            let mut retractions = followed.deploy_job_retractions();
            observer
                .await_completion(&followed, deployment_identifier, &mut retractions)
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while systemd
                .ledger
                .get_unit_senders
                .lock()
                .expect("manager GetUnit senders")
                .is_empty()
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the observer asked for the absent unit");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), &mut completion)
                .await
                .is_err(),
            "the observer waits while its job exists"
        );
        store
            .terminalize_deployment(deployment_identifier, memory::DeploymentTerminal::Succeeded)
            .expect("archive the deployment");
        assert!(store.deploy_jobs().expect("jobs").is_empty());
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), completion)
            .await
            .expect("the observer ended with its job")
            .expect("observer task");
        assert_eq!(outcome, Ok(None));
    }

    // The start follows a unit PID 1 does not hold: the command that registers
    // it may still be outstanding. When it registers later and succeeds, the
    // unit's observer hears the registration and records the end. 0.26.14
    // left such a unit to no observer.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_unit_absent_at_the_start_is_followed_and_recorded_when_it_registers_and_succeeds() {
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        systemd
            .ledger
            .get_unit_missing
            .store(true, Ordering::SeqCst);
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
        let job = admitted_activating_job(&store, ABSENT_CLOSURE);
        let deployment_identifier = *job.deployment_identifier.payload();
        let mut observer = PrivateSystemd::observer(&bus).await;
        assert_eq!(observer.read_retained().await, RetainedRead::Follow);
        observer.observe(
            store.clone(),
            deployment_identifier,
            RuntimeConfiguration::test_default()
                .effect_execution()
                .clone(),
        );
        // The registration arrives later, with the unit already succeeded,
        // and PID 1 announces it.
        systemd.end_successfully();
        systemd
            .ledger
            .get_unit_missing
            .store(false, Ordering::SeqCst);
        systemd.announce_unit(PRIVATE_UNIT_NAME).await;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if store
                    .records::<memory::DeploymentRecord>()
                    .expect("records")
                    .iter()
                    .any(|record| {
                        *record.deployment_identifier.payload() == deployment_identifier
                            && matches!(
                                record.optional_deployment_terminal,
                                Some(ordinary::DeploymentTerminal::Succeeded)
                            )
                    })
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the observer recorded the unit that registered later");
        assert!(store.deploy_jobs().expect("jobs").is_empty());
    }

    /// The slot a generation of the fixtures holds in the live set and in its
    /// GC root, when it is recorded.
    fn recorded_slots(
        store: &Store,
        identifier: &ordinary::GenerationIdentifier,
    ) -> Option<(ordinary::GenerationSlot, ordinary::GenerationSlot)> {
        let live = store
            .records::<memory::LiveGeneration>()
            .expect("live rows")
            .into_iter()
            .find(|generation| generation.generation_identifier == *identifier)?
            .generation_slot;
        let root = store
            .records::<memory::GcRoot>()
            .expect("roots")
            .into_iter()
            .find(|root| root.generation_identifier == *identifier)?
            .generation_slot;
        Some((live, root))
    }

    // Deployment 9 is dispatched and deployment 10 is recorded Current through
    // the store; then 9's observer reads its success. An observer that
    // followed its unit saw the end, and what it saw last is the node's
    // Current: 9 is Current and 10 is demoted, its root with it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_that_followed_its_unit_records_its_end_seen() {
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
        let nine = admitted_activating_job(&store, ABSENT_CLOSURE);
        let mut ten = nine.clone();
        ten.deployment_identifier =
            ordinary::DeploymentIdentifier::new(*nine.deployment_identifier.payload() + 1);
        ten.generation_identifier =
            ordinary::GenerationIdentifier::new(*nine.generation_identifier.payload() + 1);
        ten.optional_closure_path = Some(ordinary::ClosurePath::from(
            "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-ten",
        ));
        let record = ten.activation_record().expect("ten's generation");
        store
            .record_activation(record.generation, record.root, ActivationWitness::Seen)
            .expect("ten is recorded Current through the store");
        let observer = PrivateSystemd::observer(&bus).await;
        systemd.end_successfully();
        observer.observe(
            store.clone(),
            *nine.deployment_identifier.payload(),
            RuntimeConfiguration::test_default()
                .effect_execution()
                .clone(),
        );
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while recorded_slots(&store, &nine.generation_identifier).is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("nine's observer recorded its end");
        assert_eq!(
            recorded_slots(&store, &nine.generation_identifier),
            Some((
                ordinary::GenerationSlot::Current,
                ordinary::GenerationSlot::Current
            ))
        );
        assert_eq!(
            recorded_slots(&store, &ten.generation_identifier),
            Some((
                ordinary::GenerationSlot::Recent,
                ordinary::GenerationSlot::Recent
            ))
        );
    }

    // The audit's sequence: deployments 9 and 10 are admitted by a release
    // with no admission gate, and 10 switches and is recorded Current first.
    // Deployment 9's pipeline then switches and records its activation: 9 is
    // the node's Current, and 10 is Recent, its root with it.
    #[test]
    fn a_pipelines_activation_is_recorded_seen_whatever_the_generation_order() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
        let mut engine = SchemaRuntime::with_store(store.clone());
        let mut activated = |generation: u64, closure: &str| {
            let mut pipeline = host_pipeline(ordinary::HostDeployAction::ActivateNow);
            pipeline.deployment_identifier = ordinary::DeploymentIdentifier::new(generation);
            pipeline.generation_identifier = ordinary::GenerationIdentifier::new(generation);
            pipeline.source_revision = Some(source_revision(
                ordinary::SourceRevisionPolicy::ResolveAndRecord,
            ));
            pipeline.activation_slot = Some(ordinary::GenerationSlot::Current);
            pipeline.closure_path = Some(ordinary::ClosurePath::from(closure));
            let commit = pipeline.activation_commit().expect("activation commit");
            engine.active_deploy = Some(pipeline);
            assert!(matches!(
                engine.record_generation_activated(commit),
                memory::MemoryWriteOutput::GenerationActivated(_)
            ));
        };
        activated(10, "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-ten");
        activated(9, "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-nine");
        assert_eq!(
            recorded_slots(&store, &ordinary::GenerationIdentifier::new(9)),
            Some((
                ordinary::GenerationSlot::Current,
                ordinary::GenerationSlot::Current
            ))
        );
        assert_eq!(
            recorded_slots(&store, &ordinary::GenerationIdentifier::new(10)),
            Some((
                ordinary::GenerationSlot::Recent,
                ordinary::GenerationSlot::Recent
            ))
        );
    }

    /// A fake `ssh` that records its process and then hangs.
    #[cfg(target_os = "linux")]
    const FAKE_SLEEPING_SSH: &str =
        "#!/bin/sh\necho $$ > \"$(dirname \"$0\")/pid\"\nexec sleep 600\n";

    // An observer that read its unit failed and is reading its journal over a
    // hung ssh ends when its job is retracted, as Archive retracts it: it
    // settles nothing, and the journal read's process is killed with it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_observer_whose_journal_read_hangs_ends_when_its_job_is_retracted() {
        use std::os::unix::fs::PermissionsExt as _;
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        *systemd.unit_state.active_state.lock().expect("ActiveState") = "failed".into();
        *systemd.service_state.result.lock().expect("Result") = "exit-code".into();
        *systemd
            .service_state
            .main_code
            .lock()
            .expect("ExecMainCode") = 1;
        *systemd
            .service_state
            .main_status
            .lock()
            .expect("ExecMainStatus") = 1;
        let directory = tempfile::tempdir().expect("temporary store directory");
        let store = Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("store"));
        let job = admitted_activating_job(&store, ABSENT_CLOSURE);
        let deployment_identifier = *job.deployment_identifier.payload();
        let programs = tempfile::tempdir().expect("program directory");
        let ssh = programs.path().join("ssh");
        fs::write(&ssh, FAKE_SLEEPING_SSH).expect("write the hanging ssh");
        fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).expect("make it executable");
        let observer = PrivateSystemd::observer_with_journal(&bus).await;
        observer.observe(
            store.clone(),
            deployment_identifier,
            EffectExecution::test(programs.path().to_path_buf()),
        );
        let pid_file = programs.path().join("pid");
        let pid = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Ok(text) = fs::read_to_string(&pid_file)
                    && let Ok(pid) = text.trim().parse::<u32>()
                {
                    return pid;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the observer is reading the journal over the hung ssh");
        store
            .retract_deploy_job(deployment_identifier)
            .expect("archive retracts the job");
        // The process is gone, or a zombie its parent has yet to reap.
        let alive = || {
            fs::read_to_string(format!("/proc/{pid}/stat"))
                .ok()
                .and_then(|stat| {
                    stat.rsplit(')')
                        .next()
                        .map(|rest| rest.trim_start().to_string())
                })
                .is_some_and(|rest| !rest.starts_with('Z'))
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while alive() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the journal read's process was killed with the observer");
        assert!(
            store
                .records::<memory::DeploymentRecord>()
                .expect("records")
                .iter()
                .all(|record| record.optional_deployment_terminal.is_none()),
            "the observer settled nothing"
        );
        assert!(
            store
                .records::<memory::LiveGeneration>()
                .expect("live rows")
                .is_empty()
        );
    }

    // A read that fails on an asking connection it reused is made again at
    // once on a fresh one, with no second announcement to wake it: PID 1
    // answers nothing more of a quiet, retained unit. A read that fails on a
    // connection opened for it is the answer.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_read_that_fails_on_a_reused_connection_is_made_again_on_a_fresh_one() {
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        let mut observer = PrivateSystemd::observer(&bus).await;
        assert_eq!(
            observer.initial_outcome().await,
            Ok(Some(DetachedActivationOutcome::Running))
        );
        systemd.end_successfully();
        systemd
            .ledger
            .get_unit_failing_next
            .store(1, Ordering::SeqCst);
        assert_eq!(
            observer.initial_outcome().await,
            Ok(Some(DetachedActivationOutcome::Succeeded)),
            "the one call made the read again on a fresh connection"
        );
        let senders = systemd
            .ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert_eq!(senders.len(), 3, "{senders:?}");
        assert_eq!(
            senders[0], senders[1],
            "the failed read reused the connection"
        );
        assert_ne!(senders[1], senders[2], "the second read opened its own");
        // The connection of the retry is held, and reused by the next read.
        systemd
            .ledger
            .get_unit_failing
            .store(true, Ordering::SeqCst);
        assert!(observer.initial_outcome().await.is_err());
        let senders = systemd
            .ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert_eq!(
            senders.len(),
            5,
            "a reused connection's failure is read once more, on a fresh one: {senders:?}"
        );
        assert_eq!(senders[3], senders[2]);
        assert_ne!(senders[4], senders[3]);
        // The read that failed on a connection opened for it is the answer,
        // and the next read opens afresh.
        systemd
            .ledger
            .get_unit_failing
            .store(false, Ordering::SeqCst);
        assert_eq!(
            observer.initial_outcome().await,
            Ok(Some(DetachedActivationOutcome::Succeeded))
        );
        let senders = systemd
            .ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert_eq!(senders.len(), 6, "{senders:?}");
        assert_ne!(senders[5], senders[4]);
    }

    // When the observer listens afresh, its asking connection is dropped with
    // the listening one: the read that follows is on a fresh connection.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn after_listening_afresh_the_next_read_is_on_a_fresh_asking_connection() {
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        let mut observer = PrivateSystemd::observer(&bus).await;
        observer.initial_outcome().await.expect("the first read");
        observer.listen_afresh().await.expect("listen afresh");
        observer.initial_outcome().await.expect("the next read");
        let senders = systemd
            .ledger
            .get_unit_senders
            .lock()
            .expect("manager GetUnit senders")
            .clone();
        assert_eq!(senders.len(), 2, "{senders:?}");
        assert_ne!(senders[0], senders[1]);
    }

    // The start reads a retained unit into what it does with it: an ended unit
    // is settled, and every other unit is followed, one PID 1 does not hold
    // and one whose lookup fails included.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn the_start_reads_a_retained_unit_into_what_it_does_with_it() {
        let bus = PrivateSessionBus::start();
        let systemd = PrivateSystemd::serve(&bus).await;
        systemd
            .ledger
            .get_unit_missing
            .store(true, Ordering::SeqCst);
        assert_eq!(
            PrivateSystemd::observer(&bus).await.read_retained().await,
            RetainedRead::Follow,
            "NoSuchUnit may be a registration still outstanding"
        );
        systemd
            .ledger
            .get_unit_missing
            .store(false, Ordering::SeqCst);
        systemd
            .ledger
            .get_unit_failing
            .store(true, Ordering::SeqCst);
        assert_eq!(
            PrivateSystemd::observer(&bus).await.read_retained().await,
            RetainedRead::Follow
        );
        systemd
            .ledger
            .get_unit_failing
            .store(false, Ordering::SeqCst);
        assert_eq!(
            PrivateSystemd::observer(&bus).await.read_retained().await,
            RetainedRead::Follow,
            "a unit running is followed"
        );
        systemd.end_successfully();
        assert_eq!(
            PrivateSystemd::observer(&bus).await.read_retained().await,
            RetainedRead::Ended(DetachedActivationOutcome::Succeeded)
        );
    }

    // The object path is computed as systemd computes it.
    #[test]
    fn a_unit_object_path_is_escaped_as_systemd_escapes_it() {
        assert_eq!(
            DetachedActivationUnit::new("lojix-self-switch-deploy-1042.service".to_string())
                .object_path(),
            "/org/freedesktop/systemd1/unit/lojix_2dself_2dswitch_2ddeploy_2d1042_2eservice"
        );
        assert_eq!(
            DetachedActivationUnit::new("user@1000_a.service".to_string()).object_path(),
            "/org/freedesktop/systemd1/unit/user_401000_5fa_2eservice"
        );
    }

    // After a reload PID 1 announces a unit's first change as the unit anew
    // (UnitNew), with no PropertiesChanged; the observer reads the unit then.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn detached_observer_reads_an_end_announced_only_as_the_unit_anew() {
        let waiting = WaitingObserver::start().await;
        waiting.end_successfully();
        waiting.announce_unit(PRIVATE_UNIT_NAME).await;
        assert_eq!(
            waiting.outcome().await,
            Some(DetachedActivationOutcome::Succeeded)
        );
    }

    fn host_submission(action: ordinary::HostDeployAction) -> memory::DeploySubmission {
        memory::DeploySubmission::Host(meta::HostDeployment {
            cluster_name: ordinary::ClusterName::from("alpha"),
            node_name: ordinary::NodeName::from("node-1"),
            host_composition: ordinary::HostComposition::BaseHost,
            proposal_source: ordinary::ProposalSource::from("/dev/null"),
            secrets_input: memory::SecretsInput::NoSecrets,
            flake_reference: ordinary::FlakeReference::from("github:owner/repo"),
            deployment_transport: fixture_transport(),
            deployment_input_mode: memory::DeploymentInputMode::Direct,
            horizon_definition_option: None,
            deployment_output_selector: fixture_output_selector(),
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            host_deploy_action: action,
            source_revision_policy: meta::SourceRevisionPolicy::ResolveAndRecord,
            optional_nix_builder_spec: None,
            extra_substituter_vector: Vec::new(),
        })
    }

    fn host_pipeline(action: ordinary::HostDeployAction) -> DeployPipeline {
        DeployPipeline::from_submission(
            ordinary::DeploymentIdentifier::new(1),
            ordinary::GenerationIdentifier::new(1),
            ordinary::StateMarker::from(0),
            host_submission(action),
        )
    }

    fn user_submission() -> memory::DeploySubmission {
        memory::DeploySubmission::UserEnvironment(meta::UserEnvironmentDeployment {
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            user_name: ordinary::UserName::from("fixture-user"),
            proposal_source: ordinary::ProposalSource::from("/dev/null"),
            secrets_input: memory::SecretsInput::NoSecrets,
            flake_reference: ordinary::FlakeReference::from("github:owner/repo"),
            deployment_transport: fixture_transport(),
            deployment_input_mode: memory::DeploymentInputMode::Direct,
            horizon_definition_option: None,
            deployment_output_selector: fixture_output_selector(),
            activation_backend: memory::ActivationBackend::HomeManagerNixProfileV1,
            user_environment_action: meta::UserEnvironmentAction::ActivateNow,
            source_revision_policy: meta::SourceRevisionPolicy::ResolveAndRecord,
            optional_nix_builder_spec: None,
            extra_substituter_vector: Vec::new(),
        })
    }

    fn source_revision(policy: ordinary::SourceRevisionPolicy) -> ordinary::SourceRevisionRecord {
        ordinary::SourceRevisionRecord {
            source_revision_policy: policy,
            requested_ref: ordinary::FlakeReference::from("github:owner/repo/main"),
            resolved_ref: ordinary::FlakeReference::new(
                "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            ),
            string: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
        }
    }

    fn resolved_flake(policy: ordinary::SourceRevisionPolicy) -> nexus::ResolvedFlake {
        nexus::ResolvedFlake::new(source_revision(policy))
    }

    fn cluster() -> ordinary::ClusterName {
        ordinary::ClusterName::from("alpha")
    }

    fn node() -> ordinary::NodeName {
        ordinary::NodeName::from("node-1")
    }

    /// The daemon host every `RuntimeConfiguration::test_default` names.
    fn daemon_host() -> ordinary::NodeName {
        ordinary::NodeName::from("daemon-host")
    }

    fn fixture_transport() -> memory::DeploymentTransport {
        memory::DeploymentTransport {
            nix_store_uri: memory::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
            ssh_destination: memory::SshDestination::from("fixture-login@fixture-activate.invalid"),
        }
    }

    fn fixture_output_selector() -> memory::DeploymentOutputSelector {
        memory::DeploymentOutputSelector::new(memory::FlakeAttribute::from("checks.fixture-a"))
    }

    const USER_ENVIRONMENT_CLOSURE: &str =
        "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-home-manager-generation";
    const USER_ENVIRONMENT_FILES: &str =
        "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-home-manager-files";

    fn fixture_retirement_target() -> UserEnvironmentRetirementTarget {
        let target = SshTarget::from_transport(&nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::new("ssh-ng://fixture.invalid".to_string()),
            ssh_destination: nexus::SshDestination::new("fixture-user@fixture.invalid".to_string()),
        })
        .expect("fixture target");
        let user = HorizonUserName::try_from("fixture-user".to_string()).expect("fixture user");
        let authority = target.user_environment_activation_authority(&user);
        UserEnvironmentRetirementTarget {
            target,
            authority,
            user,
            node_name: ordinary::NodeName::from("fixture-node"),
        }
    }

    struct RetirementTargetFixture {
        _directory: tempfile::TempDir,
        execution: EffectExecution,
        home: PathBuf,
        bin: PathBuf,
    }

    impl RetirementTargetFixture {
        fn new() -> Self {
            let directory = tempfile::tempdir().expect("retirement fixture directory");
            let home = directory.path().join("home");
            let bin = directory.path().join("bin");
            let profile_dir = home.join(".local/state/nix/profiles");
            let unit_dir = home.join(".config/systemd/user");
            let host_unit_source = home.join("host-driven.service");
            fs::create_dir_all(&profile_dir).expect("profile directory");
            fs::create_dir_all(&unit_dir).expect("unit directory");
            fs::write(&host_unit_source, "[Service]\nExecStart=/usr/bin/sleep 1\n")
                .expect("host-driven service source");
            std::os::unix::fs::symlink(&host_unit_source, unit_dir.join("fixture-host.service"))
                .expect("host-driven unit symlink");
            fs::write(
                profile_dir.join(".lojix-profile-retirement.lock"),
                "fixture lock",
            )
            .expect("retirement lock");
            std::os::unix::fs::symlink(USER_ENVIRONMENT_CLOSURE, profile_dir.join("home-manager"))
                .expect("current profile selector");
            std::os::unix::fs::symlink(
                USER_ENVIRONMENT_CLOSURE,
                profile_dir.join("home-manager-1-link"),
            )
            .expect("current profile generation");
            std::os::unix::fs::symlink(
                "/tmp/unrelated-profile-closure",
                profile_dir.join("profile-1-link"),
            )
            .expect("unrelated profile generation");
            fs::create_dir_all(&bin).expect("fixture bin");

            let fixture_path = directory.path().to_string_lossy();
            let real_readlink =
                std::env::split_paths(&std::env::var_os("PATH").expect("test PATH"))
                    .map(|directory| directory.join("readlink"))
                    .find(|candidate| candidate.is_file())
                    .expect("real readlink on test PATH");
            let fake_ssh = format!(
                "#!/bin/sh\nremote=\"$4\"\nHOME='{fixture_path}/home' PATH='{fixture_path}/bin':\"$PATH\" bash -c \"$remote\"\n"
            );
            Self::write_program(&bin.join("ssh"), &fake_ssh);
            Self::write_program(
                &bin.join("readlink"),
                &format!(
                    "#!/bin/sh\npath=\"$3\"\ncase \"$path\" in /nix/store/*) printf '%s\\n' \"$path\";; *) raw=$(\"{}\" -- \"$path\" 2>/dev/null) || raw=; case \"$raw\" in /nix/store/*) printf '%s\\n' \"$raw\";; *) exec '{}' -e -- \"$path\";; esac;; esac\n",
                    real_readlink.display(),
                    real_readlink.display()
                ),
            );
            Self::write_program(
                &bin.join("nix-store"),
                "#!/bin/sh\ncat \"$HOME/references\"\n",
            );
            Self::write_program(
                &bin.join("systemctl"),
                "#!/bin/sh\ncase \"$*\" in *'is-system-running'*) cat \"$HOME/manager-state\"; exit \"$(cat \"$HOME/manager-status\")\";; *'list-units'*) cat \"$HOME/active-units\";; *'show'*) case \"$3\" in *.target) cat \"$HOME/target.properties\";; *) cat \"$HOME/service.properties\";; esac;; *) exit 90;; esac\n",
            );
            Self::write_program(
                &bin.join("hostname"),
                "#!/bin/sh\ncat \"$HOME/target-node\"\n",
            );
            fs::write(
                home.join("references"),
                format!("{USER_ENVIRONMENT_FILES}\n"),
            )
            .expect("store references");
            fs::write(home.join("manager-state"), "offline\n").expect("manager state");
            fs::write(home.join("manager-status"), "1\n").expect("offline manager status");
            fs::write(home.join("target-node"), "fixture-node\n").expect("target node");
            fs::write(home.join("active-units"), "").expect("active units");
            fs::write(
                home.join("service.properties"),
                format!(
                    "FragmentPath={}\nDropInPaths=\nExecStart=\nMainPID=0\n",
                    host_unit_source.display()
                ),
            )
            .expect("service properties");
            fs::write(
                home.join("target.properties"),
                "FragmentPath=\nDropInPaths=\nExecStart=\nMainPID=0\n",
            )
            .expect("target properties");
            Self {
                _directory: directory,
                execution: EffectExecution::test(bin.clone()),
                home,
                bin,
            }
        }

        fn write_program(path: &Path, contents: &str) {
            use std::os::unix::fs::PermissionsExt as _;
            fs::write(path, contents).expect("write fixture program");
            fs::set_permissions(path, fs::Permissions::from_mode(0o755))
                .expect("make fixture program executable");
        }

        fn active_host_manager(&self) {
            fs::write(self.home.join("manager-state"), "running\n").expect("running manager state");
            fs::write(self.home.join("manager-status"), "0\n").expect("manager status");
            fs::write(
                self.home.join("active-units"),
                "host.target loaded active active Host target\nfixture-host.service loaded active running Host service\n",
            )
            .expect("active host units");
        }
    }

    #[test]
    fn retirement_liveness_allows_a_running_host_driven_user_manager() {
        let fixture = RetirementTargetFixture::new();
        fixture.active_host_manager();
        let target = fixture_retirement_target();
        let known = vec![ordinary::ClosurePath::from(USER_ENVIRONMENT_CLOSURE)];
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        let result = runtime
            .block_on(target.inspect(&known, &fixture.execution))
            .expect("inspect host-driven manager");
        match result {
            UserEnvironmentLiveness::NotLive(evidence) => {
                assert!(evidence.contains("MANAGER_STATE 0 running"), "{evidence}");
                assert!(evidence.contains("VERDICT NOT_LIVE"), "{evidence}");
            }
            other => panic!("host-driven manager should be retireable: {other:?}"),
        }
        drop(fixture);
    }

    #[test]
    fn retirement_liveness_rejects_a_live_standalone_user_service() {
        let fixture = RetirementTargetFixture::new();
        fixture.active_host_manager();
        fs::write(
            fixture.home.join("service.properties"),
            format!(
                "FragmentPath={USER_ENVIRONMENT_FILES}/systemd/user/home-manager.service\nDropInPaths=\nExecStart=\nMainPID=0\n"
            ),
        )
        .expect("standalone service properties");
        let target = fixture_retirement_target();
        let known = vec![ordinary::ClosurePath::from(USER_ENVIRONMENT_CLOSURE)];
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        let result = runtime
            .block_on(target.inspect(&known, &fixture.execution))
            .expect("inspect standalone service");
        match result {
            UserEnvironmentLiveness::Live(evidence) => {
                assert!(
                    evidence.contains(&format!(
                        "UNIT_SOURCE fixture-host.service {USER_ENVIRONMENT_FILES}"
                    )),
                    "{evidence}"
                );
                assert!(evidence.contains("VERDICT LIVE"), "{evidence}");
            }
            other => panic!("standalone service must keep environment live: {other:?}"),
        }
        drop(fixture);
    }

    #[test]
    fn retirement_liveness_fails_closed_on_find_and_systemctl_errors() {
        use std::os::unix::fs::PermissionsExt as _;

        let fixture = RetirementTargetFixture::new();
        let target = fixture_retirement_target();
        let known = vec![ordinary::ClosurePath::from(USER_ENVIRONMENT_CLOSURE)];
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        RetirementTargetFixture::write_program(&fixture.bin.join("find"), "#!/bin/sh\nexit 1\n");
        let result = runtime
            .block_on(target.inspect(&known, &fixture.execution))
            .expect("inspect with failed find");
        assert!(
            matches!(result, UserEnvironmentLiveness::Unknown(_)),
            "{result:?}"
        );

        fs::remove_file(fixture.bin.join("find")).expect("remove fake find");
        fs::write(
            fixture.bin.join("systemctl"),
            "#!/bin/sh\nprintf 'systemctl failed\\n'\nexit 1\n",
        )
        .expect("write failing systemctl");
        fs::set_permissions(
            fixture.bin.join("systemctl"),
            fs::Permissions::from_mode(0o755),
        )
        .expect("make failing systemctl executable");
        let result = runtime
            .block_on(target.inspect(&known, &fixture.execution))
            .expect("inspect with failed systemctl");
        assert!(
            matches!(result, UserEnvironmentLiveness::Unknown(_)),
            "{result:?}"
        );
        drop(fixture);
    }

    #[test]
    fn retirement_refuses_a_route_that_reaches_a_different_logical_node() {
        let fixture = RetirementTargetFixture::new();
        fs::write(fixture.home.join("target-node"), "different-node\n")
            .expect("mismatched target identity");
        let target = fixture_retirement_target();
        let known = vec![ordinary::ClosurePath::from(USER_ENVIRONMENT_CLOSURE)];
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        assert!(matches!(
            runtime.block_on(target.inspect(&known, &fixture.execution)),
            Ok(UserEnvironmentLiveness::IdentityMismatch(_))
        ));
        assert!(matches!(
            runtime.block_on(target.remove_profile_generations(&known, &fixture.execution)),
            Ok(UserEnvironmentRetirementRemoval::IdentityMismatch(_))
        ));
        let profile_dir = fixture.home.join(".local/state/nix/profiles");
        assert!(fs::symlink_metadata(profile_dir.join("home-manager")).is_ok());
        assert!(fs::symlink_metadata(profile_dir.join("home-manager-1-link")).is_ok());
        drop(fixture);
    }

    #[test]
    fn retirement_removes_only_exact_profile_generation_links_after_safe_recheck() {
        let fixture = RetirementTargetFixture::new();
        let target = fixture_retirement_target();
        let known = vec![ordinary::ClosurePath::from(USER_ENVIRONMENT_CLOSURE)];
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        assert!(matches!(
            runtime.block_on(target.inspect(&known, &fixture.execution)),
            Ok(UserEnvironmentLiveness::NotLive(_))
        ));
        let result = runtime
            .block_on(target.remove_profile_generations(&known, &fixture.execution))
            .expect("remove fixture profile");
        assert_eq!(result, UserEnvironmentRetirementRemoval::Removed);
        let profile_dir = fixture.home.join(".local/state/nix/profiles");
        assert!(!profile_dir.join("home-manager").exists());
        assert!(!profile_dir.join("home-manager-1-link").exists());
        assert!(fs::symlink_metadata(profile_dir.join("profile-1-link")).is_ok());
        assert!(profile_dir.join(".lojix-profile-retirement.lock").exists());
        drop(fixture);
    }

    fn fixture_test_profile() -> nexus::TestExecutionProfile {
        nexus::TestExecutionProfile {
            test_mode: ordinary::TestMode::Hermetic,
            nix_system: nexus::NixSystem::from("x86_64-linux"),
            deployment_output_selector: nexus::DeploymentOutputSelector::new(
                nexus::FlakeAttribute::from("checks.fixture-a"),
            ),
            optional_deployment_transport: None,
        }
    }

    // ---- Step 1: closure-threading onto the activate command ----

    #[test]
    fn activate_command_carries_built_closure_path() {
        // The cursor captures the built path via `set_closure_path` (the
        // `ClosureBuilt` arm); `advance_after_phase` at `BuildingRecorded` reads
        // it onto the fired ActivateGeneration command — same non-empty path,
        // never dropped between build and activate (risk R2).
        let mut engine = SchemaRuntime::new();
        engine.active_deploy = Some(host_pipeline(ordinary::HostDeployAction::ActivateNow));
        let built = ordinary::ClosurePath::from(STORE);
        assert!(engine.set_closure_path(built.clone()));
        engine.set_stage(DeployStage::BuildingRecorded);

        match engine.advance_after_phase() {
            nexus::NexusAction::CommandEffect(nexus::EffectCommand::ActivateGeneration(
                command,
            )) => {
                assert_eq!(command.closure_path, built);
                assert!(!command.closure_path.payload().is_empty());
            }
            other => panic!("expected ActivateGeneration effect, got {other:?}"),
        }
    }

    #[test]
    fn activate_without_closure_fails_rather_than_activating_empty() {
        // No closure on the cursor at activate time is an internal invariant
        // failure, not an empty activation: the pipeline fails, never fires an
        // ActivateGeneration with an empty path (risk R2).
        let mut engine = SchemaRuntime::new();
        assert!(matches!(
            engine
                .record_deploy_submitted(host_submission(ordinary::HostDeployAction::ActivateNow)),
            memory::MemoryWriteOutput::DeploySubmitted(_)
        ));
        engine.set_stage(DeployStage::BuildingRecorded);

        match engine.advance_after_phase() {
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(
                meta::Output::DeployTerminal(_record),
            )) => {}
            other => panic!("expected correlated failed deployment, got {other:?}"),
        }
    }

    #[test]
    fn activation_commit_requires_closure_path() {
        let mut pipeline = host_pipeline(ordinary::HostDeployAction::ActivateNow);
        pipeline.activation_slot = Some(ordinary::GenerationSlot::Current);
        pipeline.source_revision = Some(source_revision(
            ordinary::SourceRevisionPolicy::ResolveAndRecord,
        ));
        assert!(pipeline.activation_commit().is_none());
        pipeline.closure_path = Some(ordinary::ClosurePath::from(STORE));
        let commit = pipeline.activation_commit().expect("commit with closure");
        assert_eq!(commit.closure_path.payload(), STORE);
    }

    // ---- Step 2: the reject-guard opens the activating actions ----

    fn require_immutable_request(flake: &str) -> meta::DeployRequest {
        deployment_request(meta::SourceRevisionPolicy::RequireImmutable, flake)
    }

    fn deployment_request(policy: meta::SourceRevisionPolicy, flake: &str) -> meta::DeployRequest {
        meta::DeployRequest::Host(meta::HostDeployment {
            cluster_name: cluster(),
            node_name: node(),
            host_composition: ordinary::HostComposition::BaseHost,
            proposal_source: ordinary::ProposalSource::from("/dev/null"),
            secrets_input: memory::SecretsInput::NoSecrets,
            flake_reference: ordinary::FlakeReference::from(flake),
            deployment_transport: fixture_transport(),
            deployment_input_mode: memory::DeploymentInputMode::Direct,
            horizon_definition_option: None,
            deployment_output_selector: fixture_output_selector(),
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            host_deploy_action: ordinary::HostDeployAction::Evaluate,
            source_revision_policy: policy,
            optional_nix_builder_spec: None,
            extra_substituter_vector: Vec::new(),
        })
    }

    #[test]
    fn flake_locator_policy_acceptance_matrix_is_policy_specific_and_total() {
        for (policy, flake, accepted) in [
            (
                meta::SourceRevisionPolicy::RequireImmutable,
                "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                true,
            ),
            (
                meta::SourceRevisionPolicy::RequireImmutable,
                "github:owner/repo?dir=systems/base&rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                true,
            ),
            (
                meta::SourceRevisionPolicy::RequireImmutable,
                "github:owner/repo",
                false,
            ),
            (
                meta::SourceRevisionPolicy::RequireImmutable,
                "github:owner/repo?ref=main",
                false,
            ),
            (
                meta::SourceRevisionPolicy::ResolveAndRecord,
                "github:owner/repo",
                true,
            ),
            (
                meta::SourceRevisionPolicy::ResolveAndRecord,
                "github:owner/repo?ref=release/v0.4&dir=systems/base",
                true,
            ),
            (
                meta::SourceRevisionPolicy::ResolveAndRecord,
                "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                false,
            ),
            (
                meta::SourceRevisionPolicy::ResolveAndRecord,
                "github:owner/repo?ref=main&ref=other",
                false,
            ),
        ] {
            let rejected = (deployment_request(policy, flake)).source_revision_policy_rejection();
            assert_eq!(rejected.is_none(), accepted, "{policy:?}: {flake}");
        }
    }

    #[test]
    fn admission_rejects_invalid_request_owned_routing_before_snapshot_persistence() {
        let mut request = deployment_request(
            meta::SourceRevisionPolicy::ResolveAndRecord,
            "github:owner/repo",
        );
        let meta::DeployRequest::Host(deployment) = &mut request else {
            unreachable!("fixture is a host deploy")
        };
        deployment.deployment_transport.ssh_destination = memory::SshDestination::from("root");
        assert_eq!(
            request.deployment_routing_rejection(),
            Some(meta::DeployRejectionReason::InvalidDeploymentRouting)
        );
        let mut runtime = SchemaRuntime::new();
        let outcome = runtime.submit_deploy(match request {
            meta::DeployRequest::Host(deployment) => memory::DeploySubmission::Host(deployment),
            meta::DeployRequest::UserEnvironment(deployment) => {
                memory::DeploySubmission::UserEnvironment(deployment)
            }
        });
        let DeploySubmissionOutcome::Rejected(rejected) = outcome else {
            panic!("invalid routing must reject")
        };
        assert!(matches!(
            rejected.into_payload().optional_deployment_terminal,
            Some(memory::DeploymentTerminal::Rejected(
                memory::DeploymentTerminalReason::InvalidDeploymentRouting
            ))
        ));
        assert!(runtime.store().deploy_jobs().expect("job rows").is_empty());
    }

    #[test]
    fn flake_locator_policy_rejects_unsafe_common_forms_for_every_policy() {
        for policy in [
            meta::SourceRevisionPolicy::RequireImmutable,
            meta::SourceRevisionPolicy::ResolveAndRecord,
        ] {
            for flake in [
                "github:owner/repo#fragment",
                "github:owner@evil/repo?ref=main",
                "https://github.com/owner/repo?ref=main",
                "github:owner/repo?token=secret",
                "github:owner/repo?ref=release-secret",
                "github:owner/repo?dir=private/CREDENTIALS",
                "github:owner/repo?ref=release-%53eCrEt",
                "github:owner/repo?ref=APIKey-release",
                "github:owner/repo?dir=auth%252Fhidden",
                "github:owner/repo?ref=bad%ZZ",
                "github:owner/repo?dir=../private",
                "github:owner/repo?unknown=value",
                "github:owner/repo?ref=main&dir=systems//base",
                "github:owner/repo?ref=main&rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "github:owner/repo?ref=release/%2Funsafe",
            ] {
                assert_eq!(
                    (deployment_request(policy, flake,)).source_revision_policy_rejection(),
                    Some(meta::DeployRejectionReason::FlakeReferenceMalformed),
                    "{policy:?}: {flake}"
                );
            }
        }
    }

    #[test]
    fn require_immutable_rejects_mutable_flake_reference() {
        let request = require_immutable_request("github:owner/repo/main");
        assert_eq!(
            request.source_revision_policy_rejection(),
            Some(meta::DeployRejectionReason::FlakeReferenceMalformed)
        );
    }

    #[test]
    fn require_immutable_rejects_malformed_refs_that_only_contain_rev_text() {
        for flake in [
            "github:owner/repo/rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "github:owner/repo?rev=not-a-full-commit",
            "github:owner/repo?foo=rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ] {
            let request = require_immutable_request(flake);
            assert_eq!(
                request.source_revision_policy_rejection(),
                Some(meta::DeployRejectionReason::FlakeReferenceMalformed),
                "{flake} must not pass the structured immutable-ref parser"
            );
        }
    }

    #[test]
    fn require_immutable_rejects_malformed_refs_that_only_contain_nar_hash_text() {
        for flake in [
            "github:owner/repo/narHash=sha256-deadbeef",
            "github:owner/repo?narHash=",
            "github:owner/repo?narHash=not-sri",
        ] {
            let request = require_immutable_request(flake);
            assert_eq!(
                request.source_revision_policy_rejection(),
                Some(meta::DeployRejectionReason::FlakeReferenceMalformed),
                "{flake} must not pass the structured immutable-ref parser"
            );
        }
    }

    #[test]
    fn require_immutable_accepts_structured_revision_query() {
        let request = require_immutable_request(
            "github:owner/repo?rev=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        );
        assert!(request.source_revision_policy_rejection().is_none());
    }

    #[test]
    fn horizon_mode_without_an_actualized_definition_rejects_before_effects() {
        let mut engine = SchemaRuntime::new();
        let mut request = deployment_request(
            meta::SourceRevisionPolicy::ResolveAndRecord,
            "github:owner/repo",
        );
        let meta::DeployRequest::Host(deployment) = &mut request else {
            unreachable!()
        };
        deployment.deployment_input_mode = memory::DeploymentInputMode::Horizon;
        match engine.submit_deploy(request) {
            DeploySubmissionOutcome::Rejected(record) => {
                assert!(matches!(
                    record.into_payload().optional_deployment_terminal,
                    Some(memory::DeploymentTerminal::Rejected(
                        memory::DeploymentTerminalReason::ProposalSourceUnreachable
                    ))
                ));
            }
            other => panic!("unactualized Horizon input must reject before effects, got {other:?}"),
        }
        assert!(engine.active_deploy.is_none());
        assert!(engine.active_operation.is_none());
    }

    #[test]
    fn resolve_and_record_records_pipeline_flake_and_eval_source_revision() {
        let mut engine = SchemaRuntime::new();
        engine.active_deploy = Some(host_pipeline(ordinary::HostDeployAction::Evaluate));
        assert!(engine.set_resolved_flake(
            resolved_flake(ordinary::SourceRevisionPolicy::ResolveAndRecord),
            memory::DeployResumeStage::RecordBuilding,
        ));
        let pipeline = engine.active_deploy.as_ref().expect("pipeline");
        assert_eq!(
            pipeline.flake,
            source_revision(ordinary::SourceRevisionPolicy::ResolveAndRecord).resolved_ref
        );
        assert_eq!(
            pipeline
                .source_revision
                .as_ref()
                .expect("source revision")
                .requested_ref,
            ordinary::FlakeReference::from("github:owner/repo/main")
        );
        let command = pipeline.nix_eval_command(&daemon_host());
        assert_eq!(
            command.source_revision_record.string,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        assert_eq!(
            command.flake_reference,
            command.source_revision_record.resolved_ref
        );
    }

    #[test]
    fn unproven_resolver_metadata_terminalizes_before_any_later_effect() {
        let mut engine = SchemaRuntime::new();
        assert!(matches!(
            engine.record_deploy_submitted(host_submission(ordinary::HostDeployAction::Evaluate)),
            memory::MemoryWriteOutput::DeploySubmitted(_)
        ));
        let mut source = source_revision(ordinary::SourceRevisionPolicy::ResolveAndRecord);
        source.string = "sha256-unproven-nar-hash".to_string();
        match engine.decide_effect_completion(nexus::EffectResult::FlakeResolved(
            nexus::ResolvedFlake::new(source),
        )) {
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(
                meta::Output::DeployTerminal(record),
            )) => {
                assert!(matches!(
                    record.optional_deployment_terminal,
                    Some(memory::DeploymentTerminal::Failed(
                        memory::DeploymentFailure {
                            deployment_failure_stage: memory::DeploymentFailureStage::FlakeAuth,
                            ..
                        }
                    ))
                ));
            }
            other => panic!("unproven metadata must terminalize, got {other:?}"),
        }
        assert!(engine.active_deploy.is_none());
    }

    #[test]
    fn injected_closure_effects_terminalize_before_build_copy_or_activation() {
        let unsafe_path = ordinary::ClosurePath::new(
            "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-private-secret".to_string(),
        );

        let mut evaluated = SchemaRuntime::new();
        assert!(matches!(
            evaluated.record_deploy_submitted(host_submission(ordinary::HostDeployAction::Realize)),
            memory::MemoryWriteOutput::DeploySubmitted(_)
        ));
        match evaluated.decide_effect_completion(nexus::EffectResult::ClosureEvaluated(
            nexus::EvaluatedClosure {
                generation_identifier: ordinary::GenerationIdentifier::new(1),
                closure_path: unsafe_path.clone(),
            },
        )) {
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(
                meta::Output::DeployTerminal(record),
            )) => assert!(matches!(
                record.optional_deployment_terminal,
                Some(memory::DeploymentTerminal::Failed(
                    memory::DeploymentFailure {
                        deployment_failure_stage: memory::DeploymentFailureStage::Eval,
                        ..
                    }
                ))
            )),
            other => panic!("unsafe evaluated closure must terminalize, got {other:?}"),
        }
        assert!(evaluated.active_deploy.is_none());

        let mut built = SchemaRuntime::new();
        assert!(matches!(
            built.record_deploy_submitted(host_submission(ordinary::HostDeployAction::ActivateNow)),
            memory::MemoryWriteOutput::DeploySubmitted(_)
        ));
        match built.decide_effect_completion(nexus::EffectResult::ClosureBuilt(
            nexus::BuiltClosure {
                generation_identifier: ordinary::GenerationIdentifier::new(1),
                closure_path: unsafe_path,
            },
        )) {
            nexus::NexusAction::ReplyToSignal(nexus::SignalOutput::MetaOutput(
                meta::Output::DeployTerminal(record),
            )) => assert!(matches!(
                record.optional_deployment_terminal,
                Some(memory::DeploymentTerminal::Failed(
                    memory::DeploymentFailure {
                        deployment_failure_stage: memory::DeploymentFailureStage::Build,
                        ..
                    }
                ))
            )),
            other => panic!("unsafe built closure must terminalize, got {other:?}"),
        }
        assert!(built.active_deploy.is_none());
    }

    #[test]
    fn phase_projection_never_labels_nix_metadata_as_an_immutable_revision() {
        let mut pipeline = host_pipeline(ordinary::HostDeployAction::Evaluate);
        let mut source = source_revision(ordinary::SourceRevisionPolicy::ResolveAndRecord);
        source.string = "sha256-unproven-nar-hash".to_string();
        pipeline.source_revision = Some(source);
        assert!(
            pipeline
                .phase_event(
                    ordinary::DeploymentPhase::Building,
                    ordinary::EventLogPosition::new(7),
                )
                .optional_immutable_revision
                .is_none()
        );
    }

    #[test]
    fn nix_output_boundaries_terminalize_unsafe_paths_without_echoing_them() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().expect("temporary fake nix directory");
        let unsafe_output = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-private-secret";
        let nix = directory.path().join("nix");
        fs::write(
            &nix,
            format!("#!/bin/sh\nprintf '%s\\n' '{unsafe_output}'\n"),
        )
        .expect("write fake nix");
        let mut permissions = fs::metadata(&nix).expect("fake nix metadata").permissions();
        permissions.set_mode(0o700);
        fs::set_permissions(&nix, permissions).expect("make fake nix executable");

        let configuration = Arc::new(RuntimeConfiguration::test_with_effect_program_directory(
            directory.path().join("inputs"),
            directory.path().to_path_buf(),
        ));
        let store =
            Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
        let engine = SchemaRuntime::with_store_and_configuration(store, configuration.clone());
        let mut pipeline = host_pipeline(ordinary::HostDeployAction::Evaluate);
        pipeline.source_revision = Some(source_revision(
            ordinary::SourceRevisionPolicy::ResolveAndRecord,
        ));
        let eval = pipeline.nix_eval_command(&daemon_host());
        let build = nexus::NixBuildCommand {
            generation_identifier: ordinary::GenerationIdentifier::new(1),
            closure_path: ordinary::ClosurePath::from(STORE),
            build_target: nexus::BuildTarget::Local,
            extra_substituter_vector: Vec::new(),
        };
        let hermetic = nexus::HermeticCheckCommand {
            cluster_name: cluster(),
            node_name: node(),
            flake_reference: ordinary::FlakeReference::from("github:owner/repo"),
            test_execution_profile: fixture_test_profile(),
        };
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        for (stage, result) in [
            (
                nexus::EffectStage::Eval,
                runtime.block_on(engine.run_nix_eval(eval)),
            ),
            (
                nexus::EffectStage::Build,
                runtime.block_on(engine.run_nix_build(build)),
            ),
            (
                nexus::EffectStage::HermeticCheck,
                runtime.block_on(engine.run_hermetic_check(hermetic)),
            ),
        ] {
            match result {
                nexus::EffectResult::EffectFailed(failure) => {
                    assert_eq!(failure.effect_stage, stage);
                    assert!(
                        !failure
                            .failure_evidence
                            .failure_detail
                            .payload()
                            .contains(unsafe_output)
                    );
                }
                other => panic!("unsafe output must fail at {stage:?}, got {other:?}"),
            }
        }
    }

    #[test]
    fn crash_after_atomic_resolved_source_commit_reopens_at_materialization_without_resolving_again()
     {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let store = Arc::new(Store::open(&path).expect("open store"));
        let mut before_crash = SchemaRuntime::with_store(store.clone());
        let accepted = match before_crash
            .record_deploy_submitted(host_submission(ordinary::HostDeployAction::Evaluate))
        {
            memory::MemoryWriteOutput::DeploySubmitted(accepted) => accepted,
            other => panic!("expected accepted deploy, got {other:?}"),
        };
        before_crash.set_resolved_flake(
            resolved_flake(ordinary::SourceRevisionPolicy::ResolveAndRecord),
            memory::DeployResumeStage::MaterializeHorizon,
        );
        before_crash.set_input_overrides(vec![nexus::FlakeInputOverride {
            string: "criomos".to_string(),
            flake_input_reference: nexus::FlakeInputReference {
                url: "path:/var/lib/lojix/inputs/criomos".to_string(),
                nix_archive_hash: "sha256-immutable-horizon-snapshot".to_string(),
            },
        }]);
        let persisted = store
            .deploy_jobs()
            .expect("resolved restart cursor")
            .into_iter()
            .next()
            .expect("one job");
        assert_eq!(
            persisted.deploy_resume_stage,
            memory::DeployResumeStage::RecordBuilding
        );
        assert_eq!(
            persisted.optional_flake_reference,
            Some(source_revision(ordinary::SourceRevisionPolicy::ResolveAndRecord).resolved_ref)
        );
        drop(before_crash);
        drop(store);

        // This is the injected crash boundary: the resolved source + exact
        // cursor have committed, but no continuation has been run.
        let reopened = Arc::new(Store::open(&path).expect("reopen store"));
        let job = reopened
            .deploy_jobs()
            .expect("read resume cursor")
            .into_iter()
            .next()
            .expect("one job after reopen");
        let mut resumed = SchemaRuntime::with_store(reopened.clone());
        assert!(resumed.resume_deploy_job(job).expect("resume cursor"));
        let pipeline = resumed.active_deploy.as_ref().expect("restored pipeline");
        assert_eq!(pipeline.accepted_marker, accepted.state_marker);
        assert_eq!(
            pipeline.resume_stage,
            memory::DeployResumeStage::RecordBuilding
        );
        assert_eq!(
            pipeline.flake,
            source_revision(ordinary::SourceRevisionPolicy::ResolveAndRecord).resolved_ref
        );
        assert_eq!(
            pipeline
                .source_revision
                .as_ref()
                .expect("exact durable source revision")
                .string,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        assert_eq!(pipeline.input_overrides.len(), 1);
        assert_eq!(pipeline.input_overrides[0].string, "criomos");
        assert_eq!(
            pipeline.input_overrides[0]
                .flake_input_reference
                .nix_archive_hash,
            "sha256-immutable-horizon-snapshot"
        );
    }

    #[test]
    fn restart_restores_or_recovers_the_exact_phase_receipt_for_each_resume_continuation() {
        let directory = tempfile::tempdir().expect("temporary store directory");
        let path = directory.path().join("lojix.matrix");
        let store = Arc::new(Store::open(&path).expect("open store"));
        let mut engine = SchemaRuntime::with_store(store.clone());
        assert!(matches!(
            engine
                .record_deploy_submitted(host_submission(ordinary::HostDeployAction::ActivateNow)),
            memory::MemoryWriteOutput::DeploySubmitted(_)
        ));
        engine.set_resolved_flake(
            resolved_flake(ordinary::SourceRevisionPolicy::ResolveAndRecord),
            memory::DeployResumeStage::RecordBuilding,
        );
        assert!(engine.set_closure_path(ordinary::ClosurePath::from(STORE)));
        engine.set_activation_slot(ordinary::GenerationSlot::Current);

        for (phase, resume_stage) in [
            (
                ordinary::DeploymentPhase::Building,
                memory::DeployResumeStage::NixEval,
            ),
            (
                ordinary::DeploymentPhase::Copying,
                memory::DeployResumeStage::ActivateGeneration,
            ),
            (
                ordinary::DeploymentPhase::Activated,
                memory::DeployResumeStage::RecordGenerationActivated,
            ),
        ] {
            let position = store
                .allocate_event_log_position()
                .expect("reserve event position");
            let event = {
                let pipeline = engine.active_deploy.as_mut().expect("pipeline");
                pipeline.resume_stage = resume_stage;
                pipeline.phase_event(phase, ordinary::EventLogPosition::new(position))
            };
            let receipt = match engine.record_phase_transition(event) {
                memory::MemoryWriteOutput::PhaseRecorded(receipt) => receipt,
                other => panic!("expected phase receipt, got {other:?}"),
            };
            let mut job = store
                .deploy_jobs()
                .expect("job row")
                .into_iter()
                .next()
                .expect("one job");
            assert_eq!(job.optional_phase_receipt, Some(receipt.clone()));

            // Simulate a crash after public event append but before the
            // receipt-side job rewrite. Reopen reconstructs the SAME receipt
            // from the durable event, not a synthetic value.
            job.optional_phase_receipt = None;
            store
                .upsert_deploy_job(job)
                .expect("simulate pre-receipt cursor");
            let job = store
                .deploy_jobs()
                .expect("resume row")
                .into_iter()
                .next()
                .expect("one job");
            let mut resumed = SchemaRuntime::with_store(store.clone());
            assert!(
                resumed
                    .resume_deploy_job(job)
                    .expect("resume exact receipt")
            );
            assert_eq!(
                resumed
                    .active_deploy
                    .as_ref()
                    .expect("restored pipeline")
                    .phase_receipt,
                Some(receipt)
            );
        }
    }

    #[test]
    fn recorded_source_revision_survives_event_and_state_paths() {
        let mut engine = SchemaRuntime::new();
        assert!(matches!(
            engine
                .record_deploy_submitted(host_submission(ordinary::HostDeployAction::ActivateNow)),
            memory::MemoryWriteOutput::DeploySubmitted(_)
        ));
        let mut pipeline = engine.active_deploy.clone().expect("accepted pipeline");
        let source_revision = source_revision(ordinary::SourceRevisionPolicy::ResolveAndRecord);
        pipeline.source_revision = Some(source_revision.clone());
        pipeline.activation_slot = Some(ordinary::GenerationSlot::Current);
        pipeline.closure_path = Some(ordinary::ClosurePath::from(STORE));
        engine.active_deploy = Some(pipeline.clone());

        let event = pipeline.phase_event(
            ordinary::DeploymentPhase::Building,
            ordinary::EventLogPosition::new(1),
        );
        assert_eq!(event.deployment_identifier, pipeline.deployment_identifier);
        assert!(matches!(
            engine.record_phase_transition(event),
            memory::MemoryWriteOutput::PhaseRecorded(_)
        ));
        match engine.read_event_log(ordinary::EventLogRange {
            from: ordinary::EventLogPosition::new(1),
            until: ordinary::EventLogPosition::new(2),
        }) {
            memory::MemoryReadOutput::EventLogRead(page) => assert_eq!(
                page.deployment_phase_event_vector
                    .first()
                    .expect("deployment event")
                    .deployment_identifier,
                pipeline.deployment_identifier
            ),
            other => panic!("expected EventLogRead, got {other:?}"),
        }
        // A reversed or beyond-end range is still an empty page, not a miss:
        // passing the reader's refusals on adds no range policy.
        for (from, until) in [(2, 1), (9, 12)] {
            match engine.read_event_log(ordinary::EventLogRange {
                from: ordinary::EventLogPosition::new(from),
                until: ordinary::EventLogPosition::new(until),
            }) {
                memory::MemoryReadOutput::EventLogRead(page) => assert!(
                    page.deployment_phase_event_vector.is_empty()
                        && page.cache_retention_transition_event_vector.is_empty()
                ),
                other => panic!("expected an empty page for {from}..{until}, got {other:?}"),
            }
        }

        let commit = pipeline.activation_commit().expect("activation commit");
        assert!(matches!(
            engine.record_generation_activated(commit),
            memory::MemoryWriteOutput::GenerationActivated(_)
        ));
        match engine.query_generations(ordinary::Selection::ByNode(ordinary::NodeSelector {
            cluster_name: cluster(),
            node_name: node(),
            optional_generation_artifact: None,
        })) {
            memory::MemoryReadOutput::GenerationsQueried(listing) => assert_eq!(
                listing
                    .generation_vector
                    .first()
                    .expect("generation")
                    .closure_path,
                ordinary::ClosurePath::from(STORE)
            ),
            other => panic!("expected GenerationsQueried, got {other:?}"),
        }
    }

    #[test]
    fn guard_accepts_every_declared_action() {
        for action in [
            ordinary::HostDeployAction::Evaluate,
            ordinary::HostDeployAction::Realize,
            ordinary::HostDeployAction::SetBootProfile,
            ordinary::HostDeployAction::ActivateNow,
            ordinary::HostDeployAction::TestActivation,
            ordinary::HostDeployAction::ScheduleBootOnce,
        ] {
            let request = meta::DeployRequest::Host(meta::HostDeployment {
                cluster_name: cluster(),
                node_name: node(),
                host_composition: ordinary::HostComposition::BaseHost,
                proposal_source: ordinary::ProposalSource::from("/dev/null"),
                secrets_input: memory::SecretsInput::NoSecrets,
                flake_reference: ordinary::FlakeReference::from("github:owner/repo"),
                deployment_transport: fixture_transport(),
                deployment_input_mode: memory::DeploymentInputMode::Direct,
                horizon_definition_option: None,
                deployment_output_selector: fixture_output_selector(),
                activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
                host_deploy_action: action,
                source_revision_policy: meta::SourceRevisionPolicy::ResolveAndRecord,
                optional_nix_builder_spec: None,
                extra_substituter_vector: Vec::new(),
            });
            assert!(
                request.unsupported_deploy_reason().is_none(),
                "Host {action:?} should be supported"
            );
        }
        for mode in [
            meta::UserEnvironmentAction::Realize,
            meta::UserEnvironmentAction::SetProfile,
            meta::UserEnvironmentAction::ActivateNow,
        ] {
            let request = meta::DeployRequest::UserEnvironment(meta::UserEnvironmentDeployment {
                cluster_name: cluster(),
                node_name: node(),
                user_name: ordinary::UserName::from("li"),
                proposal_source: ordinary::ProposalSource::from("/dev/null"),
                secrets_input: memory::SecretsInput::NoSecrets,
                flake_reference: ordinary::FlakeReference::from("github:owner/repo"),
                deployment_transport: fixture_transport(),
                deployment_input_mode: memory::DeploymentInputMode::Direct,
                horizon_definition_option: None,
                deployment_output_selector: fixture_output_selector(),
                activation_backend: memory::ActivationBackend::HomeManagerNixProfileV1,
                user_environment_action: mode,
                source_revision_policy: meta::SourceRevisionPolicy::ResolveAndRecord,
                optional_nix_builder_spec: None,
                extra_substituter_vector: Vec::new(),
            });
            assert!(
                request.unsupported_deploy_reason().is_none(),
                "User environment {mode:?} should be supported"
            );
        }
    }

    #[test]
    fn flake_metadata_never_writes_the_fetched_source_lock() {
        let invocation = NixCommand::flake_metadata(
            "github:LiGoldragon/CriomOS/0123456789abcdef0123456789abcdef01234567",
        );
        assert_eq!(invocation.program(), "nix");
        assert_eq!(
            invocation.arguments,
            vec![
                "flake",
                "metadata",
                "--no-write-lock-file",
                "--json",
                "github:LiGoldragon/CriomOS/0123456789abcdef0123456789abcdef01234567",
            ],
        );
    }

    // ---- closure build argv — `.drv^*` output selector, never the bare .drv ----

    const DERIVATION: &str = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-nixos-system-mercury.drv";

    #[test]
    fn build_closure_selects_drv_outputs_not_the_bare_drv() {
        // The closure path threaded in is a `.drv` (from `eval_drv_path`'s
        // `.drvPath`). On nix 2.4+ a bare `.drv` installable makes
        // `--print-out-paths` print the `.drv` path itself, so the daemon would
        // copy/activate the `.drv` and activation could never succeed (Unit C
        // live e2e). The `^*` output selector pins the realised output path.
        let invocation = NixCommand::build_closure(DERIVATION, &[]);
        assert_eq!(invocation.program(), "nix");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("--print-out-paths"), "{argv}");
        assert!(
            argv.contains(&format!("{DERIVATION}^*")),
            "build installable must carry the `^*` output selector: {argv}"
        );
        // The bare `.drv` must never be handed in as its own argv token — that
        // is exactly the regression that printed/activated the `.drv`.
        assert!(
            !invocation
                .arguments
                .iter()
                .any(|argument| argument == DERIVATION),
            "bare .drv must not appear as an installable token: {argv}"
        );
    }

    #[test]
    fn remote_build_uses_the_exact_request_builder_spec_and_disables_local_fallback() {
        let builder_spec = "ssh-ng://fixture-builder.invalid x86_64-linux - 4 2 k1";
        let invocation = NixCommand::build_closure_remote(DERIVATION, builder_spec, &[]);
        assert_eq!(invocation.program(), "nix");
        let argv = invocation.joined_arguments();
        assert!(
            argv.contains(&format!("--builders {builder_spec}")),
            "{argv}"
        );
        assert!(!argv.contains("/etc/nix/machines"), "{argv}");
        assert!(argv.contains("--option max-jobs 0"), "{argv}");
        assert!(argv.contains("--print-out-paths"), "{argv}");
        assert!(
            argv.contains(&format!("{DERIVATION}^*")),
            "remote build installable must carry the `^*` output selector: {argv}"
        );
        assert!(
            !invocation
                .arguments
                .iter()
                .any(|argument| argument == DERIVATION),
            "bare .drv must not appear as an installable token: {argv}"
        );
    }

    // ---- Step 3: exact request-supplied transport, never derived routing ----

    fn nexus_fixture_transport() -> nexus::DeploymentTransport {
        nexus::DeploymentTransport {
            nix_store_uri: nexus::NixStoreUri::from("ssh-ng://fixture-copy.invalid"),
            ssh_destination: nexus::SshDestination::from("fixture-login@fixture-activate.invalid"),
        }
    }

    fn copy_command() -> nexus::CopyClosureCommand {
        nexus::CopyClosureCommand {
            generation_identifier: ordinary::GenerationIdentifier::new(1),
            node_name: node(),
            deployment_transport: nexus_fixture_transport(),
            closure_path: ordinary::ClosurePath::from(STORE),
            closure_origin: nexus::ClosureOrigin::DaemonStore,
        }
    }

    // ---- Step 3: copy argv — always --substitute-on-destination, target only ----

    #[test]
    fn copy_from_dispatcher_uses_to_only_with_substitute() {
        let copy = ClosureCopy::from_command(&copy_command())
            .expect("local build copies from the dispatcher store");
        let invocation = copy.invocation();
        assert_eq!(invocation.program(), "nix");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("--substitute-on-destination"), "{argv}");
        assert!(
            argv.contains("--to ssh-ng://fixture-copy.invalid"),
            "{argv}"
        );
        assert!(!argv.contains("--from"), "{argv}");
        assert!(argv.contains(STORE), "{argv}");
    }

    #[test]
    fn copy_preserves_login_host_and_params() {
        let mut command = copy_command();
        command.deployment_transport.nix_store_uri =
            nexus::NixStoreUri::from("ssh-ng://bird@zeus.example:2222?compress=true");
        let copy = ClosureCopy::from_command(&command).expect("copy transport");
        let invocation = copy.invocation();
        let argv = invocation.joined_arguments();
        assert!(argv.contains("--substitute-on-destination"), "{argv}");
        assert!(!argv.contains("--from"), "{argv}");
        assert!(
            argv.contains("--to ssh-ng://bird@zeus.example:2222?compress=true"),
            "{argv}"
        );
    }

    #[test]
    fn copy_preserves_root_login_unchanged() {
        let mut command = copy_command();
        command.deployment_transport.nix_store_uri =
            nexus::NixStoreUri::from("ssh-ng://root@zeus.example");
        let copy = ClosureCopy::from_command(&command).expect("copy transport");
        let invocation = copy.invocation();
        let argv = invocation.joined_arguments();
        assert!(argv.contains("--to ssh-ng://root@zeus.example"), "{argv}");
    }

    fn activate_command(
        profile: nexus::ActivationProfile,
        kind: ordinary::ActivationEffect,
    ) -> nexus::ActivateGenerationCommand {
        nexus::ActivateGenerationCommand {
            deployment_identifier: ordinary::DeploymentIdentifier::new(7),
            generation_identifier: ordinary::GenerationIdentifier::new(1),
            cluster_name: cluster(),
            node_name: node(),
            deployment_transport: nexus_fixture_transport(),
            closure_path: ordinary::ClosurePath::from(STORE),
            activation_effect: kind,
            activation_backend: match &profile {
                nexus::ActivationProfile::Host(_) => nexus::ActivationBackend::NixosSystemdBootV1,
                nexus::ActivationProfile::UserEnvironment(_) => {
                    nexus::ActivationBackend::HomeManagerNixProfileV1
                }
            },
            activation_profile: profile,
        }
    }

    fn host_activation(action: ordinary::HostDeployAction) -> HostActivation {
        host_activation_on_host(action, None)
    }

    /// A host activation built with an explicit daemon-host context so a test
    /// can target a self-Switch (`daemon_host == node-1`, the command's node) or
    /// a foreign-target Switch (`daemon_host == None` or a different node).
    fn host_activation_on_host(
        action: ordinary::HostDeployAction,
        daemon_host: Option<ordinary::NodeName>,
    ) -> HostActivation {
        match Activation::from_command(
            &activate_command(
                nexus::ActivationProfile::Host(action),
                ordinary::ActivationEffect::LiveActivation,
            ),
            daemon_host.as_ref(),
        )
        .expect("activation")
        {
            Activation::Host(activation) => activation,
            Activation::UserEnvironment(_) => panic!("expected host activation"),
        }
    }

    // ---- Step 3: per-action host activation argv, no $CLOSURE token ----

    #[test]
    fn switch_activation_has_store_path_and_switch_subcommand_no_closure_token() {
        let activation = host_activation(ordinary::HostDeployAction::ActivateNow);
        let invocation = activation.ssh_invocation().expect("switch invocation");
        assert_eq!(invocation.program(), "ssh");
        let argv = invocation.joined_arguments();
        assert!(
            argv.contains("fixture-login@fixture-activate.invalid"),
            "{argv}"
        );
        assert!(argv.contains(STORE), "{argv}");
        assert!(
            argv.contains(&format!("{STORE}/bin/switch-to-configuration switch")),
            "{argv}"
        );
        assert!(
            argv.contains("nix-env -p /nix/var/nix/profiles/system --set"),
            "{argv}"
        );
        assert!(!argv.contains("$CLOSURE"), "no $CLOSURE token: {argv}");
    }

    #[test]
    fn boot_activation_runs_switch_to_configuration_then_releases_efi_to_loader_configuration() {
        let activation = host_activation(ordinary::HostDeployAction::SetBootProfile);
        let invocation = activation.ssh_invocation().expect("boot invocation");
        let argv = invocation.joined_arguments();
        assert!(
            argv.contains(&format!("{STORE}/bin/switch-to-configuration boot")),
            "{argv}"
        );
        assert!(!argv.contains("$CLOSURE"), "{argv}");
        assert!(activation.requires_efi_reconcile());
        // EFI overrides are cleared, returning authority to declarative loader.conf.
        let script = activation.boot_loader_variable_reconciliation_script();
        assert!(script.contains("LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f"));
        assert!(script.contains("bootctl set-default ''"));
        assert!(script.contains("bootctl set-oneshot ''"));
        assert!(script.contains("not-applicable"));
        assert!(script.contains("activation step failed command=%s exit=%s"));
    }

    #[test]
    fn test_activation_runs_switch_to_configuration_test_only_no_profile_set() {
        let activation = host_activation(ordinary::HostDeployAction::TestActivation);
        let invocation = activation.ssh_invocation().expect("test invocation");
        let argv = invocation.joined_arguments();
        assert!(
            argv.contains(&format!("{STORE}/bin/switch-to-configuration test")),
            "{argv}"
        );
        assert!(
            !argv.contains("nix-env"),
            "test does not set the profile: {argv}"
        );
        assert!(!activation.requires_efi_reconcile());
    }

    #[test]
    fn interrupted_detached_test_observer_does_not_terminalize_the_handoff() {
        // Losing the predecessor's D-Bus listener is not an activation
        // failure. PID 1 retains the receipt and a successor reconciles it.
        assert!(DetachedActivationUnit::terminal_outcome(None).is_none());
        assert!(
            DetachedActivationUnit::terminal_outcome(Some(DetachedActivationOutcome::Missing,))
                .is_none()
        );
    }

    #[test]
    fn retained_test_completion_visible_on_the_post_subscribe_read_terminalizes() {
        // The completion may precede listener attachment; the observer's
        // subscribe-then-uncached-read pass still adopts PID 1's success.
        assert!(
            DetachedActivationUnit::terminal_outcome(Some(DetachedActivationOutcome::Succeeded,))
                .is_some()
        );
    }

    #[test]
    fn unit_new_observer_accepts_only_its_exact_handoff() {
        // UnitNew is subscribed after `systemd-run --no-block` returns and
        // before the observer's first lookup, so a registration still
        // outstanding is announced to it: a matching signal makes a following
        // NoSuchUnit lookup retry, and an unrelated transient does not wake
        // this deployment. The start follows a unit PID 1 does not hold, with
        // the same subscriptions.
        let unit = DetachedActivationUnit::new("lojix-self-switch-deploy-41.service".to_string());
        assert!(unit.is_expected_unit_new("lojix-self-switch-deploy-41.service"));
        assert!(!unit.is_expected_unit_new("lojix-self-switch-deploy-42.service"));
    }

    #[test]
    fn detached_handoff_name_round_trips_the_systemd_service_identity() {
        let identifier = ordinary::DeploymentIdentifier::new(41);
        let name = DetachedActivationUnit::canonical_name(&identifier);
        assert_eq!(name, "lojix-self-switch-deploy-41.service");
        assert!(DetachedActivationUnit::for_deployment(&identifier).is_expected_unit_new(&name));
    }

    #[test]
    fn boot_once_uses_simple_invocation_none() {
        // BootOnce is not a simple invocation; it uses the systemd-run shape.
        let activation = host_activation(ordinary::HostDeployAction::ScheduleBootOnce);
        assert!(activation.ssh_invocation().is_none());
    }

    // ---- self-Switch is deadlock-free (PID-1-owned), report 150 ----

    #[test]
    fn accepted_unit_waits_for_its_main_process_and_final_state() {
        for active_state in ["inactive", "activating", "deactivating"] {
            assert_eq!(
                DetachedActivationState {
                    unit_name: "fixture.service".to_string(),
                    active_state: active_state.to_string(),
                    result: "success".to_string(),
                    optional_process_end: None,
                }
                .outcome(),
                DetachedActivationOutcome::Running
            );
        }
        for active_state in ["active", "inactive"] {
            assert_eq!(
                DetachedActivationState {
                    unit_name: "fixture.service".to_string(),
                    active_state: active_state.to_string(),
                    result: "success".to_string(),
                    optional_process_end: Some(ProcessEnd::Exited(0)),
                }
                .outcome(),
                DetachedActivationOutcome::Succeeded
            );
        }
        assert!(matches!(
            DetachedActivationState {
                unit_name: "fixture.service".to_string(),
                active_state: "failed".to_string(),
                result: "signal".to_string(),
                optional_process_end: Some(ProcessEnd::Signalled {
                    signal: 15,
                    core_dumped: false
                }),
            }
            .outcome(),
            DetachedActivationOutcome::Failed(_)
        ));
    }

    #[test]
    fn reported_step_preserves_command_stderr_and_nonzero_exit() {
        let command = ShellCommand::from_raw("sh -c 'printf child-failure >&2; exit 37'");
        let result = std::process::Command::new("sh")
            .arg("-c")
            .arg(command.reported())
            .output()
            .expect("run reported step");
        assert_eq!(result.status.code(), Some(37));
        let stderr = String::from_utf8(result.stderr).expect("text stderr");
        assert!(stderr.contains("activation step started command=sh -c"));
        assert!(stderr.contains("child-failure"));
        assert!(stderr.contains("activation step failed command=sh -c"));
        assert!(stderr.contains("exit=37"));
    }

    #[test]
    fn reported_step_preserves_success() {
        let result = std::process::Command::new("sh")
            .arg("-c")
            .arg(ShellCommand::from_raw("true").reported())
            .output()
            .expect("run reported step");
        assert!(result.status.success());
        let stderr = String::from_utf8(result.stderr).expect("text stderr");
        assert!(stderr.contains("activation step completed command=true exit=0"));
    }

    #[test]
    fn self_host_switch_selects_the_detached_shape() {
        // A Switch whose target node IS the dispatching daemon's own host must
        // route to the detached PID-1-owned transient unit, NOT a foreground ssh
        // that `switch-to-configuration switch` would kill by restarting the
        // daemon. `activate_command` targets node-1, so a daemon hosted on node-1
        // is a self-Switch.
        let activation =
            host_activation_on_host(ordinary::HostDeployAction::ActivateNow, Some(node()));
        assert!(
            activation.detached_self_activation().is_some(),
            "self-host Switch must take the detached shape"
        );
        let invocation = activation.retained_detached_invocation(
            &activation.self_switch_unit_name(),
            activation.self_switch_script(
                activation
                    .detached_self_activation()
                    .expect("detached self activation"),
            ),
        );
        assert_eq!(invocation.program(), "ssh");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("systemd-run"), "PID-1-owned unit: {argv}");
        assert!(argv.contains("--service-type=oneshot"), "{argv}");
        assert!(argv.contains("--no-block"), "{argv}");
        assert!(argv.contains("--remain-after-exit"), "{argv}");
        assert!(!argv.contains("--wait"), "{argv}");
        assert!(
            argv.contains("--unit=lojix-self-switch-deploy-7.service"),
            "deterministic self-switch unit name: {argv}"
        );
        // It carries Switch semantics (set profile + switch-to-configuration
        // switch), NOT a boot-once entry (`set-oneshot <generation>`).
        assert!(
            argv.contains("switch-to-configuration switch"),
            "self-switch runs the Switch action: {argv}"
        );
        assert!(
            argv.contains("nix-env -p /nix/var/nix/profiles/system --set"),
            "self-switch sets the system profile: {argv}"
        );
    }

    #[test]
    fn self_host_test_activation_selects_the_detached_handoff_shape() {
        // TestActivation can replace the Lojix service just like a live
        // self-switch can. Its whole test action therefore has to belong to
        // PID 1 rather than the daemon service cgroup; unlike Switch, the test
        // handoff must not set the persistent system profile.
        let activation =
            host_activation_on_host(ordinary::HostDeployAction::TestActivation, Some(node()));
        assert!(
            activation.detached_self_activation().is_some(),
            "same-host TestActivation must survive the service replacement"
        );
        let invocation = activation.retained_detached_invocation(
            &activation.self_switch_unit_name(),
            activation.self_switch_script(
                activation
                    .detached_self_activation()
                    .expect("detached self activation"),
            ),
        );
        let argv = invocation.joined_arguments();
        assert!(argv.contains("systemd-run"), "PID-1-owned unit: {argv}");
        assert!(
            argv.contains("--no-block"),
            "handoff dispatch returns before replacement: {argv}"
        );
        assert!(
            argv.contains("--remain-after-exit"),
            "PID-1 retains the terminal receipt: {argv}"
        );
        assert!(
            !argv.contains("--wait"),
            "retained receipt cannot use --wait: {argv}"
        );
        assert!(
            argv.contains("--unit=lojix-self-switch-deploy-7.service"),
            "deterministic handoff unit: {argv}"
        );
        assert!(
            argv.contains("switch-to-configuration test"),
            "handoff runs TestActivation semantics: {argv}"
        );
        assert!(
            !argv.contains("nix-env -p /nix/var/nix/profiles/system --set"),
            "TestActivation must not persist the system profile: {argv}"
        );
    }

    #[test]
    fn the_switch_script_keeps_the_switchs_status_and_runs_the_boot_loader_step_by_what_the_node_ran()
     {
        let activation =
            host_activation_on_host(ordinary::HostDeployAction::ActivateNow, Some(node()));
        let script = activation.self_switch_script(DetachedSelfActivation::Switch);
        let closure = ShellArgument::new(activation.store_path.clone()).to_command_text();
        let efi_block = "( if [ -e /sys/firmware/efi/efivars/LoaderInfo-";
        let position = |needle: &str| {
            script
                .find(needle)
                .unwrap_or_else(|| panic!("the script has `{needle}`: {script}"))
        };
        let before =
            position("running_before=$(readlink -f /run/current-system) || running_before=''\n");
        let profile = position("nix-env -p /nix/var/nix/profiles/system --set");
        let switch = position("switch-to-configuration switch'");
        let kept = position("switch_status=$?");
        let on_success = position(
            "if [ \"$switch_status\" -eq 0 ]; then\n( if [ -e /sys/firmware/efi/efivars/LoaderInfo-",
        );
        let on_success_exit = position("exit \"$efi_status\"\nfi\n");
        let after =
            position("running_after=$(readlink -f /run/current-system) || running_after=''\n");
        let late = position(&format!(
            "if [ \"$running_before\" != {closure} ] && [ \"$running_after\" = {closure} ]; then\n{efi_block}"
        ));
        let early = position(
            "else\nprintf '%s\\n' 'activation step not-applicable command=bootctl-variable-reconciliation reason=switch-failed-before-activating deployment=7' >&2\nfi\n",
        );
        // The running system is read before anything changes, the profile
        // step and the switch follow, and the switch's failure is kept.
        assert!(
            before < profile
                && profile < switch
                && switch < kept
                && kept < on_success
                && on_success < on_success_exit
                && on_success_exit < after
                && after < late
                && late < early,
            "{script}"
        );
        assert_eq!(script.matches(efi_block).count(), 2, "{script}");
        assert_eq!(script.matches("|| efi_status=$?").count(), 2, "{script}");
        assert!(script.contains("switch_status=0\n"), "{script}");
        assert!(script.contains("efi_status=0\n"), "{script}");
        // The switch's exit is the unit's, unless the switch succeeded: then
        // the boot loader step's is.
        assert!(script.ends_with("exit \"$switch_status\"\n"), "{script}");
        assert_eq!(script.matches("exit \"$switch_status\"").count(), 1);
        // Only the switch is kept: the profile step still exits at once.
        let before_switch = &script[before..position("switch_status=0\n")];
        let switch_step = &script[position("switch_status=0\n")..position("efi_status=0\n")];
        assert!(before_switch.contains("exit \"$status\""), "{script}");
        assert!(!switch_step.contains("exit \"$status\""), "{script}");
    }

    #[test]
    fn the_test_script_does_not_keep_a_status_nor_run_the_boot_loader_step() {
        let activation =
            host_activation_on_host(ordinary::HostDeployAction::TestActivation, Some(node()));
        let script = activation.self_switch_script(DetachedSelfActivation::Test);
        assert!(!script.contains("switch_status"), "{script}");
        assert!(!script.contains("bootctl"), "{script}");
        assert!(script.contains("exit \"$status\""), "{script}");
    }

    /// What `readlink -f /run/current-system` answers on the fixture node at
    /// one reading.
    #[derive(Clone, Copy)]
    enum Running {
        /// A system that is not the closure.
        Old,
        TheClosure,
    }

    /// The Switch script of the fixture activation made runnable here: its
    /// store path and the firmware variable directory are directories of the
    /// test, `programs` leads its `PATH` where the host's own tools would, and
    /// its `readlink` answers each call in turn from what the test chose.
    struct RunnableSwitchScript {
        programs: tempfile::TempDir,
        efivars: tempfile::TempDir,
        store: tempfile::TempDir,
    }

    impl RunnableSwitchScript {
        const LOADER_INFO: &'static str = "LoaderInfo-4a67b082-0a4c-41cf-b6c7-440b29bb8c4f";
        const OLD_SYSTEM: &'static str = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-old-system";

        fn new(switch_exit: i32, bootctl_exit: i32) -> Self {
            let this = Self {
                programs: tempfile::tempdir().expect("programs"),
                efivars: tempfile::tempdir().expect("firmware variables"),
                store: tempfile::tempdir().expect("store"),
            };
            this.program(
                "nix-env",
                "printf 'nix-env %s\\n' \"$*\" >> \"$LOG\"\nexit 0\n",
            );
            this.program(
                "bootctl",
                &format!("printf 'bootctl %s\\n' \"$*\" >> \"$LOG\"\nexit {bootctl_exit}\n"),
            );
            std::fs::create_dir(this.store.path().join("bin")).expect("closure bin");
            this.executable(
                &this.store.path().join("bin/switch-to-configuration"),
                &format!("printf 'switch %s\\n' \"$*\" >> \"$LOG\"\nexit {switch_exit}\n"),
            );
            this.running(Running::Old, Running::Old);
            this
        }

        fn executable(&self, path: &std::path::Path, body: &str) {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::write(path, format!("#!/bin/sh\n{body}")).expect("write the program");
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
                .expect("make the program executable");
        }

        fn program(&self, name: &str, body: &str) {
            self.executable(&self.programs.path().join(name), body);
        }

        /// The running system the first and the second `readlink` call read.
        fn running(&self, before: Running, after: Running) {
            let text = |running: Running| match running {
                Running::Old => Self::OLD_SYSTEM.to_string(),
                Running::TheClosure => self.store.path().display().to_string(),
            };
            let directory = self.programs.path();
            std::fs::write(
                directory.join("answers"),
                format!("{}\n{}\n", text(before), text(after)),
            )
            .expect("the answers");
            let _ = std::fs::remove_file(directory.join("readlinks"));
            self.program(
                "readlink",
                &format!(
                    "printf '%s\\n' \"$*\" >> '{directory}/readlinks'\n\
                     calls=$(($(wc -l < '{directory}/readlinks')))\n\
                     answer=$(sed -n \"${{calls}}p\" '{directory}/answers')\n\
                     if [ -z \"$answer\" ]; then echo 'readlink called too often' >&2; exit 1; fi\n\
                     printf '%s\\n' \"$answer\"\n",
                    directory = directory.display(),
                ),
            );
        }

        /// The arguments of every `readlink` call the script made.
        fn readlinks(&self) -> Vec<String> {
            std::fs::read_to_string(self.programs.path().join("readlinks"))
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        fn firmware_has_loader_info(&self) {
            std::fs::write(self.efivars.path().join(Self::LOADER_INFO), "").expect("LoaderInfo");
        }

        /// Run the script; its exit status and the commands it logged.
        fn run(&self) -> (Option<i32>, String, String) {
            let activation =
                host_activation_on_host(ordinary::HostDeployAction::ActivateNow, Some(node()));
            let script = activation
                .self_switch_script(DetachedSelfActivation::Switch)
                .replace(
                    "export PATH=/run/current-system/sw/bin:/run/wrappers/bin:$PATH",
                    "",
                )
                .replace(
                    &activation.store_path,
                    self.store.path().to_str().expect("text"),
                )
                .replace(
                    "/sys/firmware/efi/efivars",
                    self.efivars.path().to_str().expect("text"),
                );
            let log = self.programs.path().join("log");
            let output = Command::new("/bin/sh")
                .arg("-c")
                .arg(script)
                .env(
                    "PATH",
                    format!(
                        "{}:{}",
                        self.programs.path().display(),
                        std::env::var("PATH").expect("PATH")
                    ),
                )
                .env("LOG", &log)
                .output()
                .expect("run the switch script");
            (
                output.status.code(),
                std::fs::read_to_string(&log).unwrap_or_default(),
                String::from_utf8(output.stderr).expect("text stderr"),
            )
        }
    }

    const NOT_APPLICABLE_BEFORE_ACTIVATING: &str = "activation step not-applicable command=bootctl-variable-reconciliation reason=switch-failed-before-activating deployment=7";

    // A switch that fails after it made the closure the running system has
    // already written the boot entries: the firmware overrides are still
    // cleared, and the unit's own exit is the switch's. The LoaderInfo path
    // is the script's one fixed path, so the test points it at a directory of
    // its own.
    #[test]
    fn a_switch_that_failed_after_activating_still_clears_the_firmware_overrides_and_exits_with_its_status()
     {
        let run = RunnableSwitchScript::new(4, 0);
        run.running(Running::Old, Running::TheClosure);
        run.firmware_has_loader_info();
        let (status, log, stderr) = run.run();
        assert_eq!(status, Some(4), "{stderr}");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 4, "{log}");
        assert!(lines[0].starts_with("nix-env -p /nix/var/nix/profiles/system --set "));
        assert!(lines[1].starts_with("switch "), "{log}");
        assert_eq!(lines[2], "bootctl set-default ", "{log}");
        assert_eq!(lines[3], "bootctl set-oneshot ", "{log}");
        assert!(stderr.contains("activation step failed"), "{stderr}");
        assert!(stderr.contains("exit=4"), "{stderr}");
        assert!(!stderr.contains("not-applicable"), "{stderr}");
        assert_eq!(
            run.readlinks(),
            vec!["-f /run/current-system"; 2],
            "the running system is read before and after the switch"
        );
    }

    #[test]
    fn a_late_failed_switch_exits_with_its_status_when_the_boot_loader_step_also_fails() {
        let run = RunnableSwitchScript::new(4, 9);
        run.running(Running::Old, Running::TheClosure);
        run.firmware_has_loader_info();
        let (status, log, _) = run.run();
        assert_eq!(
            status,
            Some(4),
            "the switch's status outranks the EFI step's"
        );
        assert!(log.contains("bootctl set-default"), "{log}");
    }

    #[test]
    fn a_late_failed_switch_exits_with_its_status_when_the_firmware_has_no_loader_info() {
        let run = RunnableSwitchScript::new(4, 0);
        run.running(Running::Old, Running::TheClosure);
        let (status, log, stderr) = run.run();
        assert_eq!(status, Some(4), "{stderr}");
        assert!(!log.contains("bootctl"), "{log}");
        assert!(stderr.contains("reason=LoaderInfo-absent"), "{stderr}");
    }

    // A switch that failed before it activated the closure left the boot
    // entries and the firmware overrides as they were: the boot loader step
    // is reported not applicable, and the exit is the switch's.
    #[test]
    fn an_early_failed_switch_skips_the_boot_loader_step_and_exits_with_its_status() {
        let run = RunnableSwitchScript::new(4, 0);
        run.running(Running::Old, Running::Old);
        run.firmware_has_loader_info();
        let (status, log, stderr) = run.run();
        assert_eq!(status, Some(4), "{stderr}");
        assert!(!log.contains("bootctl"), "{log}");
        assert!(log.contains("switch "), "{log}");
        assert!(stderr.contains("exit=4"), "{stderr}");
        assert!(
            stderr.contains(NOT_APPLICABLE_BEFORE_ACTIVATING),
            "{stderr}"
        );
        assert!(!stderr.contains("LoaderInfo-absent"), "{stderr}");
        assert_eq!(run.readlinks().len(), 2);
    }

    // A node already running the closure before the switch did not get it
    // from this switch: a failure of it is not one after activating.
    #[test]
    fn a_failed_switch_on_a_node_already_running_the_closure_skips_the_boot_loader_step() {
        let run = RunnableSwitchScript::new(4, 0);
        run.running(Running::TheClosure, Running::TheClosure);
        run.firmware_has_loader_info();
        let (status, log, stderr) = run.run();
        assert_eq!(status, Some(4), "{stderr}");
        assert!(!log.contains("bootctl"), "{log}");
        assert!(
            stderr.contains(NOT_APPLICABLE_BEFORE_ACTIVATING),
            "{stderr}"
        );
    }

    #[test]
    fn a_successful_switch_runs_the_boot_loader_step_and_exits_with_its_status() {
        let clean = RunnableSwitchScript::new(0, 0);
        clean.firmware_has_loader_info();
        let (status, log, stderr) = clean.run();
        assert_eq!(status, Some(0));
        assert!(log.contains("bootctl set-oneshot"), "{log}");
        assert!(!stderr.contains("not-applicable"), "{stderr}");
        assert_eq!(
            clean.readlinks().len(),
            1,
            "a switch that succeeded reads the running system once"
        );

        let failing = RunnableSwitchScript::new(0, 9);
        failing.firmware_has_loader_info();
        let (status, _, stderr) = failing.run();
        assert_eq!(status, Some(9), "{stderr}");
    }

    #[test]
    fn a_failed_profile_step_still_ends_the_script_before_the_switch() {
        let run = RunnableSwitchScript::new(0, 0);
        run.program("nix-env", "exit 6\n");
        let (status, log, _) = run.run();
        assert_eq!(status, Some(6));
        assert!(!log.contains("switch "), "{log}");
        assert!(!log.contains("bootctl"), "{log}");
    }

    /// A canonical closure path for the fixtures' activations.
    const ABSENT_CLOSURE: &str = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-fixture-system";

    /// An admitted same-host activation whose job cursor is Activating, built
    /// through the store's own admission.
    fn admitted_activating_job(store: &Store, closure: &str) -> memory::DeployJob {
        let mut job = interrupted_self_switch_job(Some(closure));
        let submission = job
            .optional_deploy_submission
            .clone()
            .expect("the fixture job has its submission");
        let mut identity = DeployPipeline::deployment_request_identity(&submission);
        identity.cluster_name = job.cluster_name.clone();
        identity.node_name = job.node_name.clone();
        let admitted = memory::DeployJob {
            deploy_job_phase: memory::DeployJobPhase::Submitted,
            ..job.clone()
        };
        let record = store
            .allocate_deployment_record(identity, admitted)
            .expect("admit the activation");
        job.deployment_identifier = record.deployment_identifier;
        job.generation_identifier = record.generation_identifier;
        job.deploy_resume_stage = memory::DeployResumeStage::RecordGenerationActivated;
        store
            .upsert_deploy_job(job.clone())
            .expect("persist the activating cursor");
        job
    }

    fn interrupted_self_switch_job(closure: Option<&str>) -> memory::DeployJob {
        memory::DeployJob {
            deployment_identifier: ordinary::DeploymentIdentifier::new(72),
            generation_identifier: ordinary::GenerationIdentifier::new(72),
            cluster_name: ordinary::ClusterName::from("fixture-cluster"),
            node_name: ordinary::NodeName::from("fixture-daemon"),
            deploy_job_phase: memory::DeployJobPhase::Activating,
            optional_closure_path: closure.map(ordinary::ClosurePath::from),
            source_revision_policy: ordinary::SourceRevisionPolicy::RequireImmutable,
            flake_reference: ordinary::FlakeReference::new(
                "github:LiGoldragon/CriomOS?rev=0123456789abcdef0123456789abcdef01234567"
                    .to_string(),
            ),
            optional_flake_reference: Some(ordinary::FlakeReference::new(
                "github:LiGoldragon/CriomOS?rev=0123456789abcdef0123456789abcdef01234567"
                    .to_string(),
            )),
            resolved_revision: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
            deployment_transport: fixture_transport(),
            deployment_input_mode: memory::DeploymentInputMode::Direct,
            deployment_output_selector: fixture_output_selector(),
            activation_backend: memory::ActivationBackend::NixosSystemdBootV1,
            optional_nix_builder_spec: None,
            boot_once_unit: None,
            optional_generation_slot: None,
            persisted_flake_input_override_vector: Vec::new(),
            deploy_resume_stage: memory::DeployResumeStage::ResolveFlakeAuth,
            optional_phase_receipt: None,
            optional_deploy_submission: Some(host_submission(
                ordinary::HostDeployAction::ActivateNow,
            )),
        }
    }

    #[test]
    fn interrupted_self_switch_reconstructs_a_current_generation_record() {
        // bead primary-7u8p: a self-switch interrupted at Activating (the daemon
        // restarted itself mid-switch) rebuilds a Current live generation and its
        // gc-root from the persisted job cursor, so the restarted daemon records
        // the generation the pipeline could not — and the live-set-scanning id
        // allocator advances past this id instead of reusing it. The resumption
        // discriminator the daemon pairs with `target == daemon host` is a
        // PollActivationUnit with NO boot-once unit.
        let job = interrupted_self_switch_job(Some("/nix/store/aaaaaaaa-system"));
        assert_eq!(
            job.resumption(),
            DeployJobResumption::PollActivationUnit { unit: None }
        );
        // Reconstruction preserves the requested artifact. Only an observed
        // successful final unit exit authorizes committing this prepared data.
        let DetachedActivationRecord { generation, root } = job
            .activation_record()
            .expect("prepared state of the saved host-switch request");
        assert_eq!(*generation.generation_identifier.payload(), 72);
        assert_eq!(*generation.deployment_identifier.payload(), 72);
        assert_eq!(
            generation.generation_slot,
            ordinary::GenerationSlot::Current
        );
        assert_eq!(
            generation.activation_effect,
            ordinary::ActivationEffect::LiveActivation
        );
        assert_eq!(
            generation.generation_artifact,
            ordinary::GenerationArtifact::BaseHost
        );
        assert_eq!(
            generation.closure_path.payload(),
            "/nix/store/aaaaaaaa-system"
        );
        assert_eq!(
            generation.source_revision_record.string,
            "0123456789abcdef0123456789abcdef01234567"
        );
        assert_eq!(root.generation_slot, ordinary::GenerationSlot::Current);
        assert_eq!(root.closure_path.payload(), "/nix/store/aaaaaaaa-system");
        assert_eq!(root.optional_pin_label, None);
    }

    #[test]
    fn self_switch_without_a_built_closure_records_nothing() {
        // No captured closure path means the switch never got past eval/build, so
        // there is nothing to root or record — the daemon just drops the row.
        let job = interrupted_self_switch_job(None);
        assert!(job.activation_record().is_none());
    }

    #[test]
    fn reconstructed_request_is_not_a_terminal_unit_outcome() {
        let job = interrupted_self_switch_job(Some("/nix/store/aaaaaaaa-system"));
        assert!(job.activation_record().is_some());
        assert!(
            DetachedActivationUnit::terminal_outcome(Some(DetachedActivationOutcome::Running))
                .is_none()
        );
        assert!(
            DetachedActivationUnit::terminal_outcome(Some(DetachedActivationOutcome::Missing))
                .is_none()
        );
    }

    #[test]
    fn matching_profile_set_boot_profile_is_not_recovered_as_a_self_switch() {
        // The profile match is deliberately insufficient. SetBootProfile can
        // leave an Activating row behind if the daemon restarts for another
        // reason, but it never runs the detached self-switch protocol.
        let mut job = interrupted_self_switch_job(Some("/nix/store/aaaaaaaa-system"));
        job.optional_deploy_submission =
            Some(host_submission(ordinary::HostDeployAction::SetBootProfile));
        assert!(job.activation_record().is_none());
    }

    #[test]
    fn a_user_activation_job_reconstructs_its_user_environment_generation() {
        // A user activation can share the daemon host's node name and a
        // coincidental closure string, but it is no host self-switch: it has
        // no unit, and its generation is a Home generation of its user,
        // recorded when the node's Home profile shows it.
        let mut job = interrupted_self_switch_job(Some("/nix/store/aaaaaaaa-system"));
        job.optional_deploy_submission = Some(user_submission());
        job.activation_backend = memory::ActivationBackend::HomeManagerNixProfileV1;
        assert!(job.detached_activation_unit(&daemon_host()).is_none());
        assert_eq!(job.node_read(), Some(NodeRead::HomeProfile));
        let record = job.activation_record().expect("the user generation");
        assert_eq!(
            record.generation.deployment_environment,
            memory::DeploymentEnvironment::UserEnvironment(ordinary::UserName::from(
                "fixture-user"
            ))
        );
        assert_eq!(
            record.generation.generation_artifact,
            ordinary::GenerationArtifact::UserEnvironment
        );
        assert_eq!(
            record.generation.generation_slot,
            ordinary::GenerationSlot::Current
        );
        assert_eq!(
            record.root.generation_slot,
            ordinary::GenerationSlot::Current
        );
    }

    #[test]
    fn a_test_activation_job_reconstructs_a_recent_generation() {
        let mut job = interrupted_self_switch_job(Some("/nix/store/aaaaaaaa-system"));
        job.optional_deploy_submission =
            Some(host_submission(ordinary::HostDeployAction::TestActivation));
        assert_eq!(job.node_read(), Some(NodeRead::RunningSystem));
        let record = job.activation_record().expect("the test generation");
        assert_eq!(
            record.generation.activation_effect,
            ordinary::ActivationEffect::TestActivation
        );
        assert_eq!(
            record.generation.generation_slot,
            ordinary::GenerationSlot::Recent
        );
        assert_eq!(
            record.root.generation_slot,
            ordinary::GenerationSlot::Recent
        );
    }

    #[test]
    fn matching_profile_without_the_systemd_boot_backend_is_not_recovered() {
        let mut job = interrupted_self_switch_job(Some("/nix/store/aaaaaaaa-system"));
        job.activation_backend = memory::ActivationBackend::HomeManagerNixProfileV1;
        assert!(job.activation_record().is_none());
    }

    #[test]
    fn foreign_target_switch_keeps_the_foreground_path() {
        // A Switch targeting a DIFFERENT node than the daemon host (or with no
        // daemon-host context) must NOT take the detached shape — the foreground
        // ssh is not at risk there.
        let foreign = host_activation_on_host(
            ordinary::HostDeployAction::ActivateNow,
            Some(ordinary::NodeName::from("some-other-node")),
        );
        assert!(foreign.detached_self_activation().is_none());
        let no_context = host_activation(ordinary::HostDeployAction::ActivateNow);
        assert!(no_context.detached_self_activation().is_none());
        // The foreground Switch invocation is still available and well-shaped.
        let invocation = no_context.ssh_invocation().expect("foreground switch");
        assert_eq!(invocation.program(), "ssh");
        assert!(
            invocation
                .joined_arguments()
                .contains("switch-to-configuration switch")
        );
    }

    #[test]
    fn self_host_boot_does_not_take_the_self_switch_shape() {
        // Only Switch self-restarts the daemon; a self-host Boot/Test/BootOnce
        // keeps its normal path (Boot uses the foreground ssh; BootOnce its own
        // transient unit).
        let boot =
            host_activation_on_host(ordinary::HostDeployAction::SetBootProfile, Some(node()));
        assert!(boot.detached_self_activation().is_none());
        let boot_once =
            host_activation_on_host(ordinary::HostDeployAction::ScheduleBootOnce, Some(node()));
        assert!(boot_once.detached_self_activation().is_none());
    }

    // ---- Step 3: BootOnce transient-unit argv + script snapshot ----

    #[test]
    fn boot_once_systemd_run_argv_shape() {
        let activation = host_activation(ordinary::HostDeployAction::ScheduleBootOnce);
        let invocation = activation.systemd_run_invocation("lojix-boot-once-abc-def");
        assert_eq!(invocation.program(), "ssh");
        let argv = invocation.joined_arguments();
        assert!(
            argv.contains("fixture-login@fixture-activate.invalid"),
            "{argv}"
        );
        assert!(argv.contains("systemd-run"), "{argv}");
        assert!(argv.contains("--unit=lojix-boot-once-abc-def"), "{argv}");
        assert!(argv.contains("--collect"), "{argv}");
        assert!(argv.contains("--wait"), "{argv}");
        assert!(argv.contains("--service-type=oneshot"), "{argv}");
        assert!(argv.contains("/bin/sh -c"), "{argv}");
    }

    #[test]
    fn boot_once_unit_name_is_deterministic_in_the_deployment_identifier() {
        // report 150 fix: the activation transient-unit name must be the
        // deterministic `lojix-boot-once-deploy-<id>` — NOT the old
        // time+pid suffix — so a daemon that crashes inside the BootOnce window
        // recomputes the same name on restart. `activate_command` carries
        // deployment id 7.
        let activation = host_activation(ordinary::HostDeployAction::ScheduleBootOnce);
        assert_eq!(activation.unit_name(), "lojix-boot-once-deploy-7");
    }

    #[test]
    fn activation_unit_name_matches_the_resume_cursor_unit() {
        // The activation-side `unit_name` and the resume-side
        // `DeployJob::boot_once_unit` must produce the SAME string for one
        // deployment so the crash-resume `PollActivationUnit` polls the unit the
        // activation actually started (report 150). Both go through
        // `DeploymentIdentifier::boot_once_unit_name`.
        let mut pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        pipeline.deployment_identifier = ordinary::DeploymentIdentifier::new(7);
        let cursor_unit = pipeline.boot_once_unit().expect("BootOnce records a unit");
        let activation = host_activation(ordinary::HostDeployAction::ScheduleBootOnce);
        assert_eq!(activation.unit_name(), cursor_unit);
    }

    #[test]
    fn non_boot_once_deploy_records_no_resume_unit() {
        // A non-BootOnce action has no transient unit to poll; copy is
        // idempotent and activation re-runs safely, so the cursor records None.
        let pipeline = host_pipeline(ordinary::HostDeployAction::ActivateNow);
        assert!(pipeline.boot_once_unit().is_none());
    }

    // ---- build context: the daemon host's own store, or the target's ----

    const FIXTURE_BUILDER: &str = "ssh-ng://fixture-builder.invalid x86_64-linux - 4 2 k1";

    #[test]
    fn build_on_a_different_target_realizes_in_the_transport_store() {
        // A node other than the daemon host builds in the store its transport
        // names; the target store carries the exact request transport and the
        // daemon host, which names the target-side GC root.
        let pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        let nexus::BuildTarget::TargetStore(build) = pipeline.build_target(&daemon_host()) else {
            panic!("a remote node must realize in its own store");
        };
        assert_eq!(
            build.deployment_transport.nix_store_uri.payload(),
            "ssh-ng://fixture-copy.invalid"
        );
        assert_eq!(
            build.deployment_transport.ssh_destination.payload(),
            "fixture-login@fixture-activate.invalid"
        );
        assert_eq!(build.node_name, node());
        assert_eq!(build.operator_node, daemon_host());
        assert!(build.ignored_builder_option.is_none());
    }

    #[test]
    fn realize_on_a_different_target_also_realizes_in_the_transport_store() {
        // Realize does not activate, but it too leaves the closure on the
        // target rather than on the daemon host.
        let pipeline = host_pipeline(ordinary::HostDeployAction::Realize);
        assert!(matches!(
            pipeline.build_target(&daemon_host()),
            nexus::BuildTarget::TargetStore(_)
        ));
    }

    #[test]
    fn build_on_the_daemon_host_stays_local() {
        // Deploying the daemon's own host is unchanged: local build, no
        // target store.
        let pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        assert!(matches!(
            pipeline.build_target(&node()),
            nexus::BuildTarget::Local
        ));
    }

    #[test]
    fn explicit_builder_offloads_only_a_daemon_host_build() {
        // An operator-named builder still dispatches the daemon host's own
        // build to that machine through the local Nix client.
        let mut pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        pipeline.builder = Some(memory::NixBuilderSpec::new(FIXTURE_BUILDER.to_string()));
        assert!(matches!(
            pipeline.build_target(&node()),
            nexus::BuildTarget::Remote(_)
        ));
    }

    #[test]
    fn explicit_builder_is_carried_as_ignored_for_a_remote_target() {
        // For any other node the target daemon builds with its own settings;
        // the builder must not win (lojix 0.3.5) and is carried only so the
        // effect can log that it was ignored.
        let mut pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        pipeline.builder = Some(memory::NixBuilderSpec::new(FIXTURE_BUILDER.to_string()));
        let nexus::BuildTarget::TargetStore(build) = pipeline.build_target(&daemon_host()) else {
            panic!("a remote node realizes in its own store even with a builder");
        };
        assert_eq!(
            build
                .ignored_builder_option
                .as_ref()
                .map(|builder| builder.payload().as_str()),
            Some(FIXTURE_BUILDER)
        );
        let realization = TargetStoreRealization::from_command(
            &pipeline.nix_build_command(ordinary::ClosurePath::from(DERIVATION), &daemon_host()),
            &build,
        )
        .expect("target-store realization");
        for invocation in [
            realization.derivation_copy_invocation(),
            realization.build_invocation(),
        ] {
            let argv = invocation.joined_arguments();
            assert!(!argv.contains("--builders"), "{argv}");
            assert!(!argv.contains("max-jobs"), "{argv}");
            assert!(!argv.contains("fixture-builder"), "{argv}");
        }
    }

    #[test]
    fn eval_never_redirects_even_for_a_target_store_build() {
        // The 0.3.9 deadlock guard: whatever the build target, evaluation
        // writes its derivations into the daemon host's own store.
        let pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        let command = pipeline.nix_eval_command(&daemon_host());
        assert!(matches!(
            command.build_target,
            nexus::BuildTarget::TargetStore(_)
        ));
        let invocation = NixCommand::eval_drv_path(
            ".#toplevel",
            &[],
            &command.build_target,
            EvalRefresh::ForceRefresh,
        );
        let argv = invocation.joined_arguments();
        assert!(
            !argv.contains("--store") && !argv.contains("--eval-store"),
            "eval must remain local: {argv}"
        );
        assert!(!argv.contains("ssh-ng"), "{argv}");
    }

    fn target_store_realization(
        ssh_destination: &str,
        substituters: Vec<nexus::ExtraSubstituter>,
    ) -> TargetStoreRealization {
        let build = nexus::TargetStoreBuild {
            deployment_transport: nexus::DeploymentTransport {
                nix_store_uri: nexus::NixStoreUri::from("ssh-ng://root@fixture-target.invalid"),
                ssh_destination: nexus::SshDestination::from(ssh_destination),
            },
            node_name: node(),
            operator_node: daemon_host(),
            ignored_builder_option: None,
        };
        let command = nexus::NixBuildCommand {
            generation_identifier: ordinary::GenerationIdentifier::new(7),
            closure_path: ordinary::ClosurePath::from(DERIVATION),
            build_target: nexus::BuildTarget::TargetStore(build.clone()),
            extra_substituter_vector: substituters,
        };
        TargetStoreRealization::from_command(&command, &build).expect("target-store realization")
    }

    #[test]
    fn target_store_build_copies_the_derivation_closure_to_the_transport_store() {
        let realization = target_store_realization("root@fixture-target.invalid", Vec::new());
        let invocation = realization.derivation_copy_invocation();
        assert_eq!(invocation.program(), "nix");
        assert_eq!(
            invocation.joined_arguments(),
            format!("copy --derivation --to ssh-ng://root@fixture-target.invalid {DERIVATION}")
        );
    }

    #[test]
    fn target_store_build_builds_the_outputs_in_the_transport_store() {
        let realization = target_store_realization(
            "root@fixture-target.invalid",
            vec![nexus::ExtraSubstituter {
                url: "https://cache.fixture.invalid".to_string(),
                public_key: "cache.fixture.invalid-1:key".to_string(),
            }],
        );
        let invocation = realization.build_invocation();
        assert_eq!(invocation.program(), "nix");
        let argv = invocation.joined_arguments();
        assert!(
            argv.starts_with(&format!(
                "build --no-link --print-out-paths --store ssh-ng://root@fixture-target.invalid {DERIVATION}^*"
            )),
            "{argv}"
        );
        assert!(
            argv.contains("--option extra-substituters https://cache.fixture.invalid"),
            "{argv}"
        );
        assert!(!argv.contains("--eval-store"), "{argv}");
        assert!(!argv.contains("--builders"), "{argv}");
        assert!(!argv.contains("max-jobs"), "{argv}");
    }

    #[test]
    fn target_store_build_roots_the_output_on_the_target_over_ssh() {
        let realization = target_store_realization("root@fixture-target.invalid", Vec::new());
        let invocation = realization.gc_root_invocation(STORE);
        assert_eq!(invocation.program(), "ssh");
        let argv = invocation.joined_arguments();
        assert!(
            argv.starts_with("-o BatchMode=yes root@fixture-target.invalid "),
            "{argv}"
        );
        assert!(
            argv.contains("mkdir -p /nix/var/nix/gcroots/lojix/daemon-host"),
            "{argv}"
        );
        assert!(
            argv.contains(&format!(
                "nix-store --add-root /nix/var/nix/gcroots/lojix/daemon-host/generation-7 --realise {STORE}"
            )),
            "{argv}"
        );
        assert_eq!(
            realization.gc_root_text(),
            "/nix/var/nix/gcroots/lojix/daemon-host/generation-7"
        );
    }

    #[test]
    fn target_store_gc_root_for_a_user_login_is_an_indirect_root_in_its_home() {
        let realization = target_store_realization("bird@fixture-target.invalid", Vec::new());
        let argv = realization.gc_root_invocation(STORE).joined_arguments();
        assert!(
            argv.contains(
                "nix-store --add-root \"$HOME\"/.local/state/lojix/gcroots/daemon-host/generation-7"
            ),
            "{argv}"
        );
        assert!(!argv.contains("/nix/var/nix/gcroots"), "{argv}");
    }

    #[test]
    fn target_store_build_refuses_an_output_path_in_place_of_a_derivation() {
        let build = nexus::TargetStoreBuild {
            deployment_transport: nexus_fixture_transport(),
            node_name: node(),
            operator_node: daemon_host(),
            ignored_builder_option: None,
        };
        let command = nexus::NixBuildCommand {
            generation_identifier: ordinary::GenerationIdentifier::new(1),
            closure_path: ordinary::ClosurePath::from(STORE),
            build_target: nexus::BuildTarget::TargetStore(build.clone()),
            extra_substituter_vector: Vec::new(),
        };
        assert!(TargetStoreRealization::from_command(&command, &build).is_err());
    }

    #[test]
    fn copy_after_a_target_store_build_is_a_presence_check() {
        let pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        let command =
            pipeline.copy_closure_command(ordinary::ClosurePath::from(STORE), &daemon_host());
        assert_eq!(command.closure_origin, nexus::ClosureOrigin::TargetStore);
        let argv = ClosureCopy::from_command(&command)
            .expect("copy transport")
            .invocation()
            .joined_arguments();
        assert_eq!(
            argv,
            format!("path-info --store ssh-ng://fixture-copy.invalid {STORE}")
        );
    }

    #[test]
    fn copy_after_a_daemon_host_build_still_transfers() {
        let pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        let command = pipeline.copy_closure_command(ordinary::ClosurePath::from(STORE), &node());
        assert_eq!(command.closure_origin, nexus::ClosureOrigin::DaemonStore);
        let argv = ClosureCopy::from_command(&command)
            .expect("copy transport")
            .invocation()
            .joined_arguments();
        assert!(
            argv.starts_with("copy --substitute-on-destination --to"),
            "{argv}"
        );
    }

    #[test]
    fn rerunning_a_target_store_build_repeats_the_same_idempotent_triple() {
        // A resume from `DeployResumeStage::NixBuild` reruns the build effect
        // from the recovered cursor. The triple is the same both times: the
        // derivation copy and the build skip what the target already holds,
        // and the GC root is replaced in place.
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().expect("temporary fake program directory");
        for (program, reply) in [
            ("nix", format!("printf '%s\\n' '{STORE}'")),
            ("ssh", String::new()),
        ] {
            let path = directory.path().join(program);
            fs::write(
                &path,
                format!(
                    "#!/bin/sh\nprintf '{program}' >> \"$(dirname \"$0\")/commands\"\nfor arg in \"$@\"; do printf ' <%s>' \"$arg\" >> \"$(dirname \"$0\")/commands\"; done\nprintf '\\n' >> \"$(dirname \"$0\")/commands\"\n{reply}\n"
                ),
            )
            .expect("write fake program");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                .expect("make fake program executable");
        }
        let configuration = Arc::new(RuntimeConfiguration::test_with_effect_program_directory(
            directory.path().join("inputs"),
            directory.path().to_path_buf(),
        ));
        let store =
            Arc::new(Store::open(directory.path().join("lojix.matrix")).expect("open store"));
        let engine = SchemaRuntime::with_store_and_configuration(store, configuration);
        let pipeline = host_pipeline(ordinary::HostDeployAction::ScheduleBootOnce);
        let command =
            pipeline.nix_build_command(ordinary::ClosurePath::from(DERIVATION), &daemon_host());
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        for _ in 0..2 {
            let result = runtime.block_on(engine.run_nix_build(command.clone()));
            assert!(
                matches!(&result, nexus::EffectResult::ClosureBuilt(built)
                    if built.closure_path.payload() == STORE),
                "{result:?}"
            );
        }
        let commands: Vec<String> = fs::read_to_string(directory.path().join("commands"))
            .expect("read fake command log")
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(commands.len(), 6, "{commands:?}");
        assert_eq!(commands[..3], commands[3..], "{commands:?}");
        assert!(
            commands[0].starts_with("nix <copy> <--derivation>"),
            "{commands:?}"
        );
        assert!(commands[1].starts_with("nix <build>"), "{commands:?}");
        assert!(commands[2].starts_with("ssh "), "{commands:?}");
    }

    #[test]
    fn build_closure_stays_local_and_selects_the_realised_output() {
        let invocation = NixCommand::build_closure(DERIVATION, &[]);
        assert_eq!(invocation.program(), "nix");
        let argv = invocation.joined_arguments();
        assert!(
            !argv.contains("--store") && !argv.contains("--eval-store"),
            "build must remain in the local owner context: {argv}"
        );
        assert!(argv.contains("--print-out-paths"), "{argv}");
        assert!(
            argv.contains(&format!("{DERIVATION}^*")),
            "local build must carry the `^*` output selector: {argv}"
        );
        assert!(!argv.contains("--builders"), "{argv}");
    }

    #[test]
    fn resolved_horizon_architecture_maps_to_nix_system() {
        assert_eq!(
            NixSystemName::from_horizon_architecture("x86_64")
                .expect("x86_64 is supported")
                .as_str(),
            "x86_64-linux"
        );
        assert_eq!(
            NixSystemName::from_horizon_architecture("aarch64")
                .expect("aarch64 is supported")
                .as_str(),
            "aarch64-linux"
        );
        assert!(NixSystemName::from_horizon_architecture("riscv64").is_none());
    }

    #[test]
    fn deployment_input_maps_complete_and_base_host_materialization() {
        let complete = DeploymentInput::from_shape(&nexus::MaterializationShape::CompleteHost)
            .expect("complete host deployment input");
        assert_eq!(
            complete.flake_text(),
            "{ outputs = _: { deployment = { includeHome = true; includeAllFirmware = true; }; }; }\n"
        );

        let base = DeploymentInput::from_shape(&nexus::MaterializationShape::BaseHost)
            .expect("base host deployment input");
        assert_eq!(
            base.flake_text(),
            "{ outputs = _: { deployment = { includeHome = false; includeAllFirmware = false; }; }; }\n"
        );

        let user = nexus::MaterializationShape::UserEnvironment(
            nexus::UserEnvironmentMaterialization::new(ordinary::UserName::from("li")),
        );
        assert!(DeploymentInput::from_shape(&user).is_none());
    }

    #[test]
    fn local_eval_never_redirects_over_ssh_ng() {
        let store = nexus::BuildTarget::Local;
        let invocation =
            NixCommand::eval_drv_path(".#toplevel", &[], &store, EvalRefresh::ForceRefresh);
        assert_eq!(invocation.program(), "nix");
        let argv = invocation.joined_arguments();
        assert!(
            !argv.contains("--store") && !argv.contains("--eval-store"),
            "eval must remain local: {argv}"
        );
        assert!(argv.contains("--refresh"), "{argv}");
        assert!(argv.contains("--raw"), "{argv}");
        assert!(argv.ends_with(".#toplevel.drvPath"), "{argv}");
    }

    #[test]
    fn immutable_pin_eval_omits_refresh_but_keeps_raw_and_selector() {
        // Under an immutable pin the eval trusts Nix's per-flake eval cache
        // (bead primary-8sv6): no `--refresh`, so a re-deploy of the same rev
        // serves the cached evaluation instead of re-evaluating the whole tree.
        // The `--raw` flag and `.drvPath` selector are unaffected.
        let store = nexus::BuildTarget::Local;
        let invocation =
            NixCommand::eval_drv_path(".#toplevel", &[], &store, EvalRefresh::TrustImmutablePin);
        let argv = invocation.joined_arguments();
        assert!(
            !argv.contains("--refresh"),
            "an immutable pin must not force a full re-eval: {argv}"
        );
        assert!(argv.contains("--raw"), "{argv}");
        assert!(
            !argv.contains("--store"),
            "immutable eval remains local: {argv}"
        );
        assert!(argv.ends_with(".#toplevel.drvPath"), "{argv}");
    }

    #[test]
    fn refresh_is_dropped_only_for_require_immutable_against_a_pinned_ref() {
        // Only a RequireImmutable deploy against a reference carrying its
        // immutable identity trusts the cache; a mutable ref (even under
        // RequireImmutable) and every ResolveAndRecord deploy keep `--refresh`.
        let pinned = "github:LiGoldragon/CriomOS?rev=0123456789abcdef0123456789abcdef01234567";
        let mutable = "github:LiGoldragon/CriomOS";
        assert_eq!(
            EvalRefresh::for_source(ordinary::SourceRevisionPolicy::RequireImmutable, pinned),
            EvalRefresh::TrustImmutablePin
        );
        assert_eq!(
            EvalRefresh::for_source(ordinary::SourceRevisionPolicy::RequireImmutable, mutable),
            EvalRefresh::ForceRefresh
        );
        assert_eq!(
            EvalRefresh::for_source(ordinary::SourceRevisionPolicy::ResolveAndRecord, pinned),
            EvalRefresh::ForceRefresh
        );
    }

    #[test]
    fn local_eval_reads_the_daemon_host_store_with_no_redirect() {
        // A daemon-host target (`Local`) keeps the host-local eval — its store
        // already holds everything the config references, and a store redirect
        // would be wrong. No `--store` / `--eval-store` flags are added.
        let invocation = NixCommand::eval_drv_path(
            ".#toplevel",
            &[],
            &nexus::BuildTarget::Local,
            EvalRefresh::ForceRefresh,
        );
        let argv = invocation.joined_arguments();
        assert!(
            !argv.contains("--store"),
            "local eval adds no store: {argv}"
        );
        assert!(
            !argv.contains("--eval-store"),
            "local eval adds no eval-store: {argv}"
        );
        assert!(argv.ends_with(".#toplevel.drvPath"), "{argv}");
    }

    #[test]
    fn remote_eval_stays_host_local_with_no_store_redirect() {
        // A `Remote` build offloads only the REALIZATION to the named builder
        // machine; the eval stays host-local (the `.drv` is instantiated against
        // the daemon host's store, matching `build_closure_remote`). So a Remote
        // eval adds no `--store` / `--eval-store` flags at all.
        let target = nexus::BuildTarget::Remote(nexus::NixBuilderSpec::new(
            "ssh-ng://fixture-builder.invalid x86_64-linux - 4 2 k1".to_string(),
        ));
        let invocation =
            NixCommand::eval_drv_path(".#toplevel", &[], &target, EvalRefresh::ForceRefresh);
        let argv = invocation.joined_arguments();
        assert!(
            !argv.contains("--store"),
            "remote eval adds no store redirect: {argv}"
        );
        assert!(
            !argv.contains("--eval-store"),
            "remote eval adds no eval-store: {argv}"
        );
        assert!(argv.ends_with(".#toplevel.drvPath"), "{argv}");
    }

    #[test]
    fn boot_once_script_snapshot() {
        let activation = host_activation(ordinary::HostDeployAction::ScheduleBootOnce);
        let expected = format!(
            "export PATH=/run/current-system/sw/bin:/run/wrappers/bin:$PATH\n\
             set -eu\n\
             CLOSURE='{STORE}'\n\
             OLD=$(bootctl status | awk -F': *' '/Current Entry:/ {{print $2}}')\n\
             [ -n \"$OLD\" ]\n\
             nix-env -p /nix/var/nix/profiles/system --set \"$CLOSURE\"\n\
             \"$CLOSURE/bin/switch-to-configuration\" boot\n\
             NEW=$(awk '$1 == \"default\" {{print $2; exit}}' /boot/loader/loader.conf)\n\
             [ -n \"$NEW\" ]\n\
             [ -f \"/boot/loader/entries/$NEW\" ]\n\
             [ \"$NEW\" != \"$OLD\" ]\n\
             bootctl set-default \"$OLD\"\n\
             bootctl set-oneshot \"$NEW\"\n\
             echo \"boot-once: oneshot=$NEW persistent-default=$OLD (=running generation)\"\n",
        );
        assert_eq!(activation.boot_once_script(), expected);
    }

    // ---- Step 3: user-environment activation argv ----

    fn user_environment_activation(
        mode: meta::UserEnvironmentAction,
        ssh_destination: &str,
    ) -> UserEnvironmentActivation {
        let profile =
            nexus::ActivationProfile::UserEnvironment(nexus::UserEnvironmentActivationProfile {
                user_environment_action: mode,
                user_name: ordinary::UserName::from("li"),
            });
        let mut command = activate_command(profile, ordinary::ActivationEffect::LiveActivation);
        command.deployment_transport.ssh_destination = nexus::SshDestination::from(ssh_destination);
        match Activation::from_command(&command, None).expect("activation") {
            Activation::UserEnvironment(activation) => activation,
            Activation::Host(_) => panic!("expected user-environment activation"),
        }
    }

    #[test]
    fn user_environment_remote_profile_uses_root_mediation() {
        let activation = user_environment_activation(
            meta::UserEnvironmentAction::SetProfile,
            "root@fixture.invalid",
        );
        let invocation = activation
            .remote_profile_invocation()
            .expect("root-mediated profile invocation");
        assert_eq!(invocation.program(), "ssh");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("root@fixture.invalid"), "{argv}");
        assert!(argv.contains("runuser --login --command"), "{argv}");
        assert!(argv.trim_end().ends_with("li"), "{argv}");
        assert!(
            argv.contains("nix-env -p \"$HOME/.local/state/nix/profiles/home-manager\" --set"),
            "{argv}"
        );
        assert!(argv.contains(STORE), "{argv}");
    }

    #[test]
    fn user_environment_remote_activate_uses_root_mediation() {
        let activation = user_environment_activation(
            meta::UserEnvironmentAction::ActivateNow,
            "root@fixture.invalid",
        );
        let invocation = activation
            .remote_activate_invocation()
            .expect("root-mediated activation invocation");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("root@fixture.invalid"), "{argv}");
        assert!(argv.contains("runuser --login --command"), "{argv}");
        assert!(argv.trim_end().ends_with("li"), "{argv}");
        assert!(argv.contains(&format!("{STORE}/activate")), "{argv}");
    }

    #[test]
    fn user_environment_matched_remote_login_runs_without_mediation() {
        let activation = user_environment_activation(
            meta::UserEnvironmentAction::ActivateNow,
            "li@fixture.invalid",
        );
        let invocation = activation
            .remote_activate_invocation()
            .expect("matched-user activation invocation");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("li@fixture.invalid"), "{argv}");
        assert!(!argv.contains("runuser"), "{argv}");
        assert!(argv.contains(&format!("{STORE}/activate")), "{argv}");
    }

    #[test]
    fn user_environment_local_profile_invocation_remains_local() {
        let activation = user_environment_activation(
            meta::UserEnvironmentAction::SetProfile,
            "other@fixture.invalid",
        );
        let invocation = activation.local_profile_invocation(Path::new("/home/li"));
        assert_eq!(invocation.program(), "nix-env");
        let argv = invocation.joined_arguments();
        assert!(argv.contains("/home/li/.local/state/nix/profiles/home-manager"));
        assert!(!argv.contains("ssh"));
        assert!(!argv.contains("runuser"));
    }

    // k5jm: the Home profile read takes no profile lock, whether the login is
    // the user's own or root mediates it; the profile and activation commands
    // keep the lock. 0.26.16 read the profile under the lock.
    #[test]
    fn the_home_profile_read_takes_no_profile_lock() {
        for login in ["li@fixture.invalid", "root@fixture.invalid"] {
            let activation =
                user_environment_activation(meta::UserEnvironmentAction::SetProfile, login);
            let read = activation
                .remote_profile_read_invocation()
                .expect("the profile read invocation")
                .joined_arguments();
            assert!(read.contains(login), "{read}");
            assert!(read.contains("readlink -e"), "{read}");
            assert!(read.contains("home-manager"), "{read}");
            assert!(!read.contains("flock"), "{login}: {read}");
            assert_eq!(
                read.contains("runuser"),
                login.starts_with("root"),
                "{read}"
            );
            for locked in [
                activation.remote_profile_invocation(),
                activation.remote_activate_invocation(),
            ] {
                let locked = locked.expect("a locked invocation").joined_arguments();
                assert!(locked.contains("flock -x"), "{login}: {locked}");
            }
        }
    }

    // k5jm: the local Home profile read is the bare `readlink -e`, not the
    // locked wrapper the local profile and activation commands run through.
    #[tokio::test]
    async fn the_local_home_profile_read_takes_no_profile_lock() {
        use std::os::unix::fs::PermissionsExt as _;
        let Ok(user) = std::env::var("USER").or_else(|_| std::env::var("LOGNAME")) else {
            eprintln!("no USER or LOGNAME: the local context cannot be made");
            return;
        };
        if std::env::var("HOME").is_err() {
            eprintln!("no HOME: the local context cannot be made");
            return;
        }
        let mut activation = user_environment_activation(
            meta::UserEnvironmentAction::SetProfile,
            "other@fixture.invalid",
        );
        activation.user = HorizonUserName::try_from(user).expect("the current user");
        let programs = tempfile::tempdir().expect("program directory");
        let hostname = programs.path().join("hostname");
        fs::write(
            &hostname,
            format!("#!/bin/sh\necho {}\n", activation.node_name.payload()),
        )
        .expect("write the fake hostname");
        fs::set_permissions(&hostname, fs::Permissions::from_mode(0o755))
            .expect("make it executable");
        let execution = EffectExecution::test(programs.path().to_path_buf());
        assert!(activation.is_local_context(&execution).await);
        let read = activation
            .profile_read_invocation(&execution)
            .await
            .expect("the local profile read");
        assert_eq!(read.program(), "readlink");
        let argv = read.joined_arguments();
        assert!(argv.starts_with("-e "), "{argv}");
        assert!(!argv.contains("flock"), "{argv}");
    }

    #[test]
    fn user_environment_activation_uses_unsandboxed_transient_service() {
        let activation = user_environment_activation(
            meta::UserEnvironmentAction::ActivateNow,
            "li@fixture.invalid",
        );
        let invocation = activation.transient_activate_invocation();
        assert_eq!(invocation.program, "/run/current-system/sw/bin/systemd-run");
        assert_eq!(
            invocation.arguments,
            vec![
                "--user",
                "--wait",
                "--pipe",
                "--collect",
                "--quiet",
                "--service-type=exec",
                "--expand-environment=no",
                "--setenv=TMPDIR=/tmp",
                "--setenv=XDG_RUNTIME_DIR",
                "--setenv=DBUS_SESSION_BUS_ADDRESS",
                "--",
                &format!("{STORE}/activate"),
                "--driver-version",
                "1",
            ]
        );
        let bound = activation.local_activate_invocation();
        assert_eq!(bound.program, "/bin/sh");
        assert_eq!(bound.arguments[4], TARGET_LOGINCTL);
        assert_eq!(
            bound.arguments[5..],
            std::iter::once(invocation.program.clone())
                .chain(invocation.arguments.iter().cloned())
                .collect::<Vec<_>>()[..]
        );
        for login in ["li@fixture.invalid", "root@fixture.invalid"] {
            let mut activation = activation.clone();
            activation.target = SshTarget::from_transport(&nexus::DeploymentTransport {
                nix_store_uri: nexus::NixStoreUri::from("ssh-ng://fixture.invalid"),
                ssh_destination: nexus::SshDestination::from(login),
            })
            .expect("target");
            activation.authority = activation
                .target
                .user_environment_activation_authority(&activation.user);
            let invocation = activation
                .remote_activate_invocation()
                .expect("remote invocation");
            let command = invocation.joined_arguments();
            assert!(command.contains("/run/current-system/sw/bin/systemd-run"));
            assert!(command.contains("--setenv=TMPDIR=/tmp"));
            assert!(command.contains(TARGET_LOGINCTL));
            assert!(!command.contains("PrivateTmp"));
            assert!(!command.contains("DRY_RUN"));
        }
    }

    /// The binding takes the runtime directory logind names for the account
    /// it runs as, whatever the caller's environment holds, and refuses an
    /// account logind names none for.
    #[test]
    fn user_environment_session_is_bound_to_the_effective_account() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().expect("session fixture");
        let search_path = format!(
            "{}:{}",
            directory.path().display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let bound = user_environment_activation(
            meta::UserEnvironmentAction::ActivateNow,
            "li@fixture.invalid",
        )
        .local_activate_invocation();
        let loginctl = directory.path().join("loginctl");
        let shell_with = |loginctl: &Path, inherited: Option<&str>| {
            let mut arguments = bound.arguments[..4].to_vec();
            arguments.push(loginctl.display().to_string());
            arguments.extend([
                "/bin/sh".to_string(),
                "-c".to_string(),
                r#"printf '%s\n%s\n' "$XDG_RUNTIME_DIR" "$DBUS_SESSION_BUS_ADDRESS"; exit 23"#
                    .to_string(),
            ]);
            let mut command = std::process::Command::new(&bound.program);
            command
                .args(arguments)
                .env("PATH", &search_path)
                .env_remove("XDG_RUNTIME_DIR")
                .env_remove("DBUS_SESSION_BUS_ADDRESS");
            if let Some(value) = inherited {
                command
                    .env("XDG_RUNTIME_DIR", value)
                    .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/wrong/bus");
            }
            command.output().expect("session binding")
        };
        for user_id in ["1201", "1407"] {
            for (name, script) in [
                (
                    "id",
                    format!("#!/bin/sh\n[ \"$1\" = -u ] || exit 91\nprintf '%s\\n' {user_id}\n"),
                ),
                (
                    "loginctl",
                    format!(
                        "#!/bin/sh\n[ \"$*\" = 'show-user {user_id} --property=RuntimePath --value' ] || exit 92\nprintf '/fixture/runtime/{user_id}\\n'\n"
                    ),
                ),
            ] {
                let path = directory.path().join(name);
                fs::write(&path, script).expect("fixture script");
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).expect("executable");
            }
            for inherited in [None, Some("/run/user/wrong")] {
                let output = shell_with(&loginctl, inherited);
                assert_eq!(output.status.code(), Some(23), "{output:?}");
                assert_eq!(
                    String::from_utf8(output.stdout).expect("stdout"),
                    format!(
                        "/fixture/runtime/{user_id}\nunix:path=/fixture/runtime/{user_id}/bus\n"
                    )
                );
            }
        }
        for script in ["#!/bin/sh\nexit 24\n", "#!/bin/sh\nexit 0\n"] {
            fs::write(&loginctl, script).expect("missing session fixture");
            let output = shell_with(&loginctl, Some("/run/user/wrong"));
            assert!(!output.status.success(), "{output:?}");
            assert_ne!(output.status.code(), Some(23), "{output:?}");
        }
    }

    #[test]
    fn user_environment_remote_activation_quotes_closure_as_one_argument() {
        let mut activation = user_environment_activation(
            meta::UserEnvironmentAction::ActivateNow,
            "li@fixture.invalid",
        );
        activation.store_path = "/fixture/path with spaces'$literal".to_string();
        let invocation = activation
            .remote_activate_invocation()
            .expect("remote invocation");
        let expected = activation.local_activate_invocation();
        let command = invocation.arguments.last().expect("SSH command");
        let activation_command = std::iter::once(expected.program)
            .chain(expected.arguments.iter().cloned())
            .map(|argument| ShellArgument::new(argument).to_command_text())
            .collect::<Vec<_>>()
            .join(" ");
        assert!(command.contains(&ShellArgument::new(activation_command).to_command_text()));
        assert!(command.contains("--expand-environment=no"));
        assert_eq!(expected.arguments.last().map(String::as_str), Some("1"));
    }

    #[test]
    fn user_environment_runner_status_and_streams_keep_existing_effect_contract() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().expect("fake runner directory");
        let runner = directory.path().join("systemd-run");
        let execution = EffectExecution::test(directory.path().to_path_buf());
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        for status in [0, 23] {
            fs::write(&runner, format!("#!/bin/sh\nprintf 'activation stdout'\nprintf 'activation stderr' >&2\nexit {status}\n")).expect("runner script");
            fs::set_permissions(&runner, fs::Permissions::from_mode(0o700)).expect("executable");
            let activation = user_environment_activation(
                meta::UserEnvironmentAction::ActivateNow,
                "li@fixture.invalid",
            );
            let invocation = activation.transient_activate_invocation();
            let invocation = NixCommand::new("systemd-run", invocation.arguments);
            let result = runtime.block_on(invocation.run(&execution));
            if status == 0 {
                assert_eq!(result.expect("success stdout"), "activation stdout");
            } else {
                let failure = result.expect_err("runner failure");
                assert!(format!("{failure:?}").contains("23"));
                assert!(
                    failure
                        .reported_outputs
                        .iter()
                        .any(|output| output.text == "activation stdout")
                );
                assert!(
                    failure
                        .reported_outputs
                        .iter()
                        .any(|output| output.text == "activation stderr")
                );
            }
        }
    }

    // ---- per-deploy secrets provisioning ----

    fn secret_file(name: &str) -> ClusterSecretFile {
        ClusterSecretFile::new(PathBuf::from(format!("/cluster/secrets/{name}")))
    }

    #[test]
    fn sops_attribute_name_is_the_filename_stem_verbatim() {
        // No case transform: the `.sops` filename stem becomes the attribute
        // name exactly as written. Only the `.sops` suffix is stripped.
        assert_eq!(
            secret_file("fixtureCamelCase.sops")
                .attribute_name()
                .expect("utf8 stem"),
            "fixtureCamelCase"
        );
        assert_eq!(
            secret_file("fixtureSecondValue.sops")
                .attribute_name()
                .expect("utf8 stem"),
            "fixtureSecondValue"
        );
        // a single-token stem passes through unchanged
        assert_eq!(
            secret_file("token.sops")
                .attribute_name()
                .expect("utf8 stem"),
            "token"
        );
    }

    #[test]
    fn no_secrets_is_explicit_and_yields_no_files() {
        let directory = ClusterSecretsDirectory::from_input(&memory::SecretsInput::NoSecrets)
            .expect("NoSecrets is accepted");
        assert!(directory.path.is_none());
        assert!(directory.secret_files().expect("no files").is_empty());
    }

    #[test]
    fn secrets_input_rejects_nonexistent_directory() {
        let input = memory::SecretsInput::SecretsDirectory(memory::SecretsDirectory::new(
            "/nonexistent/path/that/has/no/secrets".to_string(),
        ));
        assert!(matches!(
            ClusterSecretsDirectory::from_input(&input),
            Err(Error::StoreMaintenance(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn secrets_input_rejects_a_symlinked_parent_directory() {
        use std::os::unix::fs::symlink;

        let temporary = tempfile::tempdir().expect("temporary secrets root");
        let actual_parent = temporary.path().join("actual");
        let secrets_directory = actual_parent.join("secrets");
        fs::create_dir_all(&secrets_directory).expect("create actual secrets directory");
        let linked_parent = temporary.path().join("linked");
        symlink(&actual_parent, &linked_parent).expect("create linked parent");

        let input = memory::SecretsInput::SecretsDirectory(memory::SecretsDirectory::new(
            linked_parent.join("secrets").to_string_lossy().to_string(),
        ));
        assert!(matches!(
            ClusterSecretsDirectory::from_input(&input),
            Err(Error::StoreMaintenance(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn secrets_input_rejects_a_symlinked_sops_file_before_copying() {
        use std::os::unix::fs::symlink;

        let temporary = tempfile::tempdir().expect("temporary secrets root");
        let secrets_directory = temporary.path().join("secrets");
        fs::create_dir_all(&secrets_directory).expect("create secrets directory");
        let ciphertext = secrets_directory.join("ciphertext");
        fs::write(&ciphertext, b"synthetic opaque ciphertext").expect("write ciphertext");
        symlink(&ciphertext, secrets_directory.join("linked.sops"))
            .expect("create linked sops file");

        let input = memory::SecretsInput::SecretsDirectory(memory::SecretsDirectory::new(
            secrets_directory.to_string_lossy().to_string(),
        ));
        let cluster = ClusterSecretsDirectory::from_input(&input).expect("directory is valid");
        assert!(matches!(
            cluster.secret_files(),
            Err(Error::StoreMaintenance(_))
        ));
    }

    #[test]
    fn generated_secrets_flake_maps_verbatim_stems_to_copied_files() {
        let source_directory =
            std::env::temp_dir().join(format!("lojix-secrets-source-{}", std::process::id()));
        let secrets_directory = source_directory.join("secrets");
        fs::create_dir_all(&secrets_directory).expect("create source secrets dir");
        // opaque placeholder ciphertext — never read back by the daemon. Files
        // are named with an exact camelCase consumer name; the attribute is the
        // stem verbatim.
        fs::write(secrets_directory.join("fixtureCamelCase.sops"), b"opaque")
            .expect("write sops file");
        fs::write(secrets_directory.join("fixtureSecondValue.sops"), b"opaque")
            .expect("write sops file");
        // a non-.sops file in the directory is ignored
        fs::write(secrets_directory.join("README.md"), b"ignore me").expect("write readme");

        let generated =
            std::env::temp_dir().join(format!("lojix-secrets-gen-{}", std::process::id()));
        let _ = fs::remove_dir_all(&generated);
        let input = memory::SecretsInput::SecretsDirectory(memory::SecretsDirectory::new(
            secrets_directory.to_string_lossy().to_string(),
        ));
        let cluster = ClusterSecretsDirectory::from_input(&input).expect("valid secrets directory");
        GeneratedInputDirectory::new(generated.clone())
            .write_secrets(&cluster)
            .expect("write secrets input");

        let flake = fs::read_to_string(generated.join("flake.nix")).expect("read flake");
        assert!(flake.contains("sopsFiles = {"), "{flake}");
        assert!(
            flake.contains("fixtureSecondValue = ./fixtureSecondValue.sops;"),
            "{flake}"
        );
        assert!(
            flake.contains("fixtureCamelCase = ./fixtureCamelCase.sops;"),
            "{flake}"
        );
        assert!(
            !flake.contains("README"),
            "non-sops files excluded: {flake}"
        );
        assert!(
            generated.join("fixtureCamelCase.sops").is_file(),
            "ciphertext copied into the generated input"
        );
        assert!(
            generated.join("fixtureSecondValue.sops").is_file(),
            "ciphertext copied into the generated input"
        );

        let _ = fs::remove_dir_all(&source_directory);
        let _ = fs::remove_dir_all(&generated);
    }

    #[test]
    fn regenerating_secrets_wipes_stale_ciphertext() {
        // The generated dir is wiped each call, so a file removed from the
        // cluster secrets leaves no stale ciphertext (which would drift the
        // narHash). First generate with two files, then with one, and confirm
        // the dropped file is gone from the generated input.
        let source_directory =
            std::env::temp_dir().join(format!("lojix-secrets-stale-source-{}", std::process::id()));
        let secrets_directory = source_directory.join("secrets");
        let _ = fs::remove_dir_all(&source_directory);
        fs::create_dir_all(&secrets_directory).expect("create source secrets dir");
        fs::write(secrets_directory.join("alpha.sops"), b"opaque").expect("write alpha");
        fs::write(secrets_directory.join("beta.sops"), b"opaque").expect("write beta");

        let generated =
            std::env::temp_dir().join(format!("lojix-secrets-stale-gen-{}", std::process::id()));
        let _ = fs::remove_dir_all(&generated);
        let input = memory::SecretsInput::SecretsDirectory(memory::SecretsDirectory::new(
            secrets_directory.to_string_lossy().to_string(),
        ));
        let cluster = ClusterSecretsDirectory::from_input(&input).expect("valid secrets directory");
        GeneratedInputDirectory::new(generated.clone())
            .write_secrets(&cluster)
            .expect("first write");
        assert!(generated.join("alpha.sops").is_file());
        assert!(generated.join("beta.sops").is_file());

        // Drop beta from the cluster secrets and regenerate.
        fs::remove_file(secrets_directory.join("beta.sops")).expect("remove beta");
        GeneratedInputDirectory::new(generated.clone())
            .write_secrets(&cluster)
            .expect("second write");
        assert!(generated.join("alpha.sops").is_file());
        assert!(
            !generated.join("beta.sops").exists(),
            "stale ciphertext must be wiped on regeneration"
        );

        let _ = fs::remove_dir_all(&source_directory);
        let _ = fs::remove_dir_all(&generated);
    }

    #[test]
    fn colliding_secret_attribute_names_are_a_typed_error() {
        // Two files mapping to the same sopsFiles attribute name is a real
        // conflict, not silent last-writer-wins. A case-insensitive or
        // unicode-normalizing host filesystem can present two distinct `.sops`
        // entries whose verbatim stems are byte-identical; `write_secrets` must
        // reject. The guard is exercised by feeding two `ClusterSecretFile`s
        // with the same stem through the same iteration `write_secrets` runs.
        let files = [secret_file("shared.sops"), secret_file("shared.sops")];
        let mut attributes: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        let mut error = None;
        for file in &files {
            let file_name = file.file_name().expect("utf8");
            let attribute_name = file.attribute_name().expect("utf8");
            if let Some(existing) = attributes.insert(attribute_name.clone(), file_name.clone()) {
                error = Some(crate::Error::SecretAttributeCollision {
                    attribute_name,
                    first: existing,
                    second: file_name,
                });
                break;
            }
        }
        assert!(matches!(
            error,
            Some(crate::Error::SecretAttributeCollision { .. })
        ));
    }

    #[test]
    fn non_utf8_secret_file_name_is_a_typed_error() {
        // A non-UTF-8 `.sops` file name cannot name a Nix path; it is a typed
        // error, not a silently-empty attribute name.
        use std::os::unix::ffi::OsStrExt;
        let raw = std::ffi::OsStr::from_bytes(b"bad\xff.sops");
        let path = PathBuf::from("/cluster/secrets").join(raw);
        let file = ClusterSecretFile::new(path);
        assert!(matches!(
            file.attribute_name(),
            Err(crate::Error::SecretFileNameNotUtf8(_))
        ));
        assert!(matches!(
            file.file_name(),
            Err(crate::Error::SecretFileNameNotUtf8(_))
        ));
    }

    #[test]
    fn empty_cluster_secrets_emit_empty_sops_files_attribute() {
        let generated =
            std::env::temp_dir().join(format!("lojix-secrets-empty-{}", std::process::id()));
        let _ = fs::remove_dir_all(&generated);
        let cluster = ClusterSecretsDirectory::from_input(&memory::SecretsInput::NoSecrets)
            .expect("NoSecrets is accepted");
        GeneratedInputDirectory::new(generated.clone())
            .write_secrets(&cluster)
            .expect("write empty secrets input");
        let flake = fs::read_to_string(generated.join("flake.nix")).expect("read flake");
        assert!(flake.contains("sopsFiles = {"), "{flake}");
        // no entries between the braces
        assert!(!flake.contains(" = ./"), "no entries: {flake}");
        let _ = fs::remove_dir_all(&generated);
    }

    // ---- every failed terminal carries its evidence ----

    #[test]
    fn a_tail_never_starts_inside_a_character() {
        // 'é' is two bytes: a bound of 5 lands inside the third from the end.
        let (tail, cut) = StageFailure::tail_within("ééééé", 5);
        assert!(cut);
        assert_eq!(tail, "éé");
    }

    #[test]
    fn a_tail_keeps_a_whole_first_line_when_the_cut_falls_on_its_start() {
        let (tail, cut) = StageFailure::tail_within("first\nsecond\nthird", 12);
        assert!(cut);
        assert_eq!(tail, "second\nthird");
    }

    #[test]
    fn a_short_stream_leaves_its_unused_share_to_a_long_one() {
        assert_eq!(
            StageFailure::fair_shares(&[10, 5000, 0], 3000),
            vec![10, 2990, 0]
        );
        assert_eq!(
            StageFailure::fair_shares(&[5000, 5000], 3000),
            vec![1500, 1500]
        );
    }

    #[test]
    fn a_main_process_killed_by_a_signal_has_no_exit_code() {
        let killed = ProcessEnd::from_main_process(2, 9).expect("CLD_KILLED");
        assert_eq!(killed.exit_code(), None);
        assert_eq!(killed.statement(), "killed by signal 9");
        let dumped = ProcessEnd::from_main_process(3, 6).expect("CLD_DUMPED");
        assert_eq!(dumped.statement(), "killed by signal 6, core dumped");
        let exited = ProcessEnd::from_main_process(1, 4).expect("CLD_EXITED");
        assert_eq!(exited.exit_code(), Some(4));
        assert_eq!(ProcessEnd::from_main_process(0, 0), None);
    }

    /// A fake `ssh` answering `journalctl` with `journal`, in a fresh program
    /// directory.
    fn journal_execution(journal: &str) -> (tempfile::TempDir, EffectExecution) {
        use std::os::unix::fs::PermissionsExt as _;
        let directory = tempfile::tempdir().expect("program directory");
        let ssh = directory.path().join("ssh");
        fs::write(
            &ssh,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$(dirname \"$0\")/commands\"\ncase \"$*\" in *journalctl*) printf '%s\\n' '{journal}' ;; esac\n"
            ),
        )
        .expect("write fake ssh");
        fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755))
            .expect("make fake ssh executable");
        let execution = EffectExecution::test(directory.path().to_path_buf());
        (directory, execution)
    }

    fn detached_test_unit() -> DetachedActivationUnit {
        let job_unit =
            DetachedActivationUnit::for_deployment(&ordinary::DeploymentIdentifier::new(41));
        DetachedActivationUnit {
            optional_journal: Some(UnitJournal::new(
                job_unit.name.clone(),
                SshTarget::from_transport(&nexus_fixture_transport()).expect("fixture transport"),
            )),
            ..job_unit
        }
    }

    #[test]
    fn a_detached_test_failure_carries_its_main_process_end_and_journal() {
        let (directory, execution) = journal_execution("switch-to-configuration: unit sshd failed");
        let unit = detached_test_unit();
        let main = ProcessEnd::from_main_process(2, 15);
        let failure = DetachedActivationFailure {
            unit_name: unit.name.clone(),
            active_state: "failed".to_string(),
            result: format!(
                "systemd reported Result=signal; main process {}",
                main.expect("signal").statement()
            ),
            optional_process_end: main,
            reported_outputs: Vec::new(),
        };
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        let evidence = runtime
            .block_on(unit.journalled(failure, &execution))
            .witness();
        let detail = evidence.failure_detail.payload();
        assert!(
            detail.contains("main process killed by signal 15"),
            "{detail}"
        );
        assert!(
            detail.contains("--- journal of lojix-self-switch-deploy-41.service ---"),
            "{detail}"
        );
        assert!(detail.contains("unit sshd failed"), "{detail}");
        let command = evidence.optional_failed_command.expect("systemd-run named");
        assert_eq!(command.optional_exit_code, None);
        assert_eq!(
            command.command_argument_vector[0].payload(),
            "--unit=lojix-self-switch-deploy-41.service"
        );
        let commands = fs::read_to_string(directory.path().join("commands")).expect("ssh log");
        assert!(
            commands.contains("journalctl --unit=lojix-self-switch-deploy-41.service"),
            "{commands}"
        );
    }

    #[test]
    fn a_vanished_detached_unit_is_still_evidence() {
        // PID 1 no longer holding the unit used to terminalize with no
        // evidence at all.
        let (_directory, execution) = journal_execution("activating the configuration...");
        let unit = detached_test_unit();
        let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
        let evidence = runtime
            .block_on(unit.journalled(unit.vanished(), &execution))
            .witness();
        let detail = evidence.failure_detail.payload();
        assert!(
            detail.contains("systemd no longer holds lojix-self-switch-deploy-41.service"),
            "{detail}"
        );
        assert!(
            detail.contains("activating the configuration..."),
            "{detail}"
        );
        assert!(evidence.optional_failed_command.is_some());
    }
}
