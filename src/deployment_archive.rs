//! The owner's `Archive`: ending a same-host activation whose unit PID 1 no
//! longer holds, with the terminal the code already defines for a vanished
//! unit. Nothing is activated, copied, built, cleaned or read from a journal;
//! the one outside call is asking PID 1 whether it holds the unit.

use crate::runtime_model as memory;
use crate::schema_runtime::{
    DeployJobResuming as _, DetachedActivation as _, DetachedActivationOutcome,
    DetachedActivationUnit, DetachedObserving as _, Watch,
};
use crate::{DeploymentLedger as _, DurableStore as _, Store};
use std::collections::BTreeSet;

/// Asking PID 1 whether it holds a detached activation unit. Production asks
/// systemd over the system bus; a focused test gives a fixed answer.
pub(crate) trait ActivationUnitLookup {
    /// `Ok(true)` when PID 1 holds the unit, `Ok(false)` exactly when GetUnit
    /// says it is not there, and `Err` when PID 1 could not be asked.
    fn holds(
        &self,
        unit: &DetachedActivationUnit,
    ) -> impl std::future::Future<Output = std::result::Result<bool, String>> + Send;
}

/// PID 1 itself, asked through the same GetUnit lookup start uses.
pub(crate) struct SystemdUnitLookup;

impl ActivationUnitLookup for SystemdUnitLookup {
    async fn holds(&self, unit: &DetachedActivationUnit) -> std::result::Result<bool, String> {
        let connection = zbus::Connection::system()
            .await
            .map_err(|error| error.to_string())?;
        unit.unit_proxy(&connection)
            .await
            .map(|proxy| proxy.is_some())
    }
}

/// Asking PID 1 whether a deploy job's unit has ended or is gone, so that the
/// job no longer holds its node. Production asks systemd over the system bus;
/// a focused test gives a fixed answer.
pub(crate) trait ActivationUnitRelease {
    /// True when the unit ended or PID 1 does not hold it. False when it is
    /// running, or when PID 1 could not be read.
    fn released(
        &self,
        unit: &DetachedActivationUnit,
    ) -> impl std::future::Future<Output = bool> + Send;
}

/// How the daemon reaches PID 1's bus. Production connects to the system bus;
/// a focused test connects to a private broker.
pub(crate) trait SystemBusConnecting {
    fn connect(
        &self,
    ) -> impl std::future::Future<Output = std::result::Result<zbus::Connection, String>> + Send;
}

/// The host's system bus.
pub(crate) struct SystemBus;

impl SystemBusConnecting for SystemBus {
    async fn connect(&self) -> std::result::Result<zbus::Connection, String> {
        zbus::Connection::system()
            .await
            .map_err(|error| error.to_string())
    }
}

/// PID 1 itself, read once through the observer's own first read.
pub(crate) struct SystemdUnitRelease<Bus>(pub(crate) Bus);

impl<Bus: SystemBusConnecting + Sync> ActivationUnitRelease for SystemdUnitRelease<Bus> {
    async fn released(&self, unit: &DetachedActivationUnit) -> bool {
        let (Ok(asking), Ok(listening)) = (self.0.connect().await, self.0.connect().await) else {
            return false;
        };
        let Ok(mut observer) = unit
            .prepare_observer_on_connections(asking, listening, Watch::Broken)
            .await
        else {
            return false;
        };
        matches!(
            observer.initial_outcome().await,
            Ok(None
                | Some(
                    DetachedActivationOutcome::Succeeded
                        | DetachedActivationOutcome::Failed(_)
                        | DetachedActivationOutcome::Missing
                ))
        )
    }
}

/// Archiving one non-terminal deployment whose same-host activation unit is
/// gone. Every refusal is typed and changes nothing; the one write is the
/// store's own terminal transition.
pub(crate) trait DeploymentArchiving {
    async fn archive_deployment(
        &self,
        request: memory::ArchiveRequest,
        daemon_host: &memory::NodeName,
        running: &BTreeSet<u64>,
        units: &impl ActivationUnitLookup,
    ) -> memory::MetaEgress;

    fn archive_rejection(&self, reason: memory::ArchiveRejectionReason) -> memory::MetaEgress;
}

impl DeploymentArchiving for Store {
    async fn archive_deployment(
        &self,
        request: memory::ArchiveRequest,
        daemon_host: &memory::NodeName,
        running: &BTreeSet<u64>,
        units: &impl ActivationUnitLookup,
    ) -> memory::MetaEgress {
        use memory::ArchiveRejectionReason as Reason;
        let Ok(records) = self.records::<memory::DeploymentRecord>() else {
            return self.archive_rejection(Reason::InternalError);
        };
        if !records.iter().any(|record| {
            record.deployment_request_identity.cluster_name == request.cluster_name
                && record.deployment_request_identity.node_name == request.node_name
        }) {
            return self.archive_rejection(Reason::NodeUnknown);
        }
        let Some(record) = records
            .into_iter()
            .find(|record| record.deployment_identifier == request.deployment_identifier)
        else {
            return self.archive_rejection(Reason::DeploymentUnknown);
        };
        if record.deployment_request_identity.cluster_name != request.cluster_name
            || record.deployment_request_identity.node_name != request.node_name
        {
            return self.archive_rejection(Reason::NodeMismatch);
        }
        if record.optional_deployment_terminal.is_some() {
            return self.archive_rejection(Reason::AlreadyTerminal);
        }
        let Ok(jobs) = self.deploy_jobs() else {
            return self.archive_rejection(Reason::InternalError);
        };
        let Some(job) = jobs
            .into_iter()
            .find(|job| job.deployment_identifier == request.deployment_identifier)
        else {
            return self.archive_rejection(Reason::NoDurableJob);
        };
        let Some(unit) = job.detached_activation_unit(daemon_host) else {
            return self.archive_rejection(Reason::NotSameHostActivation);
        };
        // A pipeline of this process may have persisted Activating and not yet
        // registered its unit with PID 1: the unit's absence then proves nothing.
        if running.contains(crate::Payload::payload(&request.deployment_identifier)) {
            return self.archive_rejection(Reason::DeploymentPipelineRunning);
        }
        match units.holds(&unit).await {
            Ok(false) => {}
            Ok(true) => return self.archive_rejection(Reason::ActivationUnitHeld),
            Err(_) => return self.archive_rejection(Reason::ActivationUnitUnreadable),
        }
        let Some(terminal) = DetachedActivationUnit::terminal_outcome(Some(
            DetachedActivationOutcome::Failed(unit.vanished()),
        )) else {
            return self.archive_rejection(Reason::InternalError);
        };
        let identifier = *crate::Payload::payload(&request.deployment_identifier);
        match self.terminalize_deployment(identifier, terminal) {
            Ok(deployment_record) => memory::MetaEgress::Archived(memory::AppliedArchive {
                deployment_record,
                state_marker: memory::StateMarker::from(self.commit_sequence().unwrap_or(0)),
            }),
            Err(_) => self.archive_rejection(Reason::InternalError),
        }
    }

    fn archive_rejection(&self, reason: memory::ArchiveRejectionReason) -> memory::MetaEgress {
        memory::MetaEgress::ArchiveRejected(memory::RejectedArchive {
            archive_rejection_reason: reason,
            state_marker: memory::StateMarker::from(self.commit_sequence().unwrap_or(0)),
        })
    }
}
