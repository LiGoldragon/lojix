//! The owner's `Archive`: ending an Activating deployment no pipeline of this
//! daemon runs. A same-host activation whose unit PID 1 no longer holds ends
//! with the terminal the code defines for a vanished unit, and one whose unit
//! PID 1 holds ended ends by its result, as the start settles it. Any other
//! Activating job ends, as the owner's word, with the interrupted terminal.
//! Nothing is activated, copied, built or read from a journal or a node; the
//! one outside call is asking PID 1 what it holds of a unit, and an ended
//! unit's receipt is released afterwards.

use crate::runtime_model as memory;
use crate::schema_runtime::{
    ActivationCommitting as _, ArchivedHomesTerminal as _, DeployJobResuming as _,
    DetachedActivation as _, DetachedActivationOutcome, DetachedActivationUnit,
    InterruptedActivation as _,
};
use crate::{
    ActivationWitness, DeploymentLedger as _, DurableStore as _, Payload as _, StateMarking as _,
    Store, StoreIntegrity as _,
};
use std::collections::BTreeSet;

/// What PID 1 holds of a unit: the unit's outcome, as the observer classifies
/// it, and the connection that read it, over which the receipt of an ended
/// unit is released. A fixed answer of a focused test has no connection.
#[derive(Clone)]
pub(crate) struct HeldUnit {
    pub(crate) outcome: DetachedActivationOutcome,
    pub(crate) optional_connection: Option<zbus::Connection>,
}

/// Asking PID 1 what it holds of a detached activation unit. Production asks
/// systemd over the system bus; a focused test gives a fixed answer.
pub(crate) trait ActivationUnitLookup {
    /// `Ok(None)` exactly when GetUnit says the unit is not there,
    /// `Ok(Some(held))` with the unit's outcome when PID 1 holds it, and `Err`
    /// when PID 1 could not be asked.
    fn held(
        &self,
        unit: &DetachedActivationUnit,
    ) -> impl std::future::Future<Output = std::result::Result<Option<HeldUnit>, String>> + Send;
}

/// PID 1 itself, asked through the same GetUnit lookup and the same proxies
/// the observer reads a unit through.
pub(crate) struct SystemdUnitLookup;

impl ActivationUnitLookup for SystemdUnitLookup {
    async fn held(
        &self,
        unit: &DetachedActivationUnit,
    ) -> std::result::Result<Option<HeldUnit>, String> {
        let connection = zbus::Connection::system()
            .await
            .map_err(|error| error.to_string())?;
        let Some(proxies) = unit.unit_proxy(&connection).await? else {
            return Ok(None);
        };
        Ok(Some(HeldUnit {
            outcome: unit.classify(&proxies).await,
            optional_connection: Some(connection),
        }))
    }
}

/// Archiving one non-terminal Activating deployment that no pipeline of this
/// daemon runs: a same-host activation whose unit is gone or has ended, or any
/// other activation as the owner's word. Every refusal is typed and changes
/// nothing; the one write is the commit of the terminal, with the generation
/// of a succeeded host activation, made under the settlement gate.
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
        if job.deploy_job_phase != memory::DeployJobPhase::Activating {
            return self.archive_rejection(Reason::NotSameHostActivation);
        }
        // A pipeline of this process may have persisted Activating and not yet
        // registered its unit with PID 1: the unit's absence then proves nothing.
        if running.contains(crate::Payload::payload(&request.deployment_identifier)) {
            return self.archive_rejection(Reason::DeploymentPipelineRunning);
        }
        let mut activation = None;
        let mut released = None;
        let terminal = match job.detached_activation_unit(daemon_host) {
            Some(unit) => {
                let outcome = match units.held(&unit).await {
                    Ok(None) => DetachedActivationOutcome::Failed(unit.vanished()),
                    Ok(Some(held)) => match held.outcome {
                        // The unit ended: its result settles it, as the start
                        // settles a unit it finds ended. No journal is read.
                        ended @ (DetachedActivationOutcome::Succeeded
                        | DetachedActivationOutcome::Failed(_)) => {
                            released = held
                                .optional_connection
                                .map(|connection| (unit.clone(), connection));
                            ended
                        }
                        DetachedActivationOutcome::Running
                        | DetachedActivationOutcome::Missing
                        | DetachedActivationOutcome::Unreadable => {
                            return self.archive_rejection(Reason::ActivationUnitHeld);
                        }
                    },
                    Err(_) => return self.archive_rejection(Reason::ActivationUnitUnreadable),
                };
                let Some(terminal) = DetachedActivationUnit::terminal_outcome(Some(outcome)) else {
                    return self.archive_rejection(Reason::InternalError);
                };
                if matches!(terminal, memory::DeploymentTerminal::Succeeded)
                    && job.is_persisted_host_activate_now()
                {
                    let Some(record) = job.activation_record() else {
                        return self.archive_rejection(Reason::InternalError);
                    };
                    activation = Some(record);
                }
                terminal
            }
            // No unit to follow and no pipeline running it: the owner's word
            // ends it, with no read of anything.
            None => memory::DeploymentTerminal::Failed(memory::DeploymentFailure::interrupted(
                "archived by the owner",
                None,
            )),
        };
        let identifier = *crate::Payload::payload(&request.deployment_identifier);
        // A settlement still in flight commits under the same gate: the
        // second to commit finds the terminal and writes nothing.
        let Ok(gate) = self.settlement_gate(identifier) else {
            return self.archive_rejection(Reason::InternalError);
        };
        let Ok(_settling) = gate.try_lock() else {
            return self.archive_rejection(Reason::DeploymentPipelineRunning);
        };
        let Ok(records) = self.records::<memory::DeploymentRecord>() else {
            return self.archive_rejection(Reason::InternalError);
        };
        if records.iter().any(|record| {
            record.deployment_identifier == request.deployment_identifier
                && record.optional_deployment_terminal.is_some()
        }) {
            return self.archive_rejection(Reason::AlreadyTerminal);
        }
        let terminal = if let Some(host) = &activation {
            match self.archived_homes_terminal(&job, host) {
                Ok(terminal) => terminal,
                Err(_) => return self.archive_rejection(Reason::InternalError),
            }
        } else {
            terminal
        };
        // The end was found already there, as the start finds one.
        match self.commit_activation(identifier, activation, ActivationWitness::Found, terminal) {
            Ok(deployment_record) => {
                if let Some((unit, connection)) = released {
                    // The release of PID 1's receipt waits on PID 1, with no
                    // deadline of its own: nothing waits on it.
                    tokio::spawn(async move { unit.clean(&connection).await });
                }
                match deployment_record.optional_terminal_marker.as_ref() {
                    Some(marker) => memory::MetaEgress::Archived(memory::AppliedArchive {
                        state_marker: marker.payload().clone(),
                        deployment_record,
                    }),
                    None => self.archive_rejection(Reason::InternalError),
                }
            }
            Err(_) => self.archive_rejection(Reason::InternalError),
        }
    }

    fn archive_rejection(&self, reason: memory::ArchiveRejectionReason) -> memory::MetaEgress {
        memory::MetaEgress::ArchiveRejected(self.refuse(reason))
    }
}
