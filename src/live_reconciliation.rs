//! The owner's `Reconcile`: bringing the live set to what a host activation
//! left running on its node. A detached switch can fail late, after the
//! profile, the boot entries and the Home have changed; its failed terminal is
//! true and stays, and the live set must still say what the node runs. And a
//! generation staged for the next boot by an older daemon stays BootPending
//! after a later activation took the profile and the boot loader. The owner
//! names the deployment, the closure it activated, the route to the node and
//! the places on the node that show it. Lojix takes the closure only when its
//! own records bind it to the deployment: the failed receipt names that
//! closure's switch, or the deployment's recorded Current generation is that
//! closure. It reads each place on its own, and records the generation Current
//! only when the node runs the closure and the system profile holds it, as an
//! `ActivateNow` that ended would have left them; it ends the BootPendings
//! staged before it only when the boot loader starts the closure next; each
//! Home is reported beside them. The deployment record, its terminal and its
//! markers are never written, and nothing on the node is changed.

use crate::inspected_text::{NixStorePath, StoreItemShape as _};
use crate::runtime_model as memory;
use crate::schema_runtime::{
    EffectExecution, NodeObservationRead, NodeObserving as _, ObservedNode, SwitchActionWord as _,
    SystemSwitchCommand as _,
};
use crate::{
    DeploymentLedger as _, DeploymentSuperseding as _, DurableStore as _, GenerationLedger as _,
    NextBoot, Payload as _, ReconciliationCommit, Store,
};

/// Reconciling one deployment's host activation with its node.
pub(crate) trait LiveReconciling {
    async fn reconcile_live(
        &self,
        request: memory::ReconcileRequest,
        execution: &EffectExecution,
    ) -> memory::MetaEgress;

    fn reconciliation_rejection(
        &self,
        reason: memory::ReconcileRejectionReason,
        optional_node_observation: Option<memory::NodeObservation>,
    ) -> memory::MetaEgress;
}

/// What a deployment record says of its own activation.
trait ActivationRecordReading {
    /// A host `ActivateNow` that ended: failed at its activation, or
    /// succeeded. The one kind of record a reconciliation takes.
    fn is_ended_live_activation(&self) -> bool;

    /// Whether the record's failure evidence names the switch of `closure`:
    /// the evidence Lojix wrote of the activation it dispatched, the command
    /// that failed or the journal of the unit that ran it.
    fn names_switch_of(&self, closure: &memory::ClosurePath) -> bool;
}

impl ActivationRecordReading for memory::DeploymentRecord {
    fn is_ended_live_activation(&self) -> bool {
        let identity = &self.deployment_request_identity;
        matches!(
            identity.deployment_environment,
            memory::DeploymentEnvironment::HostEnvironment
        ) && matches!(
            identity.requested_deployment_action,
            memory::RequestedDeploymentAction::Host(memory::HostDeployAction::ActivateNow)
        ) && matches!(
            identity.activation_effect,
            memory::ActivationEffect::LiveActivation
        ) && matches!(
            &self.optional_deployment_terminal,
            Some(memory::DeploymentTerminal::Succeeded)
                | Some(memory::DeploymentTerminal::Failed(
                    memory::DeploymentFailure {
                        deployment_failure_stage: memory::DeploymentFailureStage::Activate,
                        ..
                    }
                ))
        )
    }

    fn names_switch_of(&self, closure: &memory::ClosurePath) -> bool {
        let Some(memory::DeploymentTerminal::Failed(failure)) = &self.optional_deployment_terminal
        else {
            return false;
        };
        let Some(evidence) = &failure.optional_failure_evidence else {
            return false;
        };
        let Some(word) = memory::HostDeployAction::ActivateNow.switch_action_word() else {
            return false;
        };
        let switch = closure.payload().as_str().switch_command(word);
        evidence.failure_detail.payload().contains(&switch)
            || evidence
                .optional_failed_command
                .as_ref()
                .is_some_and(|command| {
                    command
                        .command_argument_vector
                        .iter()
                        .any(|argument| argument.payload().contains(&switch))
                })
    }
}

/// Whether the places a request names can be read as given.
trait ObservationSourceChecking {
    /// Every place is an absolute path with no parent step and no control
    /// character, and the closure is a canonical store-item root.
    fn is_readable_source(&self) -> bool;
}

impl ObservationSourceChecking for memory::ReconcileRequest {
    fn is_readable_source(&self) -> bool {
        let source = &self.node_observation_source;
        let place = |path: &str| {
            path.starts_with('/')
                && !path.chars().any(char::is_control)
                && !path.split('/').any(|step| step == "..")
        };
        NixStorePath::from(self.closure_path.payload().as_str()).is_canonical_item_root()
            && place(source.running_system_link.payload())
            && place(source.system_profile_link.payload())
            && place(source.boot_loader_directory.payload())
            && place(source.firmware_variable_directory.payload())
            && source
                .home_link_vector
                .iter()
                .all(|home| place(home.home_link_path.payload()))
    }
}

impl LiveReconciling for Store {
    async fn reconcile_live(
        &self,
        request: memory::ReconcileRequest,
        execution: &EffectExecution,
    ) -> memory::MetaEgress {
        use memory::ReconcileRejectionReason as Reason;
        let Ok(records) = self.records::<memory::DeploymentRecord>() else {
            return self.reconciliation_rejection(Reason::InternalError, None);
        };
        if !records.iter().any(|record| {
            record.deployment_request_identity.cluster_name == request.cluster_name
                && record.deployment_request_identity.node_name == request.node_name
        }) {
            return self.reconciliation_rejection(Reason::NodeUnknown, None);
        }
        let Some(record) = records
            .iter()
            .find(|record| record.deployment_identifier == request.deployment_identifier)
            .cloned()
        else {
            return self.reconciliation_rejection(Reason::DeploymentUnknown, None);
        };
        if record.deployment_request_identity.cluster_name != request.cluster_name
            || record.deployment_request_identity.node_name != request.node_name
        {
            return self.reconciliation_rejection(Reason::NodeMismatch, None);
        }
        if !record.is_ended_live_activation() {
            return self.reconciliation_rejection(Reason::NotLiveActivation, None);
        }
        let Ok(live) = self.records::<memory::LiveGeneration>() else {
            return self.reconciliation_rejection(Reason::InternalError, None);
        };
        let recorded: Vec<&memory::LiveGeneration> = live
            .iter()
            .filter(|generation| generation.deployment_identifier == record.deployment_identifier)
            .collect();
        // The closure is the deployment's by Lojix's own record of it: the
        // failed receipt names its switch, or the recorded generation is it.
        let bound = record.names_switch_of(&request.closure_path)
            || recorded
                .iter()
                .any(|generation| generation.closure_path == request.closure_path);
        if !bound {
            return self.reconciliation_rejection(Reason::ClosureUnbound, None);
        }
        let current_of_the_closure = |generation: &&memory::LiveGeneration| {
            generation.generation_slot == memory::GenerationSlot::Current
                && generation.closure_path == request.closure_path
        };
        if !recorded.is_empty() && !recorded.iter().all(current_of_the_closure) {
            return self.reconciliation_rejection(Reason::GenerationRecorded, None);
        }
        let deployment = *record.deployment_identifier.payload();
        if records
            .iter()
            .any(|known| known.supersedes(&request.cluster_name, &request.node_name, deployment))
        {
            return self.reconciliation_rejection(Reason::DeploymentSuperseded, None);
        }
        match self.deploy_jobs_holding_node(&request.cluster_name, &request.node_name) {
            Ok(jobs) if jobs.is_empty() => {}
            Ok(_) => return self.reconciliation_rejection(Reason::DeploymentInFlight, None),
            Err(_) => return self.reconciliation_rejection(Reason::InternalError, None),
        }
        if !request.is_readable_source() {
            return self.reconciliation_rejection(Reason::ObservationSourceInvalid, None);
        }
        let Ok(read) = NodeObservationRead::for_request(&request) else {
            return self.reconciliation_rejection(Reason::ObservationSourceInvalid, None);
        };
        let node_observation = match read.observe(execution).await {
            ObservedNode::Read(observation) => observation,
            ObservedNode::Unreached(observation) => {
                return self.reconciliation_rejection(Reason::NodeUnreadable, Some(observation));
            }
        };
        if node_observation.running_system != memory::LinkReading::Closure
            || node_observation.system_profile != memory::LinkReading::Closure
        {
            return self.reconciliation_rejection(Reason::ClosureNotLive, Some(node_observation));
        }
        let next_boot = match node_observation.boot_selection.selected_system {
            memory::LinkReading::Closure => NextBoot::TheClosure,
            memory::LinkReading::Other(_) | memory::LinkReading::Unreadable(_) => {
                NextBoot::Unconfirmed
            }
        };
        let identity = &record.deployment_request_identity;
        let generation = memory::LiveGeneration {
            deployment_identifier: record.deployment_identifier.clone(),
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: identity.cluster_name.clone(),
            node_name: identity.node_name.clone(),
            deployment_environment: identity.deployment_environment.clone(),
            generation_artifact: identity.generation_artifact,
            activation_effect: identity.activation_effect,
            generation_slot: memory::GenerationSlot::Current,
            closure_path: request.closure_path.clone(),
            // The record keeps the revision and no flake reference: the
            // reconciled generation names none rather than one it was not
            // given.
            source_revision_record: memory::SourceRevisionRecord {
                source_revision_policy: identity.source_revision_policy,
                requested_ref: memory::FlakeReference::from(""),
                resolved_ref: memory::FlakeReference::from(""),
                string: identity
                    .optional_immutable_revision
                    .as_ref()
                    .map(|revision| revision.payload().clone())
                    .unwrap_or_default(),
            },
        };
        let root = memory::GcRoot {
            generation_identifier: record.generation_identifier.clone(),
            cluster_name: identity.cluster_name.clone(),
            node_name: identity.node_name.clone(),
            generation_slot: memory::GenerationSlot::Current,
            closure_path: request.closure_path.clone(),
            optional_pin_label: None,
        };
        let projected = memory::Generation {
            generation_identifier: generation.generation_identifier.clone(),
            deployment_identifier: generation.deployment_identifier.clone(),
            cluster_name: generation.cluster_name.clone(),
            node_name: generation.node_name.clone(),
            generation_artifact: generation.generation_artifact,
            activation_effect: generation.activation_effect,
            generation_slot: generation.generation_slot,
            closure_path: generation.closure_path.clone(),
            optional_immutable_revision: identity.optional_immutable_revision.clone(),
        };
        let refusal =
            |reason| self.reconciliation_rejection(reason, Some(node_observation.clone()));
        match self.record_reconciliation(generation, root, next_boot) {
            Ok(ReconciliationCommit::Recorded(demoted)) => {
                let demoted_text: Vec<String> = demoted
                    .iter()
                    .map(|identifier| identifier.to_string())
                    .collect();
                eprintln!(
                    "lojix-nexus: Reconciled.{{ {} {} {} {} [ {} ] }}",
                    request.cluster_name.payload(),
                    request.node_name.payload(),
                    request.deployment_identifier.payload(),
                    request.closure_path.payload(),
                    demoted_text.join(" "),
                );
                memory::MetaEgress::Reconciled(memory::AppliedReconciliation {
                    deployment_record: record,
                    generation: projected,
                    node_observation,
                    demoted_generation_vector: demoted
                        .into_iter()
                        .map(memory::GenerationIdentifier::from)
                        .collect(),
                    state_marker: memory::StateMarker::from(self.commit_sequence().unwrap_or(0)),
                })
            }
            Ok(ReconciliationCommit::GenerationRecorded) => refusal(Reason::GenerationRecorded),
            Ok(ReconciliationCommit::DeploymentInFlight) => refusal(Reason::DeploymentInFlight),
            Ok(ReconciliationCommit::DeploymentSuperseded) => refusal(Reason::DeploymentSuperseded),
            Err(_) => refusal(Reason::InternalError),
        }
    }

    fn reconciliation_rejection(
        &self,
        reason: memory::ReconcileRejectionReason,
        optional_node_observation: Option<memory::NodeObservation>,
    ) -> memory::MetaEgress {
        memory::MetaEgress::ReconcileRejected(memory::RejectedReconciliation {
            reconcile_rejection_reason: reason,
            optional_node_observation,
            state_marker: memory::StateMarker::from(self.commit_sequence().unwrap_or(0)),
        })
    }
}
