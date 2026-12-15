//! What this process knows of the detached activations it follows, held in
//! memory, per deployment.
//!
//! Two things are known. The first is the observer: one deployment has one
//! observer at a time, and every place that follows a running activation unit
//! (the pipeline that dispatched it, the start of the daemon, and a request
//! that finds the unit still running) starts its observer here, replacing the
//! one before it. An observer is offered only after a successful read of the
//! unit, so the newest is the one known to follow it. The second is the
//! evidence that this process saw the unit running: a settlement records its
//! generation as what runs only when this process saw the activation happen.
//! Both are memory of this process, never durable state: a restarted daemon
//! attaches new observers and has seen nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::task::AbortHandle;

use crate::ActivationRecording;

/// The observer tasks and the sightings of running units, by deployment
/// identifier.
#[derive(Clone, Default)]
pub(crate) struct DetachedObservers {
    known: Arc<Mutex<Known>>,
}

#[derive(Default)]
struct Known {
    observers: BTreeMap<u64, AbortHandle>,
    seen_running: BTreeSet<u64>,
}

/// Starting, ending and counting the observers of deployments, and what is
/// known of their units.
pub(crate) trait RegistersObservers {
    /// Run `observer` as this deployment's observer. The one registered
    /// before it is ended: a new observer is offered only after a successful
    /// read of the unit, so it is the one known to follow it.
    fn start<Observer>(&self, deployment_identifier: u64, observer: Observer)
    where
        Observer: Future<Output = ()> + Send + 'static;

    /// End the deployment's observer and forget that its unit was seen
    /// running. True when an unfinished observer was ended.
    fn abort(&self, deployment_identifier: u64) -> bool;

    /// This process saw the deployment's unit running.
    fn note_running(&self, deployment_identifier: u64);

    /// The deployment's settlement is done, or the deployment is archived:
    /// what was seen of its unit is forgotten.
    fn forget_running(&self, deployment_identifier: u64);

    /// How an activation of this deployment is recorded: `Live` when this
    /// process saw its unit running, `Retained` otherwise.
    fn recording(&self, deployment_identifier: u64) -> ActivationRecording;

    /// How many observers have not finished.
    #[cfg(test)]
    fn running_count(&self) -> usize;
}

trait HoldsKnowledge {
    fn held(&self) -> MutexGuard<'_, Known>;
}

impl HoldsKnowledge for DetachedObservers {
    fn held(&self) -> MutexGuard<'_, Known> {
        // A panic while the knowledge was held leaves it whole: every
        // operation on it is a single insert, remove or lookup.
        self.known
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl RegistersObservers for DetachedObservers {
    fn start<Observer>(&self, deployment_identifier: u64, observer: Observer)
    where
        Observer: Future<Output = ()> + Send + 'static,
    {
        let mut held = self.held();
        // Spawning is synchronous, so the replacement is one step under the
        // lock.
        let replacement = tokio::spawn(observer).abort_handle();
        if let Some(replaced) = held.observers.insert(deployment_identifier, replacement) {
            replaced.abort();
        }
    }

    fn abort(&self, deployment_identifier: u64) -> bool {
        let mut held = self.held();
        held.seen_running.remove(&deployment_identifier);
        match held.observers.remove(&deployment_identifier) {
            Some(handle) => {
                let unfinished = !handle.is_finished();
                handle.abort();
                unfinished
            }
            None => false,
        }
    }

    fn note_running(&self, deployment_identifier: u64) {
        self.held().seen_running.insert(deployment_identifier);
    }

    fn forget_running(&self, deployment_identifier: u64) {
        self.held().seen_running.remove(&deployment_identifier);
    }

    fn recording(&self, deployment_identifier: u64) -> ActivationRecording {
        if self.held().seen_running.contains(&deployment_identifier) {
            ActivationRecording::Live
        } else {
            ActivationRecording::Retained
        }
    }

    #[cfg(test)]
    fn running_count(&self) -> usize {
        self.held()
            .observers
            .values()
            .filter(|handle| !handle.is_finished())
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    /// A task that waits forever and tells when it is dropped.
    fn waiting_observer() -> (
        impl Future<Output = ()> + Send + 'static,
        oneshot::Receiver<()>,
    ) {
        let (ended, drop_witness) = oneshot::channel::<()>();
        // The sender is dropped with the task, which resolves the receiver.
        (
            async move {
                let _ended = ended;
                std::future::pending::<()>().await;
            },
            drop_witness,
        )
    }

    #[tokio::test]
    async fn a_new_observer_replaces_the_registered_one_and_the_replaced_task_ends() {
        let observers = DetachedObservers::default();
        let (first, first_witness) = waiting_observer();
        let (second, second_witness) = waiting_observer();
        observers.start(7, first);
        observers.start(7, second);
        assert!(
            first_witness.await.is_err(),
            "the replaced observer's task is ended"
        );
        assert_eq!(observers.running_count(), 1, "the second one is left");
        let (other, _other_witness) = waiting_observer();
        observers.start(8, other);
        assert_eq!(observers.running_count(), 2);
        assert!(observers.abort(7));
        assert!(
            second_witness.await.is_err(),
            "the one left was the second, and the abort ended it"
        );
        assert_eq!(observers.running_count(), 1);
        assert!(!observers.abort(7));
    }

    #[tokio::test]
    async fn a_unit_seen_running_is_recorded_live_until_it_is_forgotten_or_aborted() {
        let observers = DetachedObservers::default();
        assert_eq!(observers.recording(7), ActivationRecording::Retained);
        observers.note_running(7);
        assert_eq!(observers.recording(7), ActivationRecording::Live);
        assert_eq!(observers.recording(8), ActivationRecording::Retained);
        observers.forget_running(7);
        assert_eq!(observers.recording(7), ActivationRecording::Retained);
        observers.note_running(7);
        observers.abort(7);
        assert_eq!(observers.recording(7), ActivationRecording::Retained);
    }
}
