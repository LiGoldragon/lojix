//! The detached-activation observers this process runs, held in memory.
//!
//! One deployment has one observer at a time. Every place that follows a
//! running activation unit (the pipeline that dispatched it, the start of the
//! daemon, and a request that finds the unit still running) starts its
//! observer here, and a deployment that already has an unfinished observer
//! keeps it. An observer is memory of this process, never durable state: a
//! restarted daemon attaches new ones.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::task::AbortHandle;

/// The running observer tasks, by deployment identifier.
#[derive(Clone, Default)]
pub(crate) struct DetachedObservers {
    observers: Arc<Mutex<BTreeMap<u64, AbortHandle>>>,
}

/// Starting, ending and counting the observers of deployments.
pub(crate) trait RegistersObservers {
    /// Run `observer` as this deployment's observer, unless the deployment
    /// already has one that has not finished. True when it was started; when
    /// it was not, the observer is dropped unrun.
    fn start<Observer>(&self, deployment_identifier: u64, observer: Observer) -> bool
    where
        Observer: Future<Output = ()> + Send + 'static;

    /// End the deployment's observer. True when an unfinished one was ended.
    fn abort(&self, deployment_identifier: u64) -> bool;

    /// How many observers have not finished.
    #[cfg(test)]
    fn running_count(&self) -> usize;
}

trait HoldsObservers {
    fn held(&self) -> MutexGuard<'_, BTreeMap<u64, AbortHandle>>;
}

impl HoldsObservers for DetachedObservers {
    fn held(&self) -> MutexGuard<'_, BTreeMap<u64, AbortHandle>> {
        // A panic while the map was held leaves it whole: every operation on
        // it is a single insert, remove or lookup.
        self.observers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl RegistersObservers for DetachedObservers {
    fn start<Observer>(&self, deployment_identifier: u64, observer: Observer) -> bool
    where
        Observer: Future<Output = ()> + Send + 'static,
    {
        let mut held = self.held();
        held.retain(|_, handle| !handle.is_finished());
        if held.contains_key(&deployment_identifier) {
            return false;
        }
        // Spawning is synchronous, so the check and the registration are one
        // step under the lock.
        held.insert(deployment_identifier, tokio::spawn(observer).abort_handle());
        true
    }

    fn abort(&self, deployment_identifier: u64) -> bool {
        match self.held().remove(&deployment_identifier) {
            Some(handle) => {
                let unfinished = !handle.is_finished();
                handle.abort();
                unfinished
            }
            None => false,
        }
    }

    #[cfg(test)]
    fn running_count(&self) -> usize {
        self.held()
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
    async fn a_deployment_keeps_the_one_observer_it_has() {
        let observers = DetachedObservers::default();
        let (first, _first_witness) = waiting_observer();
        let (second, second_witness) = waiting_observer();
        assert!(observers.start(7, first));
        assert!(!observers.start(7, second), "a second observer is refused");
        assert!(
            second_witness.await.is_err(),
            "the refused observer is dropped unrun"
        );
        let (other, _other_witness) = waiting_observer();
        assert!(observers.start(8, other));
        assert_eq!(observers.running_count(), 2);
    }

    #[tokio::test]
    async fn an_ended_observer_is_replaced_and_an_abort_ends_the_task() {
        let observers = DetachedObservers::default();
        assert!(observers.start(7, async {}));
        // The finished observer is not counted and does not hold the place.
        let (second, witness) = waiting_observer();
        tokio::task::yield_now().await;
        assert!(observers.start(7, second));
        assert!(observers.abort(7));
        assert!(witness.await.is_err());
        assert_eq!(observers.running_count(), 0);
        assert!(!observers.abort(7));
    }
}
