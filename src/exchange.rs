//! Startup-supplied transport bounds and the typed Nexus answering seam.

use std::future::{Future, pending, ready};
use std::num::NonZeroU64;
use std::time::Duration;

use futures_util::{Stream, StreamExt, future::Either};
use nexus_serving::{AsyncExchangeEnd, AsyncServingConnection};
use signal::{Contracted, Delivery, Dispatch, FrameCapacity, Restorable, Signal, Signalizable};
use tokio::net::UnixStream;
use tokio::sync::oneshot;

use crate::{Error, Result, ingress::ExchangeStartup};

#[derive(Clone, Copy, Debug)]
pub struct FrameProgressDeadline(Duration);

pub trait FrameProgressTiming: Sized {
    fn from_startup(startup: ExchangeStartup) -> Result<Self>;
    #[cfg(feature = "datom")]
    fn from_launcher() -> Result<Self>;
    fn duration(self) -> Duration;
}

impl FrameProgressTiming for FrameProgressDeadline {
    fn from_startup(startup: ExchangeStartup) -> Result<Self> {
        let milliseconds = startup.frame_progress_milliseconds.0;
        let duration = u64::try_from(milliseconds)
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(Error::InvalidFrameProgressDeadline(milliseconds))?;
        Ok(Self(Duration::from_millis(duration.get())))
    }

    #[cfg(feature = "datom")]
    fn from_launcher() -> Result<Self> {
        use crate::{Budgeted as _, Ingress};
        use datom_codec::{Actualizing as _, Potential};

        let name = include_str!("../data/exchange-startup-environment").trim_ascii_end();
        let datum = std::env::var(name).map_err(|error| match error {
            std::env::VarError::NotPresent => Error::MissingRuntimeConfiguration(name.into()),
            error => Error::DatomRequestText(format!("{name}: {error}")),
        })?;
        let startup = Potential::<ExchangeStartup>::from(datum)
            .actualize(&mut Ingress::budget())
            .map_err(|fault| Error::DatomRequestText(format!("{name}: {fault:?}")))?;
        Self::from_startup(startup)
    }

    fn duration(self) -> Duration {
        self.0
    }
}

pub(crate) trait ServingAnswers {
    async fn serve<Query, Response, Answering, Answers>(
        self,
        socket: &mut UnixStream,
        answer: impl FnOnce(Query) -> Answering,
    ) -> Result<AsyncExchangeEnd>
    where
        Query: Contracted,
        Dispatch<Query>: rkyv::Archive,
        Signal<Dispatch<Query>>: Restorable<Dispatch<Query>>,
        Delivery<Response>: Signalizable,
        Answering: Future<Output = Answers>,
        Answers: Stream<Item = Result<Response>>;
}

impl ServingAnswers for FrameProgressDeadline {
    async fn serve<Query, Response, Answering, Answers>(
        self,
        socket: &mut UnixStream,
        answer: impl FnOnce(Query) -> Answering,
    ) -> Result<AsyncExchangeEnd>
    where
        Query: Contracted,
        Dispatch<Query>: rkyv::Archive,
        Signal<Dispatch<Query>>: Restorable<Dispatch<Query>>,
        Delivery<Response>: Signalizable,
        Answering: Future<Output = Answers>,
        Answers: Stream<Item = Result<Response>>,
    {
        let exchange =
            AsyncServingConnection::greeted(socket, self.duration(), FrameCapacity::default())
                .await?;
        let (failed, failure) = oneshot::channel();
        let serving = exchange.exchange(|query| async {
            answer(query)
                .await
                .scan(Some(failed), |failure, answer| match answer {
                    Ok(answer) => Either::Left(ready(Some(answer))),
                    Err(error) => {
                        if let Some(failure) = failure.take() {
                            let _ = failure.send(error);
                        }
                        // A failed handler must not send a false End(Completed).
                        // The error wins the outer select and drops the exchange.
                        Either::Right(pending())
                    }
                })
        });
        tokio::select! {
            biased;
            error = async { match failure.await { Ok(error) => error, Err(_) => pending().await } } => Err(error),
            end = serving => Ok(end?),
        }
    }
}
