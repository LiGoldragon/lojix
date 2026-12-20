//! One typed Nexus exchange shared by both command-line clients.

use nexus_querying::{AsyncQueryingConnection, Patience};
use signal::{Contracted, Delivery, Dispatch, FrameCapacity, Restorable, Signal, Signalizable};

use crate::Result;
use crate::exchange::{FrameProgressDeadline, FrameProgressTiming as _};

pub struct SocketExchange {
    socket_path: String,
    frame_progress_deadline: FrameProgressDeadline,
}

/// The querying process supplies its socket and frame progress bound before
/// connecting. Each answer is handed on until the Nexus explicitly completes
/// the exchange; EOF before that is not completion.
pub trait NexusSocket: Sized {
    #[cfg(feature = "datom")]
    fn for_environment(variable: &str) -> Result<Self>;

    fn at_path(socket_path: String, frame_progress_deadline: FrameProgressDeadline) -> Self;

    fn exchange<Query, Response>(
        &self,
        request: Query,
        each: &mut dyn FnMut(Response) -> Result<()>,
    ) -> Result<()>
    where
        Query: Contracted,
        Dispatch<Query>: Signalizable,
        Delivery<Response>: rkyv::Archive,
        Signal<Delivery<Response>>: Restorable<Delivery<Response>>;
}

impl NexusSocket for SocketExchange {
    #[cfg(feature = "datom")]
    fn for_environment(variable: &str) -> Result<Self> {
        use crate::Error;

        let socket_path = std::env::var(variable)
            .map_err(|_| Error::MissingRuntimeConfiguration(variable.to_owned()))?;
        if socket_path.is_empty() {
            return Err(Error::MissingRuntimeConfiguration(variable.to_owned()));
        }
        Ok(Self::at_path(
            socket_path,
            FrameProgressDeadline::from_launcher()?,
        ))
    }

    fn at_path(socket_path: String, frame_progress_deadline: FrameProgressDeadline) -> Self {
        Self {
            socket_path,
            frame_progress_deadline,
        }
    }

    fn exchange<Query, Response>(
        &self,
        request: Query,
        each: &mut dyn FnMut(Response) -> Result<()>,
    ) -> Result<()>
    where
        Query: Contracted,
        Dispatch<Query>: Signalizable,
        Delivery<Response>: rkyv::Archive,
        Signal<Delivery<Response>>: Restorable<Delivery<Response>>,
    {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let stream = tokio::net::UnixStream::connect(&self.socket_path).await?;
                let patience = Patience::Progress(self.frame_progress_deadline.duration());
                let greeted =
                    AsyncQueryingConnection::greeted(stream, patience, FrameCapacity::default())
                        .await?;
                let mut exchange = greeted.open(request).await?;
                while let Some(response) = exchange.next_answer().await? {
                    each(response)?;
                }
                Ok(())
            })
    }
}
