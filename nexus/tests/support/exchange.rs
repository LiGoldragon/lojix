use std::os::unix::net::UnixStream;
use std::path::Path;

use datom_codec::{Actualizing as _, Potential};
use lojix::exchange::{FrameProgressDeadline, FrameProgressTiming as _};
use lojix::ingress::ExchangeStartup;
use lojix::{Budgeted as _, Ingress};
use nexus_exchange::ExchangeError;
use nexus_querying::{Patience, Querying, QueryingConnection};
use signal::{
    Conclusion, Contracted, Delivery, Dispatch, FrameCapacity, Restorable, Signal, Signalizable,
};

pub fn launch_datum(runtime: &Path, state: &Path, readiness: &str) -> String {
    format!(
        "{{ {{ «{}» «{}» }} {readiness} {} None }}",
        runtime.join("lojix").display(),
        state.join("lojix").display(),
        lojix_fixtures::EXCHANGE_STARTUP
    )
}

pub fn fixture_deadline() -> FrameProgressDeadline {
    let startup = Potential::<ExchangeStartup>::from(lojix_fixtures::EXCHANGE_STARTUP)
        .actualize(&mut Ingress::budget())
        .expect("parse fixture startup datum");
    FrameProgressDeadline::from_startup(startup).expect("validate fixture progress deadline")
}

pub fn greet<Q, R>(socket: &Path) -> Result<QueryingConnection<Q, R>, ExchangeError>
where
    Q: Contracted,
    Dispatch<Q>: Signalizable,
    R: rkyv::Archive,
    Delivery<R>: rkyv::Archive,
    Signal<Delivery<R>>: Restorable<Delivery<R>>,
{
    QueryingConnection::greeted(
        UnixStream::connect(socket).expect("connect typed peer"),
        Patience::Progress(fixture_deadline().duration()),
        FrameCapacity::default(),
    )
}

pub fn one_answer<Q, R>(socket: &Path, request: Q) -> R
where
    Q: Contracted,
    Dispatch<Q>: Signalizable,
    R: rkyv::Archive,
    Delivery<R>: rkyv::Archive,
    Signal<Delivery<R>>: Restorable<Delivery<R>>,
{
    let mut peer = greet::<Q, R>(socket).expect("greet the typed contract");
    peer.open(request).expect("open the typed exchange");
    let Some(Delivery::Answer(response)) = peer.delivery().expect("read exactly one answer") else {
        panic!("exchange did not deliver its answer");
    };
    assert!(matches!(
        peer.delivery().expect("read explicit exchange end"),
        Some(Delivery::End(Conclusion::Completed))
    ));
    response
}
