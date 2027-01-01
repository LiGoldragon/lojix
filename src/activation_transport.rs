//! The lifetime of a routed system bus and passive notification of local
//! route changes. Unit observation and retry policy belong to the caller.

use std::io;
use std::ops::Deref;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use rustix::io::Errno;
use rustix::net::{
    AddressFamily, RecvFlags, SocketFlags, SocketType, bind, netlink::SocketAddrNetlink, recvfrom,
    socket_with,
};
use tokio::io::unix::AsyncFd;
use tokio::process::Command;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use zbus::{AuthMechanism, Connection, connection::Builder};

// NETLINK_ROUTE multicast group masks from Linux UAPI <linux/rtnetlink.h>.
const RTMGRP_LINK: u32 = 0x0001;
const RTMGRP_IPV4_IFADDR: u32 = 0x0010;
const RTMGRP_IPV4_ROUTE: u32 = 0x0040;
const RTMGRP_IPV6_IFADDR: u32 = 0x0100;
const RTMGRP_IPV6_ROUTE: u32 = 0x0400;

#[derive(Clone, Debug)]
pub(crate) struct RoutedBus {
    connection: Connection,
    // Keeping an asking, listening or cleanup connection also keeps its
    // SSH session. The last clone dropping wakes the child reaper.
    _ssh: Option<Arc<oneshot::Sender<()>>>,
}

impl Deref for RoutedBus {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}

impl From<Connection> for RoutedBus {
    fn from(connection: Connection) -> Self {
        Self {
            connection,
            _ssh: None,
        }
    }
}

pub(crate) trait ConnectingRemoteBus: Sized {
    async fn connect_remote(
        ssh_program: &Path,
        destination: &str,
        deadline: Duration,
    ) -> Result<Self, String>;
}

impl ConnectingRemoteBus for RoutedBus {
    async fn connect_remote(
        ssh_program: &Path,
        destination: &str,
        deadline: Duration,
    ) -> Result<Self, String> {
        let (local, bridge) =
            UnixStream::pair().map_err(|error| format!("open SSH bridge socket pair: {error}"))?;
        let bridge_input = bridge
            .try_clone()
            .map_err(|error| format!("duplicate SSH bridge socket: {error}"))?;
        // OpenSSH takes a whole number of seconds. Round up so the enclosing
        // bound, including the D-Bus Hello exchange, is the actual deadline.
        let seconds = deadline
            .as_secs()
            .saturating_add(u64::from(deadline.subsec_nanos() != 0))
            .max(1);
        let connect_timeout = format!("ConnectTimeout={seconds}");
        // The temporary Command drops its copies of the peer descriptors
        // after spawn. Only SSH owns that end of the socket during the
        // handshake, so transport closure is visible at the local end.
        let mut child = Command::new(ssh_program)
            .args(["-T", "-o", "BatchMode=yes"])
            .args(
                include_str!("../data/activation-ssh-liveness")
                    .split_ascii_whitespace()
                    .flat_map(|option| ["-o", option]),
            )
            .arg("-o")
            .arg(connect_timeout)
            .arg("--")
            .arg(destination)
            .arg("exec systemd-stdio-bridge --system")
            .stdin(Stdio::from(OwnedFd::from(bridge_input)))
            .stdout(Stdio::from(OwnedFd::from(bridge)))
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| format!("start SSH system bus bridge: {error}"))?;

        // The already-authorized SSH login determines the identity on the
        // target's system bus. Anonymous is only the SASL mechanism on the
        // pipe served by systemd-stdio-bridge, not a network login. This is a
        // bus connection: the bridge forwards Hello and AddMatch upstream.
        let connection = tokio::time::timeout(
            deadline,
            Builder::unix_stream(local)
                .auth_mechanism(AuthMechanism::Anonymous)
                .build(),
        )
        .await
        .map_err(|_| "SSH system bus bridge setup exceeded its deadline".to_owned())?
        .map_err(|error| format!("open system bus through SSH bridge: {error}"))?;

        let (keepalive, released) = oneshot::channel();
        tokio::spawn(async move {
            tokio::select! {
                _ = child.wait() => {}
                _ = released => { let _ = child.kill().await; }
            }
        });
        Ok(Self {
            connection,
            _ssh: Some(Arc::new(keepalive)),
        })
    }
}

#[derive(Debug)]
pub(crate) struct RouteEvents {
    receiver: watch::Receiver<()>,
    monitor: JoinHandle<()>,
}

impl Drop for RouteEvents {
    fn drop(&mut self) {
        self.monitor.abort();
    }
}

pub(crate) trait WatchingRoutes: Sized {
    fn start() -> Result<Self, String>;
    fn receiver(&self) -> watch::Receiver<()>;
}

impl WatchingRoutes for RouteEvents {
    fn start() -> Result<Self, String> {
        let groups = RTMGRP_LINK
            | RTMGRP_IPV4_IFADDR
            | RTMGRP_IPV4_ROUTE
            | RTMGRP_IPV6_IFADDR
            | RTMGRP_IPV6_ROUTE;
        let socket = socket_with(
            AddressFamily::NETLINK,
            SocketType::DGRAM,
            SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
            None, // NETLINK_ROUTE is protocol zero, rustix's default.
        )
        .map_err(|error| format!("open local route notifications: {error}"))?;
        bind(&socket, &SocketAddrNetlink::new(0, groups))
            .map_err(|error| format!("subscribe to local route notifications: {error}"))?;
        let socket = AsyncFd::new(socket)
            .map_err(|error| format!("register local route notifications: {error}"))?;
        let (events, receiver) = watch::channel(());
        let monitor = tokio::spawn(async move {
            // The selected multicast groups are the event class. No
            // address-specific policy or packet content is needed here.
            let mut byte = [0_u8; 1];
            loop {
                let mut ready = match socket.readable().await {
                    Ok(ready) => ready,
                    Err(error) => {
                        eprintln!("lojix local route notification wait stopped: {error}");
                        break;
                    }
                };
                match ready.try_io(|socket| {
                    recvfrom(socket.get_ref(), &mut byte, RecvFlags::TRUNC)
                        .map(|(_, length, source)| {
                            length != 0
                                && source
                                    .and_then(|source| SocketAddrNetlink::try_from(source).ok())
                                    .is_some_and(|source| source.pid() == 0)
                        })
                        .map_err(io::Error::from)
                }) {
                    Ok(Ok(true)) => {
                        events.send_replace(());
                    }
                    Ok(Err(error))
                        if error.raw_os_error() == Some(Errno::NOBUFS.raw_os_error()) =>
                    {
                        // An overrun means a relevant event may have been
                        // lost; conservatively wake waiters once.
                        events.send_replace(());
                    }
                    Ok(Err(error)) if error.kind() != io::ErrorKind::Interrupted => {
                        eprintln!("lojix local route notification read stopped: {error}");
                        break;
                    }
                    _ => {}
                }
            }
        });
        Ok(Self { receiver, monitor })
    }

    fn receiver(&self) -> watch::Receiver<()> {
        let mut receiver = self.receiver.clone();
        drop(receiver.borrow_and_update());
        receiver
    }
}
