use std::fmt;
use std::io;
use std::net::SocketAddr;

/// Errors surfaced to the [`on_error`](crate::CMux::on_error) handler and
/// returned by [`serve`](crate::CMux::serve).
#[derive(Debug)]
pub enum CmuxError {
    /// Accepting a connection from the root listener failed.
    Accept(io::Error),
    /// A connection was not matched by any registered route and was closed.
    NotMatched {
        /// Peer address, when the underlying IO exposes one (TCP entry point).
        peer_addr: Option<SocketAddr>,
    },
    /// Reading from or writing to a connection failed during the sniffing
    /// phase. Only that connection is affected.
    Sniff(io::Error),
}

impl fmt::Display for CmuxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CmuxError::Accept(e) => write!(f, "cmux: accept failed: {e}"),
            CmuxError::NotMatched { peer_addr: Some(p) } => {
                write!(f, "cmux: connection from {p} not matched by any matcher")
            }
            CmuxError::NotMatched { peer_addr: None } => {
                write!(f, "cmux: connection not matched by any matcher")
            }
            CmuxError::Sniff(e) => write!(f, "cmux: sniff failed: {e}"),
        }
    }
}

impl std::error::Error for CmuxError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CmuxError::Accept(e) | CmuxError::Sniff(e) => Some(e),
            CmuxError::NotMatched { .. } => None,
        }
    }
}

/// Marker error carried inside the `io::Error` returned by
/// [`MuxListener::accept`](crate::MuxListener::accept) after the mux is
/// closed. Identify it with `err.get_ref().is_some_and(|e| e.is::<ServerClosed>())`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerClosed;

impl fmt::Display for ServerClosed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("cmux: server closed")
    }
}

impl std::error::Error for ServerClosed {}

// Used by listener.rs (Task 15, `MuxListener::accept`/`Stream::poll_next`)
// since this task landed.
pub(crate) fn server_closed_err() -> io::Error {
    // io::Error::other rather than new(ErrorKind::Other, ..): clippy::io_other_error.
    io::Error::other(ServerClosed)
}

/// Mirrors Go's `net.Error.Temporary()` classification: beyond the
/// ErrorKind whitelist, EMFILE/ENFILE (fd exhaustion) must also be
/// recognized via raw_os_error, otherwise serve would exit on fd
/// exhaustion while Go keeps serving (design doc §4 explicitly
/// requires this).
//
// `is_transient_accept`/`is_fd_exhaustion` have no callers yet: they're
// wired into the accept loop in Task 16 (CMux::serve). Without
// `allow(dead_code)` here, `cargo clippy --all-targets -- -D warnings`
// fails on this module in isolation. Remove these attributes once that
// task lands.
#[allow(dead_code)]
pub(crate) fn is_transient_accept(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    ) || is_fd_exhaustion(e)
}

#[cfg(unix)]
#[allow(dead_code)]
fn is_fd_exhaustion(e: &io::Error) -> bool {
    matches!(e.raw_os_error(), Some(code) if code == libc::EMFILE || code == libc::ENFILE)
}

#[cfg(windows)]
#[allow(dead_code)]
fn is_fd_exhaustion(e: &io::Error) -> bool {
    // WSAEMFILE
    e.raw_os_error() == Some(10024)
}

#[cfg(not(any(unix, windows)))]
#[allow(dead_code)]
fn is_fd_exhaustion(_e: &io::Error) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn server_closed_downcast() {
        let err = server_closed_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(err.get_ref().unwrap().is::<ServerClosed>());
    }

    #[test]
    fn transient_kinds() {
        for kind in [
            io::ErrorKind::WouldBlock,
            io::ErrorKind::TimedOut,
            io::ErrorKind::ConnectionAborted,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::Interrupted,
        ] {
            assert!(is_transient_accept(&io::Error::from(kind)), "{kind:?}");
        }
        assert!(!is_transient_accept(&io::Error::from(
            io::ErrorKind::PermissionDenied
        )));
    }

    #[cfg(unix)]
    #[test]
    fn emfile_enfile_are_transient() {
        assert!(is_transient_accept(&io::Error::from_raw_os_error(
            libc::EMFILE
        )));
        assert!(is_transient_accept(&io::Error::from_raw_os_error(
            libc::ENFILE
        )));
    }

    #[test]
    fn error_display() {
        let e = CmuxError::NotMatched { peer_addr: None };
        assert!(e.to_string().contains("not matched"));
    }
}
