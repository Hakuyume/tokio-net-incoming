use crate::{Listener, OneOf};
use std::io;

pub fn listenfd_1(
    mut listenfd: listenfd_1::ListenFd,
) -> impl Iterator<Item = io::Result<Listener>> {
    (0..listenfd.len())
        .map(move |i| {
            if let Ok(Some(listener)) = listenfd.take_tcp_listener(i) {
                listener.set_nonblocking(true)?;
                Ok(Some(OneOf::Tcp(tokio::net::TcpListener::from_std(
                    listener,
                )?)))
            } else if let Ok(Some(listener)) = listenfd.take_unix_listener(i) {
                listener.set_nonblocking(true)?;
                Ok(Some(OneOf::Unix(tokio::net::UnixListener::from_std(
                    listener,
                )?)))
            } else {
                Ok(None)
            }
        })
        .filter_map(Result::transpose)
}
