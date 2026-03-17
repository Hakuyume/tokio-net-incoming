mod impl_one_of;

use futures::{FutureExt, StreamExt, TryFutureExt};
use std::future;
use std::io;
use std::path::Path;

#[pin_project::pin_project(project = OneOfProject)]
pub enum OneOf<Tcp, Unix> {
    Tcp(#[pin] Tcp),
    Unix(#[pin] Unix),
}

pub type Listener = OneOf<tokio::net::TcpListener, tokio::net::UnixListener>;
pub type Stream = OneOf<tokio::net::TcpStream, tokio::net::UnixStream>;

#[derive(Default)]
pub struct ListenerSet(Vec<Listener>);

impl ListenerSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn bind<I, A, P>(&mut self, iter: I) -> impl Future<Output = io::Result<()>> + Unpin
    where
        I: IntoIterator<Item = OneOf<A, P>>,
        A: tokio::net::ToSocketAddrs,
        P: AsRef<Path>,
    {
        futures::future::try_join_all(iter.into_iter().map(|item| {
            match item {
                OneOf::Tcp(addr) => OneOf::Tcp(tokio::net::TcpListener::bind(addr)),
                OneOf::Unix(path) => {
                    OneOf::Unix(future::ready(tokio::net::UnixListener::bind(path)))
                }
            }
            .map(OneOf::factor_err)
        }))
        .map_ok(move |listeners| self.0.extend(listeners))
    }

    #[cfg(feature = "listenfd_1")]
    pub fn listenfd_1(&mut self, mut listenfd: listenfd_1::ListenFd) -> io::Result<()> {
        for i in 0..listenfd.len() {
            if let Ok(Some(listener)) = listenfd.take_tcp_listener(i) {
                listener.set_nonblocking(true)?;
                self.0
                    .push(OneOf::Tcp(tokio::net::TcpListener::from_std(listener)?));
            } else if let Ok(Some(listener)) = listenfd.take_unix_listener(i) {
                listener.set_nonblocking(true)?;
                self.0
                    .push(OneOf::Unix(tokio::net::UnixListener::from_std(listener)?));
            }
        }
        Ok(())
    }

    pub fn into_stream(self) -> impl futures::Stream<Item = io::Result<Stream>> + Unpin {
        futures::stream::select_all(self.0.into_iter().map(|listener| match listener {
            OneOf::Tcp(listener) => {
                OneOf::Tcp(tokio_stream::wrappers::TcpListenerStream::new(listener))
            }
            OneOf::Unix(listener) => {
                OneOf::Unix(tokio_stream::wrappers::UnixListenerStream::new(listener))
            }
        }))
        .map(OneOf::factor_err)
    }
}
