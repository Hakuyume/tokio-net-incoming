mod impl_one_of;

use futures::{FutureExt, StreamExt, TryFutureExt};
use std::io;
use std::path::Path;

#[derive(Clone, Copy, Debug)]
#[pin_project::pin_project(project = OneOfProject)]
pub enum OneOf<Tcp, Unix> {
    Tcp(#[pin] Tcp),
    Unix(#[pin] Unix),
}

pub type Listener = OneOf<tokio::net::TcpListener, tokio::net::UnixListener>;
pub type Stream = OneOf<tokio::net::TcpStream, tokio::net::UnixStream>;
pub type SocketAddr = OneOf<std::net::SocketAddr, tokio::net::unix::SocketAddr>;

impl Listener {
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(listener) => listener.local_addr().map(OneOf::Tcp),
            Self::Unix(listener) => listener.local_addr().map(OneOf::Unix),
        }
    }
}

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
                OneOf::Unix(path) => OneOf::Unix(futures::future::lazy(|_| {
                    tokio::net::UnixListener::bind(path)
                })),
            }
            .map(OneOf::factor_err)
        }))
        .map_ok(move |listeners| self.0.extend(listeners))
    }

    pub fn bind_tcp<I>(&mut self, iter: I) -> impl Future<Output = io::Result<()>> + Unpin
    where
        I: IntoIterator,
        I::Item: tokio::net::ToSocketAddrs,
    {
        futures::future::try_join_all(
            iter.into_iter()
                .map(|addr| tokio::net::TcpListener::bind(addr).map_ok(OneOf::Tcp)),
        )
        .map_ok(move |listeners| self.0.extend(listeners))
    }

    pub fn bind_unix<I>(&mut self, iter: I) -> impl Future<Output = io::Result<()>> + Unpin
    where
        I: IntoIterator,
        I::Item: AsRef<Path>,
    {
        futures::future::try_join_all(iter.into_iter().map(|path| {
            futures::future::lazy(|_| tokio::net::UnixListener::bind(path)).map_ok(OneOf::Unix)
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

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Listener> {
        self.0.iter()
    }
}

#[cfg(feature = "axum_0_8")]
impl axum_0_8::serve::Listener for ListenerSet {
    type Io = Stream;
    type Addr = SocketAddr;

    fn accept(&mut self) -> impl Future<Output = (Self::Io, Self::Addr)> + Send {
        futures::future::select_all(self.0.iter_mut().map(|listener| {
            match listener {
                OneOf::Tcp(listener) => OneOf::Tcp(listener.accept()),
                OneOf::Unix(listener) => OneOf::Unix(listener.accept()),
            }
            .map(|output| match output {
                OneOf::Tcp((io, addr)) => (OneOf::Tcp(io), OneOf::Tcp(addr)),
                OneOf::Unix((io, addr)) => (OneOf::Unix(io), OneOf::Unix(addr)),
            })
            .boxed()
        }))
        .map(|(output, _, _)| output)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
