#[cfg(feature = "axum_0_8")]
mod axum_0_8;
#[cfg(feature = "listenfd_1")]
mod listenfd_1;
mod one_of;
#[cfg(feature = "tonic_0_14")]
mod tonic_0_14;

use futures::TryFutureExt;
#[cfg(feature = "listenfd_1")]
pub use listenfd_1::listenfd_1;
pub use one_of::OneOf;
use std::io;
use std::path::Path;
use std::task::{Context, Poll};

pub type Listener = OneOf<tokio::net::TcpListener, tokio::net::UnixListener>;
pub type Stream = OneOf<tokio::net::TcpStream, tokio::net::UnixStream>;
pub type SocketAddr = OneOf<std::net::SocketAddr, tokio::net::unix::SocketAddr>;
pub type ListenerStream =
    OneOf<tokio_stream::wrappers::TcpListenerStream, tokio_stream::wrappers::UnixListenerStream>;

impl Listener {
    pub fn bind<Tcp, Unix>(bind: OneOf<Tcp, Unix>) -> impl Future<Output = io::Result<Self>>
    where
        Tcp: tokio::net::ToSocketAddrs,
        Unix: AsRef<Path>,
    {
        match bind {
            OneOf::Tcp(addr) => OneOf::Tcp(tokio::net::TcpListener::bind(addr)),
            OneOf::Unix(path) => OneOf::Unix(futures::future::lazy(|_| {
                tokio::net::UnixListener::bind(path)
            })),
        }
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(inner) => inner.local_addr().map(OneOf::Tcp),
            Self::Unix(inner) => inner.local_addr().map(OneOf::Unix),
        }
    }

    pub fn accept(&self) -> impl Future<Output = io::Result<(Stream, SocketAddr)>> {
        match self {
            OneOf::Tcp(inner) => OneOf::Tcp(inner.accept()),
            OneOf::Unix(inner) => OneOf::Unix(inner.accept()),
        }
        .map_ok(|output| match output {
            OneOf::Tcp((stream, addr)) => (OneOf::Tcp(stream), OneOf::Tcp(addr)),
            OneOf::Unix((stream, addr)) => (OneOf::Unix(stream), OneOf::Unix(addr)),
        })
    }

    pub fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(Stream, SocketAddr)>> {
        match self {
            OneOf::Tcp(inner) => inner
                .poll_accept(cx)
                .map_ok(|(io, addr)| (OneOf::Tcp(io), OneOf::Tcp(addr))),
            OneOf::Unix(inner) => inner
                .poll_accept(cx)
                .map_ok(|(io, addr)| (OneOf::Unix(io), OneOf::Unix(addr))),
        }
    }
}

impl ListenerStream {
    pub fn new(listener: Listener) -> Self {
        match listener {
            OneOf::Tcp(inner) => OneOf::Tcp(tokio_stream::wrappers::TcpListenerStream::new(inner)),
            OneOf::Unix(inner) => {
                OneOf::Unix(tokio_stream::wrappers::UnixListenerStream::new(inner))
            }
        }
    }
}
