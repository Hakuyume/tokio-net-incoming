#[cfg(feature = "axum_0_8")]
mod axum_0_8;
#[cfg(feature = "listenfd_1")]
mod listenfd_1;
mod one_of;
#[cfg(feature = "tonic_0_14")]
mod tonic_0_14;

#[cfg(feature = "listenfd_1")]
pub use listenfd_1::listenfd_1;
pub use one_of::OneOf;
use std::io;
use std::path::Path;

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
            Self::Tcp(listener) => listener.local_addr().map(OneOf::Tcp),
            Self::Unix(listener) => listener.local_addr().map(OneOf::Unix),
        }
    }
}

impl ListenerStream {
    pub fn new(listener: Listener) -> Self {
        match listener {
            OneOf::Tcp(listener) => {
                OneOf::Tcp(tokio_stream::wrappers::TcpListenerStream::new(listener))
            }
            OneOf::Unix(listener) => {
                OneOf::Unix(tokio_stream::wrappers::UnixListenerStream::new(listener))
            }
        }
    }
}
