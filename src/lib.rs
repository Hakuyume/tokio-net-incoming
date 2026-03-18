mod impl_one_of;

use std::io;
use std::path::Path;

#[derive(Clone, Copy, Debug)]
#[pin_project::pin_project(project = OneOfProj)]
pub enum OneOf<Tcp, Unix> {
    Tcp(#[pin] Tcp),
    Unix(#[pin] Unix),
}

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

#[cfg(feature = "listenfd_1")]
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

#[cfg(feature = "axum_0_8")]
impl axum_0_8::serve::Listener for Listener {
    type Io = Stream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self {
            OneOf::Tcp(listener) => {
                let (io, addr) = listener.accept().await;
                (OneOf::Tcp(io), OneOf::Tcp(addr))
            }
            OneOf::Unix(listener) => {
                let (io, addr) = listener.accept().await;
                (OneOf::Unix(io), OneOf::Unix(addr))
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Listener::local_addr(self)
    }
}

#[cfg(feature = "tonic_0_14")]
impl tonic_0_14::transport::server::Connected for Stream {
    type ConnectInfo = OneOf<
        tonic_0_14::transport::server::TcpConnectInfo,
        tonic_0_14::transport::server::UdsConnectInfo,
    >;

    fn connect_info(&self) -> Self::ConnectInfo {
        match self {
            Self::Tcp(stream) => OneOf::Tcp(stream.connect_info()),
            Self::Unix(stream) => OneOf::Unix(stream.connect_info()),
        }
    }
}

pub struct Adaptor<T>(pub T);

#[cfg(feature = "axum_0_8")]
impl<I> axum_0_8::serve::Listener for Adaptor<I>
where
    I: Send + 'static,
    for<'a> &'a mut I: IntoIterator<Item = &'a mut Listener>,
{
    type Io = Stream;
    type Addr = SocketAddr;

    fn accept(&mut self) -> impl Future<Output = (Self::Io, Self::Addr)> + Send {
        use futures::FutureExt;

        futures::future::select_all(
            self.0
                .into_iter()
                .map(axum_0_8::serve::Listener::accept)
                .map(FutureExt::boxed),
        )
        .map(|(output, _, _)| output)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
