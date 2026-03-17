mod impl_one_of;

use futures::TryFutureExt;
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

pub fn bind<I, A, P>(iter: I) -> impl Future<Output = io::Result<Vec<Listener>>> + Unpin
where
    I: IntoIterator<Item = OneOf<A, P>>,
    A: tokio::net::ToSocketAddrs,
    P: AsRef<Path>,
{
    futures::future::try_join_all(iter.into_iter().map(|item| match item {
        OneOf::Tcp(addr) => OneOf::Tcp(tokio::net::TcpListener::bind(addr)),
        OneOf::Unix(path) => OneOf::Unix(futures::future::lazy(|_| {
            tokio::net::UnixListener::bind(path)
        })),
    }))
}

pub fn bind_tcp<I>(iter: I) -> impl Future<Output = io::Result<Vec<Listener>>> + Unpin
where
    I: IntoIterator,
    I::Item: tokio::net::ToSocketAddrs,
{
    futures::future::try_join_all(
        iter.into_iter()
            .map(|addr| tokio::net::TcpListener::bind(addr).map_ok(OneOf::Tcp)),
    )
}

pub fn bind_unix<I>(iter: I) -> impl Future<Output = io::Result<Vec<Listener>>> + Unpin
where
    I: IntoIterator,
    I::Item: AsRef<Path>,
{
    futures::future::try_join_all(iter.into_iter().map(|path| {
        futures::future::lazy(|_| tokio::net::UnixListener::bind(path)).map_ok(OneOf::Unix)
    }))
}

pub struct Adaptor<T>(pub T);

#[cfg(feature = "listenfd_1")]
pub fn listenfd_1(mut listenfd: listenfd_1::ListenFd) -> io::Result<Vec<Listener>> {
    let mut listeners = Vec::new();
    for i in 0..listenfd.len() {
        if let Ok(Some(listener)) = listenfd.take_tcp_listener(i) {
            listener.set_nonblocking(true)?;
            listeners.push(OneOf::Tcp(tokio::net::TcpListener::from_std(listener)?));
        } else if let Ok(Some(listener)) = listenfd.take_unix_listener(i) {
            listener.set_nonblocking(true)?;
            listeners.push(OneOf::Unix(tokio::net::UnixListener::from_std(listener)?));
        }
    }
    Ok(listeners)
}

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
                .map(async |listener| match listener {
                    OneOf::Tcp(listener) => {
                        let (io, addr) = listener.accept().await;
                        (OneOf::Tcp(io), OneOf::Tcp(addr))
                    }
                    OneOf::Unix(listener) => {
                        let (io, addr) = listener.accept().await;
                        (OneOf::Unix(io), OneOf::Unix(addr))
                    }
                })
                .map(FutureExt::boxed),
        )
        .map(|(output, _, _)| output)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Err(io::ErrorKind::Unsupported.into())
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
