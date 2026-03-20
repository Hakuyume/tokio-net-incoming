use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Clone, Copy, Debug)]
#[pin_project::pin_project(project = OneOfProj)]
pub enum OneOf<Tcp, Unix> {
    Tcp(#[pin] Tcp),
    Unix(#[pin] Unix),
}

impl<Tcp, Unix, TcpOutput, UnixOutput> Future for OneOf<Tcp, Unix>
where
    Tcp: Future<Output = io::Result<TcpOutput>>,
    Unix: Future<Output = io::Result<UnixOutput>>,
{
    type Output = io::Result<OneOf<TcpOutput, UnixOutput>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner.poll(cx).map_ok(OneOf::Tcp),
            OneOfProj::Unix(inner) => inner.poll(cx).map_ok(OneOf::Unix),
        }
    }
}

impl<Tcp, Unix, TcpItem, UnixItem> futures::Stream for OneOf<Tcp, Unix>
where
    Tcp: futures::Stream<Item = io::Result<TcpItem>>,
    Unix: futures::Stream<Item = io::Result<UnixItem>>,
{
    type Item = io::Result<OneOf<TcpItem, UnixItem>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner
                .poll_next(cx)
                .map(|item| item.map(|item| item.map(OneOf::Tcp))),
            OneOfProj::Unix(inner) => inner
                .poll_next(cx)
                .map(|item| item.map(|item| item.map(OneOf::Unix))),
        }
    }
}

impl<Tcp, Unix> tokio::io::AsyncRead for OneOf<Tcp, Unix>
where
    Tcp: tokio::io::AsyncRead,
    Unix: tokio::io::AsyncRead,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner.poll_read(cx, buf),
            OneOfProj::Unix(inner) => inner.poll_read(cx, buf),
        }
    }
}

impl<Tcp, Unix> tokio::io::AsyncWrite for OneOf<Tcp, Unix>
where
    Tcp: tokio::io::AsyncWrite,
    Unix: tokio::io::AsyncWrite,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner.poll_write(cx, buf),
            OneOfProj::Unix(inner) => inner.poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner.poll_flush(cx),
            OneOfProj::Unix(inner) => inner.poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner.poll_shutdown(cx),
            OneOfProj::Unix(inner) => inner.poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.project();
        match this {
            OneOfProj::Tcp(inner) => inner.poll_write_vectored(cx, bufs),
            OneOfProj::Unix(inner) => inner.poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(inner) => inner.is_write_vectored(),
            Self::Unix(inner) => inner.is_write_vectored(),
        }
    }
}
