use super::{OneOf, OneOfProject};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

impl<Tcp, Unix, E> OneOf<Result<Tcp, E>, Result<Unix, E>> {
    pub(crate) fn factor_err(self) -> Result<OneOf<Tcp, Unix>, E> {
        match self {
            Self::Tcp(value) => value.map(OneOf::Tcp),
            Self::Unix(value) => value.map(OneOf::Unix),
        }
    }
}

impl<Tcp, Unix> Future for OneOf<Tcp, Unix>
where
    Tcp: Future,
    Unix: Future,
{
    type Output = OneOf<Tcp::Output, Unix::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this {
            OneOfProject::Tcp(future) => future.poll(cx).map(OneOf::Tcp),
            OneOfProject::Unix(future) => future.poll(cx).map(OneOf::Unix),
        }
    }
}

impl<Tcp, Unix> futures::Stream for OneOf<Tcp, Unix>
where
    Tcp: futures::Stream,
    Unix: futures::Stream,
{
    type Item = OneOf<Tcp::Item, Unix::Item>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        match this {
            OneOfProject::Tcp(stream) => stream.poll_next(cx).map(|item| item.map(OneOf::Tcp)),
            OneOfProject::Unix(stream) => stream.poll_next(cx).map(|item| item.map(OneOf::Unix)),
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
            OneOfProject::Tcp(stream) => stream.poll_read(cx, buf),
            OneOfProject::Unix(stream) => stream.poll_read(cx, buf),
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
            OneOfProject::Tcp(stream) => stream.poll_write(cx, buf),
            OneOfProject::Unix(stream) => stream.poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.project();
        match this {
            OneOfProject::Tcp(stream) => stream.poll_flush(cx),
            OneOfProject::Unix(stream) => stream.poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.project();
        match this {
            OneOfProject::Tcp(stream) => stream.poll_shutdown(cx),
            OneOfProject::Unix(stream) => stream.poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.project();
        match this {
            OneOfProject::Tcp(stream) => stream.poll_write_vectored(cx, bufs),
            OneOfProject::Unix(stream) => stream.poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::Unix(stream) => stream.is_write_vectored(),
        }
    }
}
