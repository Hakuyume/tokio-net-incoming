use crate::OneOf;
use std::io;

impl<Tcp, Unix> axum_0_8::serve::Listener for OneOf<Tcp, Unix>
where
    Tcp: axum_0_8::serve::Listener,
    Unix: axum_0_8::serve::Listener,
{
    type Io = OneOf<Tcp::Io, Unix::Io>;
    type Addr = OneOf<Tcp::Addr, Unix::Addr>;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self {
            OneOf::Tcp(inner) => {
                let (io, addr) = inner.accept().await;
                (OneOf::Tcp(io), OneOf::Tcp(addr))
            }
            OneOf::Unix(inner) => {
                let (io, addr) = inner.accept().await;
                (OneOf::Unix(io), OneOf::Unix(addr))
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        match self {
            Self::Tcp(inner) => inner.local_addr().map(OneOf::Tcp),
            Self::Unix(inner) => inner.local_addr().map(OneOf::Unix),
        }
    }
}
