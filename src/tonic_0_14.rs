use crate::OneOf;

impl<Tcp, Unix> tonic_0_14::transport::server::Connected for OneOf<Tcp, Unix>
where
    Tcp: tonic_0_14::transport::server::Connected,
    Unix: tonic_0_14::transport::server::Connected,
{
    type ConnectInfo = OneOf<Tcp::ConnectInfo, Unix::ConnectInfo>;

    fn connect_info(&self) -> Self::ConnectInfo {
        match self {
            Self::Tcp(inner) => OneOf::Tcp(inner.connect_info()),
            Self::Unix(inner) => OneOf::Unix(inner.connect_info()),
        }
    }
}
