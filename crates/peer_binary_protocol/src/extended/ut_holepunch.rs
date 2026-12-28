//! ut_holepunch (BEP 55): a peer connected to both sides tells them to connect to each other.

use std::{
    io::{Cursor, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use byteorder::{BE, WriteBytesExt};

use crate::{DoubleBufHelper, MessageDeserializeError, SerializeError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HolepunchKind {
    /// To the relay: tell this peer and me to connect to each other.
    Rendezvous,
    /// From the relay: connect to this peer over uTP.
    Connect,
    /// From the relay: that can't be done, see the `ERR_` constants.
    Error(u32),
}

impl HolepunchKind {
    pub const ERR_NO_SUCH_PEER: u32 = 1;
    pub const ERR_NOT_CONNECTED: u32 = 2;
    pub const ERR_NO_SUPPORT: u32 = 3;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtHolepunch {
    pub kind: HolepunchKind,
    pub addr: SocketAddr,
}

impl UtHolepunch {
    pub(super) fn serialize(&self, out: &mut Cursor<&mut [u8]>) -> Result<(), SerializeError> {
        let (kind, err) = match self.kind {
            HolepunchKind::Rendezvous => (0, 0),
            HolepunchKind::Connect => (1, 0),
            HolepunchKind::Error(e) => (2, e),
        };
        out.write_u8(kind)?;
        match self.addr.ip() {
            IpAddr::V4(ip) => {
                out.write_u8(0)?;
                out.write_all(&ip.octets())?;
            }
            IpAddr::V6(ip) => {
                out.write_u8(1)?;
                out.write_all(&ip.octets())?;
            }
        }
        out.write_u16::<BE>(self.addr.port())?;
        out.write_u32::<BE>(err)?;
        Ok(())
    }

    pub(super) fn deserialize(buf: &DoubleBufHelper<'_>) -> Result<Self, MessageDeserializeError> {
        fn take<'a, const N: usize>(
            b: &mut &'a [u8],
        ) -> Result<&'a [u8; N], MessageDeserializeError> {
            let (head, tail) = b
                .split_first_chunk::<N>()
                .ok_or(MessageDeserializeError::UtHolepunchInvalid)?;
            *b = tail;
            Ok(head)
        }

        let mut b = buf
            .get_contiguous(buf.len())
            .ok_or(MessageDeserializeError::NeedContiguous)?;
        let [kind, family] = *take(&mut b)?;
        let ip = match family {
            0 => IpAddr::from(Ipv4Addr::from(*take::<4>(&mut b)?)),
            1 => IpAddr::from(Ipv6Addr::from(*take::<16>(&mut b)?)).to_canonical(),
            _ => return Err(MessageDeserializeError::UtHolepunchInvalid),
        };
        let port = u16::from_be_bytes(*take(&mut b)?);
        let kind = match kind {
            0 => HolepunchKind::Rendezvous,
            1 => HolepunchKind::Connect,
            2 => HolepunchKind::Error(u32::from_be_bytes(*take(&mut b)?)),
            _ => return Err(MessageDeserializeError::UtHolepunchInvalid),
        };
        Ok(Self {
            kind,
            addr: SocketAddr::new(ip, port),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(m: UtHolepunch) -> Vec<u8> {
        let mut buf = [0u8; 64];
        let mut c = Cursor::new(&mut buf[..]);
        m.serialize(&mut c).unwrap();
        let len = c.position() as usize;
        buf[..len].to_vec()
    }

    fn parse(b: &[u8]) -> Result<UtHolepunch, MessageDeserializeError> {
        UtHolepunch::deserialize(&DoubleBufHelper::new(b, &[]))
    }

    #[test]
    fn layout_and_round_trip() {
        let connect = UtHolepunch {
            kind: HolepunchKind::Connect,
            addr: "1.2.3.4:258".parse().unwrap(),
        };
        assert_eq!(bytes(connect), [1, 0, 1, 2, 3, 4, 1, 2, 0, 0, 0, 0]);
        // some clients leave the error code out when there is no error
        assert_eq!(parse(&[1, 0, 1, 2, 3, 4, 1, 2]).unwrap(), connect);

        for kind in [
            HolepunchKind::Rendezvous,
            HolepunchKind::Connect,
            HolepunchKind::Error(HolepunchKind::ERR_NO_SUPPORT),
        ] {
            for addr in ["1.2.3.4:5", "[2001:db8::1]:65535"] {
                let m = UtHolepunch {
                    kind,
                    addr: addr.parse().unwrap(),
                };
                let b = bytes(m);
                assert_eq!(parse(&b).unwrap(), m);
                assert!(parse(&b[..7]).is_err());
            }
        }
        let mapped = UtHolepunch {
            kind: HolepunchKind::Connect,
            addr: "[::ffff:1.2.3.4]:258".parse().unwrap(),
        };
        assert_eq!(parse(&bytes(mapped)).unwrap(), connect);
        assert!(parse(&[3, 0, 1, 2, 3, 4, 1, 2, 0, 0, 0, 0]).is_err());
        assert!(parse(&[0, 2, 1, 2, 3, 4, 1, 2, 0, 0, 0, 0]).is_err());
    }
}
