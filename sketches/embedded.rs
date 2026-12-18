//! Phase 1, independent fixed-memory experiment. Exactly one connected
//! peer and one pre-resolved TD form: readproperty, boolean, /on, CoAP NON,
//! application/json. No general CoAP parser, scheduler or TD reader.
#![no_std]
#![forbid(unsafe_code)]

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Exhausted,
    Link,
    Timeout,
    Unrelated,
    Payload,
}

// Device integration supplies peer filtering, a receive deadline and a
// truncation error for oversize datagrams. No slice may be retained.
pub trait Peer {
    fn send(&mut self, packet: &[u8]) -> Result<(), Error>;
    fn receive(&mut self, packet: &mut [u8]) -> Result<usize, Error>;
}

pub struct Reader<P> {
    peer: P,
    next: u16,
}

// A GET uses 11 bytes. The larger reply needs 14 (6 header+token,
// 2 Content-Format, 1 marker, up to 5 JSON bytes).
const GET_ON: [u8; 5] = [0xb2, b'o', b'n', 0x61, 50]; // Uri-Path 11, Accept 17
pub const SPACE: usize = 14;

pub struct Pending<'a, P> {
    peer: &'a mut P,
    frame: &'a mut [u8],
    token: [u8; 2],
}

impl<P: Peer> Reader<P> {
    pub fn new(peer: P) -> Self {
        Self { peer, next: 1 }
    }

    pub fn read<'a>(&'a mut self, frame: &'a mut [u8]) -> Result<Pending<'a, P>, Error> {
        if frame.len() < SPACE {
            return Err(Error::Capacity);
        }
        let [hi, lo] = self.next.to_be_bytes();
        // Never recycle an identifier in this short experiment. Real reuse
        // needs peer-specific timing. Predictable tokens are for loopback only.
        self.next = self.next.checked_add(1).ok_or(Error::Exhausted)?;
        frame[..6].copy_from_slice(&[0x52, 1, hi, lo, hi, lo]); // NON GET, 2-byte token
        frame[6..11].copy_from_slice(&GET_ON);
        self.peer.send(&frame[..11])?;
        Ok(Pending {
            peer: &mut self.peer,
            frame,
            token: [hi, lo],
        })
    }
}

impl<P: Peer> Pending<'_, P> {
    // A cancelled read can leave a reply in the socket. Keep the same
    // exchange alive while discarding at most the caller's stated allowance.
    // With allowance k this costs at most k + 1 deadline-bounded receives.
    pub fn finish(self, mut stale_allowance: u8) -> Result<bool, Error> {
        loop {
            let n = self.peer.receive(self.frame)?;
            let [0x52, 69, _, _, hi, lo, 0xc1, 50, 0xff, json @ ..] = &self.frame[..n] else {
                return Err(Error::Payload);
            };
            if [*hi, *lo] == self.token {
                return match json {
                    b"true" => Ok(true),
                    b"false" => Ok(false),
                    _ => Err(Error::Payload),
                };
            }
            stale_allowance = stale_allowance.checked_sub(1).ok_or(Error::Unrelated)?;
        }
    }
}

// Producer side. The transport supplies its own fresh message ID. Receive
// and send use the same storage, and only a matching request samples the pin.
pub fn serve_once(
    peer: &mut impl Peer,
    frame: &mut [u8],
    id: u16,
    pin: impl FnOnce() -> bool,
) -> Result<(), Error> {
    if frame.len() < SPACE {
        return Err(Error::Capacity);
    }
    let n = peer.receive(frame)?;
    if n != 11 || frame[..2] != [0x52, 1] || frame[6..11] != GET_ON {
        return Err(Error::Unrelated);
    }
    let [hi, lo] = id.to_be_bytes();
    frame[..4].copy_from_slice(&[0x52, 69, hi, lo]); // 2.05 Content, keep token
    frame[6..9].copy_from_slice(&[0xc1, 50, 0xff]);
    let json: &[u8] = if pin() { b"true" } else { b"false" };
    frame[9..9 + json.len()].copy_from_slice(json);
    peer.send(&frame[..9 + json.len()])
}

#[cfg(test)]
extern crate std;

#[cfg(test)]
mod test {
    use super::*;
    use std::{net::UdpSocket, time::Duration};

    struct Udp(UdpSocket);

    impl Peer for Udp {
        fn send(&mut self, bytes: &[u8]) -> Result<(), Error> {
            self.0.send(bytes).map(|_| ()).map_err(|_| Error::Link)
        }

        fn receive(&mut self, bytes: &mut [u8]) -> Result<usize, Error> {
            // The host test adapter reserves one extra byte to detect oversize.
            let mut buf = [0; SPACE + 1];
            let n = self.0.recv(&mut buf).map_err(|e| match e.kind() {
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => Error::Timeout,
                _ => Error::Link,
            })?;
            if n > bytes.len() {
                return Err(Error::Capacity);
            }
            bytes[..n].copy_from_slice(&buf[..n]);
            Ok(n)
        }
    }

    #[test]
    fn bounded_exchange_and_late_packet() {
        let a = UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        for (socket, peer) in [(&a, &b), (&b, &a)] {
            socket.connect(peer.local_addr().unwrap()).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(1)))
                .unwrap();
        }
        let mut reader = Reader::new(Udp(a));
        let mut server = Udp(b);
        let mut tx = [0; SPACE];
        let mut rx = [0; SPACE];

        assert!(matches!(
            reader.read(&mut tx[..SPACE - 1]),
            Err(Error::Capacity)
        ));
        let pending = reader.read(&mut tx).unwrap();
        serve_once(&mut server, &mut rx, 40, || false).unwrap();
        assert!(!pending.finish(0).unwrap());

        {
            let _abandoned = reader.read(&mut tx).unwrap();
        }
        serve_once(&mut server, &mut rx, 41, || true).unwrap();
        let next = reader.read(&mut tx).unwrap();
        serve_once(&mut server, &mut rx, 42, || false).unwrap();
        assert!(!next.finish(1).unwrap()); // skipped true, no second GET
        let final_read = reader.read(&mut tx).unwrap();
        serve_once(&mut server, &mut rx, 43, || true).unwrap();
        assert!(final_read.finish(0).unwrap());
    }
}
