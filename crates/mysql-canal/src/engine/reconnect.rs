use crate::Error;
use std::{
    hash::{BuildHasher, RandomState},
    io::ErrorKind,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

pub(super) fn retryable_transport(error: &Error) -> bool {
    use mysql::{DriverError, Error as Mysql};
    let kind = match error {
        Error::Io(e) | Error::Mysql(Mysql::IoError(e)) => e.kind(),
        Error::Mysql(Mysql::CodecError(
            mysql_common::proto::codec::error::PacketCodecError::Io(e),
        )) => {
            // mysql_common 0.37 reports EOF with a partial packet buffered as Other.
            if e.kind() == ErrorKind::Other && e.to_string() == "bytes remaining on stream" {
                return true;
            }
            e.kind()
        }
        Error::Mysql(Mysql::DriverError(DriverError::ConnectTimeout)) => return true,
        Error::Mysql(Mysql::DriverError(DriverError::CouldNotConnect(Some((_, _, kind))))) => *kind,
        _ => return false,
    };
    matches!(
        kind,
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionRefused
            | ErrorKind::BrokenPipe
            | ErrorKind::TimedOut
            | ErrorKind::WouldBlock
            | ErrorKind::NotConnected
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
    )
}

pub(super) fn wait_for_retry(attempt: u32, cancelled: &AtomicBool) {
    let ceiling_ms = (250u64 << (attempt - 1).min(7)).min(30_000);
    let jitter = RandomState::new().hash_one(attempt) % (ceiling_ms / 2 + 1);
    let deadline = Instant::now() + Duration::from_millis(ceiling_ms / 2 + jitter);
    while !cancelled.load(Ordering::Acquire) {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_common::proto::{codec::error::PacketCodecError, sync_framed::MySyncFramed};

    #[test]
    fn partial_packet_eof_retries_but_other_codec_errors_stop() {
        let mut stream = MySyncFramed::new(&[12, 0, 0, 0, 1, 2, 3][..]);
        let error = stream.next_packet(&mut Vec::new()).unwrap_err();
        assert!(retryable_transport(&Error::Mysql(error.into())));
        for error in [
            PacketCodecError::Io(std::io::Error::other("unrelated failure")),
            PacketCodecError::PacketsOutOfSync,
            PacketCodecError::PacketTooLarge,
        ] {
            assert!(!retryable_transport(&Error::Mysql(error.into())));
        }
        assert!(!retryable_transport(&Error::Checksum));
        assert!(!retryable_transport(&Error::Truncated {
            need: 12,
            have: 3
        }));
    }
}
