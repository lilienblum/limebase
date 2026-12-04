//! RESP2 command arrays contain bulk strings, including arbitrary binary data.
use std::io::{self, ErrorKind};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};

pub(super) type Command = Vec<Vec<u8>>;
pub(super) const MAX_FRAME: usize = 8 * 1024 * 1024;
const MAX_ARGS: usize = 16_384;
const MAX_HEADER: u64 = 24;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

async fn length<R: AsyncRead + Unpin>(
    input: &mut BufReader<R>,
    prefix: u8,
    remaining: &mut usize,
) -> io::Result<usize> {
    let mut header = Vec::new();
    input
        .take(MAX_HEADER)
        .read_until(b'\n', &mut header)
        .await?;
    *remaining = remaining
        .checked_sub(header.len())
        .ok_or_else(|| invalid("command exceeds frame limit"))?;
    let digits = header
        .strip_prefix(&[prefix])
        .and_then(|line| line.strip_suffix(b"\r\n"))
        .filter(|digits| !digits.is_empty() && digits.iter().all(u8::is_ascii_digit))
        .ok_or_else(|| invalid("invalid RESP length header"))?;
    std::str::from_utf8(digits)
        .unwrap()
        .parse()
        .map_err(|_| invalid("invalid RESP length"))
}

pub(super) async fn read<R: AsyncRead + Unpin>(
    input: &mut BufReader<R>,
) -> io::Result<Option<Command>> {
    if input.fill_buf().await?.is_empty() {
        return Ok(None);
    }
    let mut remaining = MAX_FRAME;
    let count = length(input, b'*', &mut remaining).await?;
    if !(1..=MAX_ARGS).contains(&count) {
        return Err(invalid("invalid command array length"));
    }
    let mut command = Vec::new();
    for _ in 0..count {
        let len = length(input, b'$', &mut remaining).await?;
        remaining = remaining
            .checked_sub(2)
            .and_then(|n| n.checked_sub(len))
            .ok_or_else(|| invalid("command exceeds frame limit"))?;
        // Grow with the bytes actually received. A partial header alone must
        // not reserve the declared payload on an idle connection.
        let mut value = Vec::new();
        input.take(len as u64).read_to_end(&mut value).await?;
        let mut end = [0; 2];
        input.read_exact(&mut end).await?;
        if value.len() != len || &end != b"\r\n" {
            return Err(invalid("invalid bulk string terminator"));
        }
        command.push(value);
    }
    Ok(Some(command))
}

pub(super) fn number(out: &mut Vec<u8>, prefix: u8, n: impl std::fmt::Display) {
    use std::io::Write;
    write!(out, "{}{n}\r\n", prefix as char).expect("writing to Vec");
}

pub(super) fn bulk(out: &mut Vec<u8>, value: &[u8]) {
    number(out, b'$', value.len());
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

pub(super) fn error(message: &str) -> Vec<u8> {
    let text = message.replace(['\r', '\n'], " ");
    format!("-{text}\r\n").into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn preserves_binary_arguments_and_frame_boundaries() -> io::Result<()> {
        let mut stream = BufReader::with_capacity(
            2,
            &b"*2\r\n$3\r\nGET\r\n$4\r\n\xff\r\n\0\r\n*1\r\n$4\r\nPING\r\n"[..],
        );
        assert_eq!(
            read(&mut stream).await?,
            Some(vec![b"GET".to_vec(), vec![255, 13, 10, 0]])
        );
        assert_eq!(read(&mut stream).await?, Some(vec![b"PING".to_vec()]));
        assert!(read(&mut stream).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn rejects_invalid_and_oversized_requests() {
        for data in [
            &b"*0\r\n"[..],
            b"*4294967295\r\n",
            b"*1\r\n$8388608\r\n",
            b"*1\r\n$-1\r\n",
            b"*1\r\n$2\r\nX",
            b"*1\r\n$2\r\nXY\n\n",
            b"*1\n",
            b"*184467440737095516145034570098706\r\n",
        ] {
            assert!(read(&mut BufReader::new(data)).await.is_err());
        }
    }
}
