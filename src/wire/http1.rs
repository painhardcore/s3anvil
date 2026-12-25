//! Zero-allocation single-task HTTP/1.1 keep-alive client framing and response parser.

use crate::retry::HttpFailure;
use anyhow::{Context, Result, ensure};
use std::{
    future::poll_fn,
    io::{self, IoSlice},
    pin::Pin,
    task::Poll,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::client::TlsStream;

const MAX_ERROR_BODY: usize = 64 * 1024;
/// Read buffer size, which also bounds the response headers.
pub const READ_BUF_SIZE: usize = 64 * 1024;

pub enum DirectStream {
    Tcp(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl DirectStream {
    /// Whether an idle keep-alive connection can carry another request.
    pub async fn is_reusable(&mut self) -> bool {
        match self {
            Self::Tcp(s) => is_quiet(s).await,
            Self::Tls(s) => is_quiet(s).await,
        }
    }
}

/// An idle connection must have nothing to read. EOF means the server closed it, and bytes nobody
/// asked for (such as a 408 before an idle close) would be taken for the next response.
async fn is_quiet<S: AsyncRead + Unpin>(stream: &mut S) -> bool {
    let mut byte = [0u8; 1];
    poll_fn(|cx| {
        let mut buf = ReadBuf::new(&mut byte);
        Poll::Ready(Pin::new(&mut *stream).poll_read(cx, &mut buf).is_pending())
    })
    .await
}

#[derive(Debug, Default)]
pub struct ResponseHead {
    pub status: u16,
    pub content_length: Option<usize>,
    pub chunked: bool,
    pub close: bool,
    pub content_range: Option<(usize, usize)>,
    pub storage_class: Option<(usize, usize)>,
    pub etag: Option<(usize, usize)>,
    pub checksum_crc32: Option<(usize, usize)>,
    pub checksum_crc32c: Option<(usize, usize)>,
    pub checksum_crc64nvme: Option<(usize, usize)>,
    pub checksum_sha1: Option<(usize, usize)>,
    pub checksum_sha256: Option<(usize, usize)>,
    pub header_end: usize,
}

impl ResponseHead {
    #[inline]
    pub fn slice<'a>(&self, buf: &'a [u8], range: Option<(usize, usize)>) -> Option<&'a str> {
        let (start, end) = range?;
        std::str::from_utf8(&buf[start..end]).ok()
    }
}

#[inline]
fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

#[inline]
fn find_header_end(buf: &[u8]) -> Option<usize> {
    if buf.len() < 4 {
        return None;
    }
    let mut i = 0;
    let end = buf.len() - 3;
    while i < end {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' && buf[i + 2] == b'\r' && buf[i + 3] == b'\n' {
            return Some(i + 4);
        }
        i += 1;
    }
    None
}

#[inline]
fn parse_ascii_usize(bytes: &[u8]) -> Result<usize> {
    ensure!(!bytes.is_empty(), "empty integer header");
    let mut val = 0usize;
    for &b in bytes {
        ensure!(b.is_ascii_digit(), "invalid integer header");
        val = val
            .checked_mul(10)
            .and_then(|v| v.checked_add(usize::from(b - b'0')))
            .context("integer header overflow")?;
    }
    Ok(val)
}

pub fn parse_response_head(buf: &[u8]) -> Result<Option<ResponseHead>> {
    let Some(header_end) = find_header_end(buf) else {
        return Ok(None);
    };
    let head_bytes = &buf[..header_end - 2]; // includes trailing \r\n of last header (or status line)
    let line_end = find_crlf(head_bytes).context("malformed HTTP status line")?;
    let status_line = &head_bytes[..line_end];
    ensure!(
        status_line.len() >= 12
            && &status_line[..7] == b"HTTP/1."
            && matches!(status_line[7], b'0' | b'1')
            && status_line[8] == b' '
            && status_line[9].is_ascii_digit()
            && status_line[10].is_ascii_digit()
            && status_line[11].is_ascii_digit()
            && (status_line.len() == 12 || status_line[12] == b' '),
        "invalid HTTP status line"
    );
    let status = u16::from(status_line[9] - b'0') * 100
        + u16::from(status_line[10] - b'0') * 10
        + u16::from(status_line[11] - b'0');
    let http10 = status_line[7] == b'0';

    let mut head = ResponseHead {
        status,
        close: http10,
        header_end,
        ..ResponseHead::default()
    };

    let mut pos = line_end + 2;
    while pos < head_bytes.len() {
        let rel_end = find_crlf(&head_bytes[pos..]).context("malformed HTTP header")?;
        if rel_end == 0 {
            break;
        }
        let line = &head_bytes[pos..pos + rel_end];
        let colon = line
            .iter()
            .position(|&b| b == b':')
            .context("missing colon in HTTP header")?;
        let name = &line[..colon];
        let mut vs = pos + colon + 1;
        let mut ve = pos + rel_end;
        while vs < ve && matches!(buf[vs], b' ' | b'\t') {
            vs += 1;
        }
        while ve > vs && matches!(buf[ve - 1], b' ' | b'\t') {
            ve -= 1;
        }
        let val = &buf[vs..ve];

        match name.len() {
            4 if name.eq_ignore_ascii_case(b"etag") => {
                head.etag = Some((vs, ve));
            }
            10 if name.eq_ignore_ascii_case(b"connection") => {
                for token in val.split(|&b| b == b',') {
                    let t = trim_ascii_ows(token);
                    if t.eq_ignore_ascii_case(b"close") {
                        head.close = true;
                    } else if http10 && t.eq_ignore_ascii_case(b"keep-alive") {
                        head.close = false;
                    }
                }
            }
            13 if name.eq_ignore_ascii_case(b"content-range") => {
                head.content_range = Some((vs, ve));
            }
            14 if name.eq_ignore_ascii_case(b"content-length") => {
                let parsed = parse_ascii_usize(val)?;
                if let Some(prev) = head.content_length {
                    ensure!(prev == parsed, "conflicting Content-Length headers");
                } else {
                    head.content_length = Some(parsed);
                }
            }
            17 if name.eq_ignore_ascii_case(b"transfer-encoding") => {
                if val
                    .split(|&b| b == b',')
                    .any(|t| trim_ascii_ows(t).eq_ignore_ascii_case(b"chunked"))
                {
                    head.chunked = true;
                }
            }
            19 if name.eq_ignore_ascii_case(b"x-amz-storage-class") => {
                head.storage_class = Some((vs, ve));
            }
            19 if name.eq_ignore_ascii_case(b"x-amz-checksum-sha1") => {
                head.checksum_sha1 = Some((vs, ve));
            }
            20 if name.eq_ignore_ascii_case(b"x-amz-checksum-crc32") => {
                head.checksum_crc32 = Some((vs, ve));
            }
            21 if name.eq_ignore_ascii_case(b"x-amz-checksum-crc32c") => {
                head.checksum_crc32c = Some((vs, ve));
            }
            21 if name.eq_ignore_ascii_case(b"x-amz-checksum-sha256") => {
                head.checksum_sha256 = Some((vs, ve));
            }
            24 if name.eq_ignore_ascii_case(b"x-amz-checksum-crc64nvme") => {
                head.checksum_crc64nvme = Some((vs, ve));
            }
            _ => {}
        }

        pos += rel_end + 2;
    }

    Ok(Some(head))
}

#[inline]
fn trim_ascii_ows(mut s: &[u8]) -> &[u8] {
    while let Some((&b, rest)) = s.split_first() {
        if b == b' ' || b == b'\t' {
            s = rest;
        } else {
            break;
        }
    }
    while let Some((&b, rest)) = s.split_last() {
        if b == b' ' || b == b'\t' {
            s = rest;
        } else {
            break;
        }
    }
    s
}

/// A completed exchange, including one the server answered with an error status.
pub struct Exchange {
    pub keep_alive: bool,
    pub failure: Option<HttpFailure>,
}

/// Execute a single HTTP/1.1 request/response exchange on a `DirectStream` (TCP or TLS).
#[allow(clippy::too_many_arguments)]
pub async fn exchange_direct(
    stream: &mut DirectStream,
    method: &str,
    path: &str,
    req_head: &[u8],
    req_body: &[u8],
    read_buf: &mut Vec<u8>,
    on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
    on_chunk: impl FnMut(&[u8]) -> Result<()>,
) -> Result<Exchange> {
    match stream {
        DirectStream::Tcp(s) => {
            exchange_io(
                s, method, path, req_head, req_body, read_buf, on_head, on_chunk,
            )
            .await
        }
        DirectStream::Tls(s) => {
            exchange_io(
                s, method, path, req_head, req_body, read_buf, on_head, on_chunk,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn exchange_io<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    method: &str,
    path: &str,
    req_head: &[u8],
    req_body: &[u8],
    read_buf: &mut Vec<u8>,
    on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
    mut on_chunk: impl FnMut(&[u8]) -> Result<()>,
) -> Result<Exchange> {
    let is_head = method == "HEAD";
    read_buf.resize(READ_BUF_SIZE, 0);
    let mut filled = 0;
    let early = send_request(stream, req_head, req_body, read_buf, &mut filled)
        .await
        .with_context(|| format!("{method} {path}"))?;
    // The rest of the request was never sent, so the connection cannot carry another one.
    let sent = early.is_none();
    let head = match early {
        Some(head) => head,
        None => read_head(stream, read_buf, &mut filled)
            .await
            .with_context(|| format!("{method} {path}"))?,
    };

    if !(200..300).contains(&head.status) {
        let mut err_body = Vec::new();
        let status = hyper::StatusCode::from_u16(head.status)
            .map_or_else(|_| head.status.to_string(), |s| s.to_string());
        let read = read_body_io(stream, &head, is_head, read_buf, filled, &mut |chunk| {
            let remaining = MAX_ERROR_BODY.saturating_sub(err_body.len());
            err_body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            Ok(())
        })
        .await;
        let (keep_alive, detail) = match read {
            Ok(keep_alive) => {
                let text = String::from_utf8_lossy(&err_body);
                let code = text
                    .split_once("<Code>")
                    .and_then(|(_, rest)| rest.split_once("</Code>"))
                    .map_or("", |(code, _)| code);
                (keep_alive, format!(" {code}"))
            }
            Err(e) => (false, format!(": {e}")),
        };
        return Ok(Exchange {
            keep_alive: sent && keep_alive,
            failure: Some(HttpFailure {
                status: head.status,
                message: format!("{method} {path}: {status}{detail}"),
            }),
        });
    }

    on_head(&head, &read_buf[..head.header_end])?;
    let keep_alive = read_body_io(stream, &head, is_head, read_buf, filled, &mut on_chunk).await?;
    Ok(Exchange {
        keep_alive: sent && keep_alive,
        failure: None,
    })
}

/// Send and flush the request. Whenever the write blocks, watch for a response too: a server may
/// reject an upload without reading all of it, and its status matters more than the broken pipe.
/// Returns the head of such an early response.
async fn send_request<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    mut head: &[u8],
    mut body: &[u8],
    read_buf: &mut [u8],
    filled: &mut usize,
) -> Result<Option<ResponseHead>> {
    enum Step {
        Wrote(usize),
        Flushed,
        Read(usize),
    }
    loop {
        let step = poll_fn(|cx| {
            let out = Pin::new(&mut *stream);
            let written = if head.is_empty() && body.is_empty() {
                // TLS keeps records it could not write yet, and only a flush sends them.
                out.poll_flush(cx).map_ok(|()| Step::Flushed)
            } else {
                out.poll_write_vectored(cx, &[IoSlice::new(head), IoSlice::new(body)])
                    .map_ok(Step::Wrote)
            };
            if written.is_ready() {
                return written;
            }
            let mut buf = ReadBuf::new(&mut read_buf[*filled..]);
            Pin::new(&mut *stream)
                .poll_read(cx, &mut buf)
                .map_ok(|()| Step::Read(buf.filled().len()))
        })
        .await;
        match step {
            Ok(Step::Wrote(0)) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
            Ok(Step::Wrote(n)) => {
                let from_head = n.min(head.len());
                head = &head[from_head..];
                body = &body[n - from_head..];
            }
            Ok(Step::Flushed) => return Ok(None),
            Ok(Step::Read(0)) => return Err(closed("request was sent").into()),
            Ok(Step::Read(n)) => {
                *filled += n;
                if let Some(head) = take_head(read_buf, filled)? {
                    return Ok(Some(head));
                }
            }
            // The server may have answered before it closed the connection.
            Err(error) => {
                return read_head(stream, read_buf, filled)
                    .await
                    .map(Some)
                    .map_err(|_| error.into());
            }
        }
    }
}

async fn read_head<S: AsyncRead + Unpin>(
    stream: &mut S,
    read_buf: &mut [u8],
    filled: &mut usize,
) -> Result<ResponseHead> {
    loop {
        if let Some(head) = take_head(read_buf, filled)? {
            return Ok(head);
        }
        *filled += read_some(stream, &mut read_buf[*filled..], "response headers").await?;
    }
}

/// Parse the final response head once it is complete, dropping interim 1xx responses.
fn take_head(read_buf: &mut [u8], filled: &mut usize) -> Result<Option<ResponseHead>> {
    while let Some(head) = parse_response_head(&read_buf[..*filled])? {
        if !(100..200).contains(&head.status) || head.status == 101 {
            return Ok(Some(head));
        }
        read_buf.copy_within(head.header_end..*filled, 0);
        *filled -= head.header_end;
    }
    ensure!(
        *filled < read_buf.len(),
        "HTTP response headers exceeded {} bytes",
        read_buf.len()
    );
    Ok(None)
}

/// Read at least one byte. The error keeps its kind, so `--read-retries` can recognise it.
async fn read_some<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
    expected: &str,
) -> io::Result<usize> {
    match stream.read(buf).await? {
        0 => Err(closed(expected)),
        n => Ok(n),
    }
}

fn closed(expected: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        format!("connection closed before the {expected}"),
    )
}

async fn read_body_io<S: AsyncRead + Unpin>(
    stream: &mut S,
    head: &ResponseHead,
    is_head: bool,
    read_buf: &mut [u8],
    filled: usize,
    on_chunk: &mut impl FnMut(&[u8]) -> Result<()>,
) -> Result<bool> {
    if is_head || head.status == 204 || head.status == 304 {
        return Ok(!head.close && filled == head.header_end);
    }
    if head.chunked {
        read_chunked_io(stream, read_buf, head.header_end, filled, on_chunk).await?;
        return Ok(!head.close);
    }
    if let Some(mut remaining) = head.content_length {
        let already = filled - head.header_end;
        let initial = already.min(remaining);
        if initial > 0 {
            on_chunk(&read_buf[head.header_end..head.header_end + initial])?;
            remaining -= initial;
        }
        while remaining > 0 {
            let cap = read_buf.len().min(remaining);
            let n = read_some(stream, &mut read_buf[..cap], "response body ended").await?;
            on_chunk(&read_buf[..n])?;
            remaining -= n;
        }
        return Ok(!head.close && already <= head.content_length.unwrap());
    }
    // Close-delimited body (no Content-Length, not chunked)
    if filled > head.header_end {
        on_chunk(&read_buf[head.header_end..filled])?;
    }
    loop {
        let n = stream.read(read_buf).await?;
        if n == 0 {
            break;
        }
        on_chunk(&read_buf[..n])?;
    }
    Ok(false)
}

async fn read_chunked_io<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
    mut pos: usize,
    mut filled: usize,
    on_chunk: &mut impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    loop {
        // Read chunk-size line ending in \r\n
        let line_len = loop {
            if let Some(rel) = find_crlf(&buf[pos..filled]) {
                break rel;
            }
            if pos > 0 {
                let rem = filled - pos;
                buf.copy_within(pos..filled, 0);
                pos = 0;
                filled = rem;
            }
            ensure!(filled < buf.len(), "chunk header line too long");
            filled += read_some(stream, &mut buf[filled..], "next chunk").await?;
        };
        let size_line = &buf[pos..pos + line_len];
        let hex_part = size_line.split(|&b| b == b';').next().unwrap_or(size_line);
        let hex_part = trim_ascii_ows(hex_part);
        let mut chunk_size = 0usize;
        ensure!(!hex_part.is_empty(), "empty chunk size");
        for &b in hex_part {
            let digit = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => anyhow::bail!("invalid hex digit in chunk size"),
            };
            chunk_size = chunk_size
                .checked_mul(16)
                .and_then(|v| v.checked_add(usize::from(digit)))
                .context("chunk size overflow")?;
        }
        pos += line_len + 2;

        if chunk_size == 0 {
            // Drain optional trailer headers until empty line \r\n
            loop {
                let trailer_len = loop {
                    if let Some(rel) = find_crlf(&buf[pos..filled]) {
                        break rel;
                    }
                    if pos > 0 {
                        let rem = filled - pos;
                        buf.copy_within(pos..filled, 0);
                        pos = 0;
                        filled = rem;
                    }
                    ensure!(filled < buf.len(), "chunk trailer line too long");
                    filled += read_some(stream, &mut buf[filled..], "chunk trailer").await?;
                };
                pos += trailer_len + 2;
                if trailer_len == 0 {
                    return Ok(());
                }
            }
        }

        // Deliver chunk_size bytes
        let mut remaining = chunk_size;
        while remaining > 0 {
            if pos < filled {
                let avail = (filled - pos).min(remaining);
                on_chunk(&buf[pos..pos + avail])?;
                pos += avail;
                remaining -= avail;
            } else {
                pos = 0;
                filled = read_some(stream, buf, "chunk ended").await?;
            }
        }

        // Consume trailing \r\n after chunk data
        while filled - pos < 2 {
            if pos > 0 {
                let rem = filled - pos;
                buf.copy_within(pos..filled, 0);
                pos = 0;
                filled = rem;
            }
            filled += read_some(stream, &mut buf[filled..], "chunk ended").await?;
        }
        ensure!(
            buf[pos] == b'\r' && buf[pos + 1] == b'\n',
            "missing CRLF after chunk"
        );
        pos += 2;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{AsyncWriteExt, BufStream};

    #[tokio::test]
    async fn handles_content_length_100_continue_chunked_and_http10() -> Result<()> {
        // 1. 100-Continue followed by 200 Content-Length
        let (mut client, mut server) = tokio::io::duplex(4096);
        let srv = tokio::spawn(async move {
            let mut req = [0u8; 64];
            let _ = server.read(&mut req).await.unwrap();
            server
                .write_all(
                    b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"abc\"\r\n\r\nhello",
                )
                .await
                .unwrap();
        });
        let mut buf = vec![0u8; READ_BUF_SIZE];
        let mut etag = String::new();
        let mut body = Vec::new();
        let done = exchange_io(
            &mut client,
            "GET",
            "/k",
            b"GET /k HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            &mut buf,
            |h, b| {
                assert_eq!(h.status, 200);
                etag = h.slice(b, h.etag).unwrap().to_owned();
                Ok(())
            },
            |c| {
                body.extend_from_slice(c);
                Ok(())
            },
        )
        .await
        .unwrap();
        srv.await?;
        assert!(done.keep_alive && done.failure.is_none());
        assert_eq!(etag, "\"abc\"");
        assert_eq!(body, b"hello");

        // 2. Chunked transfer encoding split in tiny fragments with extension & trailer
        let (mut client, mut server) = tokio::io::duplex(4096);
        let srv = tokio::spawn(async move {
            let mut req = [0u8; 64];
            let _ = server.read(&mut req).await.unwrap();
            let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: yes\r\n\r\n";
            for piece in raw.chunks(3) {
                server.write_all(piece).await.unwrap();
            }
        });
        body.clear();
        let done = exchange_io(
            &mut client,
            "GET",
            "/c",
            b"GET /c HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            &mut buf,
            |h, _| {
                assert!(h.chunked);
                Ok(())
            },
            |c| {
                body.extend_from_slice(c);
                Ok(())
            },
        )
        .await
        .unwrap();
        srv.await?;
        assert!(done.keep_alive && done.failure.is_none());
        assert_eq!(body, b"hello world");

        // 3. HTTP/1.0 close-delimited body (Python BaseHTTPRequestHandler style)
        let (mut client, mut server) = tokio::io::duplex(4096);
        let srv = tokio::spawn(async move {
            let mut req = [0u8; 64];
            let _ = server.read(&mut req).await.unwrap();
            server
                .write_all(b"HTTP/1.0 200 OK\r\n\r\nlegacy-body")
                .await
                .unwrap();
            server.shutdown().await.unwrap();
        });
        body.clear();
        let done = exchange_io(
            &mut client,
            "GET",
            "/v10",
            b"GET /v10 HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            &mut buf,
            |h, _| {
                assert!(h.close);
                Ok(())
            },
            |c| {
                body.extend_from_slice(c);
                Ok(())
            },
        )
        .await
        .unwrap();
        srv.await?;
        assert!(!done.keep_alive && done.failure.is_none());
        assert_eq!(body, b"legacy-body");

        // 4. Error response extracts S3 <Code>
        let (mut client, mut server) = tokio::io::duplex(4096);
        let srv = tokio::spawn(async move {
            let mut req = [0u8; 64];
            let _ = server.read(&mut req).await.unwrap();
            let xml = b"<Error><Code>NoSuchKey</Code></Error>";
            let resp = format!(
                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n",
                xml.len()
            );
            server.write_all(resp.as_bytes()).await.unwrap();
            server.write_all(xml).await.unwrap();
        });
        let done = exchange_io(
            &mut client,
            "GET",
            "/missing",
            b"GET /missing HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            &mut buf,
            |_, _| Ok(()),
            |_| Ok(()),
        )
        .await
        .unwrap();
        srv.await?;
        assert!(
            done.keep_alive,
            "an error response must not cost the connection"
        );
        let failure = done.failure.unwrap();
        assert_eq!(failure.status, 404);
        assert!(failure.message.contains("NoSuchKey"), "{}", failure.message);
        Ok(())
    }

    /// Run one upload of `size` bytes, failing if it hangs.
    async fn put<S: AsyncRead + AsyncWrite + Unpin>(
        client: &mut S,
        size: usize,
    ) -> Result<Exchange> {
        let body = vec![7; size];
        let mut buf = Vec::new();
        let work = exchange_io(
            client,
            "PUT",
            "/k",
            b"PUT /k HTTP/1.1\r\n\r\n",
            &body,
            &mut buf,
            |_, _| Ok(()),
            |_| Ok(()),
        );
        tokio::time::timeout(Duration::from_secs(5), work)
            .await
            .expect("upload hung")
    }

    #[tokio::test]
    async fn flushes_streams_that_buffer_writes() -> Result<()> {
        let (client, mut server) = tokio::io::duplex(256);
        let srv = tokio::spawn(async move {
            server.read_exact(&mut [0; 19 + 100]).await?;
            server
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
        });
        // Like rustls, `BufStream` accepts bytes that only a flush sends.
        assert!(put(&mut BufStream::new(client), 100).await?.keep_alive);
        srv.await??;
        Ok(())
    }

    #[tokio::test]
    async fn reports_the_status_of_a_rejected_upload() -> Result<()> {
        for close in [false, true] {
            let (mut client, mut server) = tokio::io::duplex(256);
            server
                .write_all(
                    b"HTTP/1.1 100 Continue\r\n\r\n\
                      HTTP/1.1 503 Slow Down\r\nContent-Length: 0\r\n\r\n",
                )
                .await?;
            let server = (!close).then_some(server);
            let done = put(&mut client, 4096).await?;
            assert_eq!(done.failure.unwrap().status, 503);
            assert!(!done.keep_alive, "the request was only partly sent");
            drop(server);
        }
        Ok(())
    }

    #[tokio::test]
    async fn early_disconnects_are_retryable() -> Result<()> {
        for response in [
            &b""[..],
            b"HTTP/1.1 200 OK\r\nContent-Le",
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhe",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhe",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
        ] {
            let (mut client, mut server) = tokio::io::duplex(256);
            let srv = tokio::spawn(async move {
                server.read_exact(&mut [0; 19]).await?;
                server.write_all(response).await
            });
            let error = put(&mut client, 0).await.err().expect("truncated response");
            srv.await??;
            assert!(crate::retry::eligible(&error), "{error:#}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_quiet_connections_are_reused() -> Result<()> {
        let (mut client, mut server) = tokio::io::duplex(256);
        assert!(is_quiet(&mut client).await);
        server
            .write_all(b"HTTP/1.1 408 Request Timeout\r\n\r\n")
            .await?;
        assert!(!is_quiet(&mut client).await);

        let (mut client, server) = tokio::io::duplex(256);
        drop(server);
        assert!(!is_quiet(&mut client).await);
        Ok(())
    }
}
