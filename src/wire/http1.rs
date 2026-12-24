//! Zero-allocation single-task HTTP/1.1 keep-alive client framing and response parser.

use anyhow::{Context, Result, ensure};
use std::io::IoSlice;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};
use tokio_rustls::client::TlsStream;

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_ERROR_BODY: usize = 64 * 1024;
pub const READ_BUF_SIZE: usize = 64 * 1024;

pub enum DirectStream {
    Tcp(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl DirectStream {
    #[inline]
    pub async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Tcp(s) => s.write_all(buf).await,
            Self::Tls(s) => s.write_all(buf).await,
        }
    }

    #[inline]
    pub async fn write_all_pair(&mut self, head: &[u8], body: &[u8]) -> std::io::Result<()> {
        if body.is_empty() {
            return self.write_all(head).await;
        }
        match self {
            Self::Tcp(s) => write_vectored_pair(s, head, body).await,
            Self::Tls(s) => {
                s.write_all(head).await?;
                s.write_all(body).await
            }
        }
    }
}

async fn write_vectored_pair<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut head: &[u8],
    mut body: &[u8],
) -> std::io::Result<()> {
    while !head.is_empty() {
        let bufs = [IoSlice::new(head), IoSlice::new(body)];
        let n = writer.write_vectored(&bufs).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write whole request",
            ));
        }
        if n < head.len() {
            head = &head[n..];
        } else {
            let body_written = n - head.len();
            head = &[];
            body = &body[body_written..];
        }
    }
    if !body.is_empty() {
        writer.write_all(body).await?;
    }
    Ok(())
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

#[derive(Debug)]
pub enum ExchangeError {
    /// Failed before any response bytes were received (safe to reconnect on idle keep-alive).
    BeforeResponse(anyhow::Error),
    /// Server returned a non-2xx HTTP status or failed mid-response.
    Other(anyhow::Error),
}

impl From<anyhow::Error> for ExchangeError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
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

/// Execute a single HTTP/1.1 request/response exchange on an arbitrary `AsyncRead + AsyncWrite` stream.
/// Returns `Ok(keep_alive)` on 2xx response.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub async fn exchange_io<S>(
    stream: &mut S,
    method: &str,
    path: &str,
    req_head: &[u8],
    req_body: &[u8],
    is_head: bool,
    read_buf: &mut Vec<u8>,
    on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
    mut on_chunk: impl FnMut(&[u8]) -> Result<()>,
) -> std::result::Result<bool, ExchangeError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if req_body.is_empty() {
        stream.write_all(req_head).await.map_err(|e| {
            ExchangeError::BeforeResponse(anyhow::Error::new(e).context(format!("{method} {path}")))
        })?;
    } else {
        write_vectored_pair(stream, req_head, req_body)
            .await
            .map_err(|e| {
                ExchangeError::BeforeResponse(
                    anyhow::Error::new(e).context(format!("{method} {path}")),
                )
            })?;
    }
    read_response_io(
        stream,
        method,
        path,
        is_head,
        read_buf,
        on_head,
        &mut on_chunk,
    )
    .await
}

/// Execute a single HTTP/1.1 request/response exchange on a `DirectStream` (TCP or TLS).
/// Returns `Ok(keep_alive)` on 2xx response.
#[allow(clippy::too_many_arguments)]
pub async fn exchange_direct(
    stream: &mut DirectStream,
    method: &str,
    path: &str,
    req_head: &[u8],
    req_body: &[u8],
    is_head: bool,
    read_buf: &mut Vec<u8>,
    on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
    mut on_chunk: impl FnMut(&[u8]) -> Result<()>,
) -> std::result::Result<bool, ExchangeError> {
    stream
        .write_all_pair(req_head, req_body)
        .await
        .map_err(|e| {
            ExchangeError::BeforeResponse(anyhow::Error::new(e).context(format!("{method} {path}")))
        })?;
    match stream {
        DirectStream::Tcp(s) => {
            read_response_io(s, method, path, is_head, read_buf, on_head, &mut on_chunk).await
        }
        DirectStream::Tls(s) => {
            read_response_io(s, method, path, is_head, read_buf, on_head, &mut on_chunk).await
        }
    }
}

async fn read_response_io<S: AsyncRead + Unpin>(
    stream: &mut S,
    method: &str,
    path: &str,
    is_head: bool,
    read_buf: &mut Vec<u8>,
    on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
    on_chunk: &mut impl FnMut(&[u8]) -> Result<()>,
) -> std::result::Result<bool, ExchangeError> {
    if read_buf.len() < READ_BUF_SIZE {
        read_buf.resize(READ_BUF_SIZE, 0);
    }
    let mut filled = 0usize;
    let mut received_any = false;
    let head = loop {
        if filled > 0
            && let Some(head) = parse_response_head(&read_buf[..filled])?
        {
            if (100..200).contains(&head.status) && head.status != 101 {
                let rest = filled - head.header_end;
                read_buf.copy_within(head.header_end..filled, 0);
                filled = rest;
                continue;
            }
            break head;
        }
        if filled >= MAX_HEADER_BYTES {
            return Err(ExchangeError::Other(anyhow::anyhow!(
                "{method} {path}: HTTP response headers exceeded {MAX_HEADER_BYTES} bytes"
            )));
        }
        if filled == read_buf.len() {
            read_buf.resize((read_buf.len() * 2).min(MAX_HEADER_BYTES), 0);
        }
        let n = stream.read(&mut read_buf[filled..]).await.map_err(|e| {
            let err = anyhow::Error::new(e).context(format!("{method} {path}"));
            if !received_any {
                ExchangeError::BeforeResponse(err)
            } else {
                ExchangeError::Other(err)
            }
        })?;
        if n == 0 {
            let err = anyhow::anyhow!("{method} {path}: connection closed before response headers");
            return Err(if !received_any {
                ExchangeError::BeforeResponse(err)
            } else {
                ExchangeError::Other(err)
            });
        }
        received_any = true;
        filled += n;
    };

    if !(200..300).contains(&head.status) {
        let mut err_body = Vec::new();
        let status_code = hyper::StatusCode::from_u16(head.status)
            .map(|s| s.to_string())
            .unwrap_or_else(|_| head.status.to_string());
        let read_err = read_body_io(stream, &head, is_head, read_buf, filled, &mut |chunk| {
            let remaining = MAX_ERROR_BODY.saturating_sub(err_body.len());
            if remaining > 0 {
                err_body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            Ok(())
        })
        .await;
        if let Err(e) = read_err {
            return Err(ExchangeError::Other(
                crate::retry::HttpFailure {
                    status: head.status,
                    message: format!("{method} {path}: {status_code}: {e}"),
                }
                .into(),
            ));
        }
        let text = String::from_utf8_lossy(&err_body);
        let code = text
            .split_once("<Code>")
            .and_then(|(_, rest)| rest.split_once("</Code>"))
            .map_or("", |(code, _)| code);
        return Err(ExchangeError::Other(
            crate::retry::HttpFailure {
                status: head.status,
                message: format!("{method} {path}: {status_code} {code}"),
            }
            .into(),
        ));
    }

    on_head(&head, &read_buf[..head.header_end])?;
    let keep_alive = read_body_io(stream, &head, is_head, read_buf, filled, on_chunk).await?;
    Ok(keep_alive)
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
            let n = stream.read(&mut read_buf[..cap]).await?;
            ensure!(n > 0, "unexpected EOF reading HTTP response body");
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
            let n = stream.read(&mut buf[filled..]).await?;
            ensure!(n > 0, "unexpected EOF reading chunk header");
            filled += n;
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
                    let n = stream.read(&mut buf[filled..]).await?;
                    ensure!(n > 0, "unexpected EOF reading chunk trailer");
                    filled += n;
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
                let n = stream.read(buf).await?;
                ensure!(n > 0, "unexpected EOF inside chunk body");
                filled = n;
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
            let n = stream.read(&mut buf[filled..]).await?;
            ensure!(n > 0, "unexpected EOF reading chunk CRLF");
            filled += n;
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
        let keep = exchange_io(
            &mut client,
            "GET",
            "/k",
            b"GET /k HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            false,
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
        assert!(keep);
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
        let keep = exchange_io(
            &mut client,
            "GET",
            "/c",
            b"GET /c HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            false,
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
        assert!(keep);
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
        let keep = exchange_io(
            &mut client,
            "GET",
            "/v10",
            b"GET /v10 HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            false,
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
        assert!(!keep);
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
        let err = exchange_io(
            &mut client,
            "GET",
            "/missing",
            b"GET /missing HTTP/1.1\r\nHost: x\r\n\r\n",
            &[],
            false,
            &mut buf,
            |_, _| Ok(()),
            |_| Ok(()),
        )
        .await
        .unwrap_err();
        srv.await?;
        match err {
            ExchangeError::Other(e) => {
                let hf = e.downcast_ref::<crate::retry::HttpFailure>().unwrap();
                assert_eq!(hf.status, 404);
                assert!(hf.message.contains("NoSuchKey"), "{}", hf.message);
            }
            ExchangeError::BeforeResponse(e) => panic!("unexpected BeforeResponse: {e}"),
        }
        Ok(())
    }
}
