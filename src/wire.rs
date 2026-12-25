pub mod http1;
pub mod options;
pub mod s3xml;

use crate::Dataset;
use anyhow::{Context, Result};
use aws_config::default_provider::credentials::DefaultCredentialsChain;
use aws_lc_rs::{digest, hmac as lc_hmac};
use aws_sdk_s3::config::{Credentials, ProvideCredentials, Region, SharedCredentialsProvider};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use http_body_util::{BodyExt, Full, Limited};
use http1::{DirectStream, READ_BUF_SIZE, ResponseHead, exchange_direct};
use hyper::{Method, Request, Response, body::Incoming, client::conn::http1::SendRequest};
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use std::{
    io::Write as _,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::{Mutex, Semaphore},
};
use tokio_rustls::TlsConnector;

const EMPTY_SHA256_HEX: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const COALESCE_BODY_LIMIT: usize = 16 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Wire {
    endpoints: Vec<HttpTarget>,
    prefixes: Vec<String>,
    region: String,
    authentication: Option<Authentication>,
    cache_reads: bool,
    signature_v2: bool,
    options: options::Options,
    hashers: Arc<Semaphore>,
}

struct Authentication {
    provider: SharedCredentialsProvider,
    credentials: Mutex<Credentials>,
}

impl Wire {
    pub async fn new(
        d: &Dataset,
        endpoint: Option<&str>,
        signed: bool,
        load: &crate::Load,
    ) -> Result<Self> {
        let authentication = if signed {
            let provider = SharedCredentialsProvider::new(
                DefaultCredentialsChain::builder()
                    .region(Region::new(d.region.clone()))
                    .build()
                    .await,
            );
            Some(Authentication {
                credentials: Mutex::new(provider.provide_credentials().await?),
                provider,
            })
        } else {
            None
        };
        let endpoint = endpoint
            .map(str::to_owned)
            .unwrap_or_else(|| format!("https://s3.{}.amazonaws.com", d.region));
        let url = url::Url::parse(&endpoint)?;
        let endpoint_path = url.path().trim_end_matches('/');
        let (mut endpoints, prefixes) = match url.host() {
            Some(url::Host::Domain(domain)) if d.virtual_host => (
                d.buckets()
                    .map(|bucket| HttpTarget::new(&url, format!("{bucket}.{domain}")))
                    .collect::<Result<_>>()?,
                d.buckets().map(|_| endpoint_path.to_owned()).collect(),
            ),
            _ => (
                vec![HttpTarget::from_url(&url)?],
                d.buckets()
                    .map(|bucket| format!("{endpoint_path}/{}", encode(bucket)))
                    .collect(),
            ),
        };
        for target in &mut endpoints {
            target.interface.clone_from(&d.interface);
        }
        Ok(Self {
            endpoints,
            prefixes,
            region: d.region.clone(),
            authentication,
            cache_reads: d.objects == 1,
            signature_v2: load.signature_v2,
            options: load
                .signed_options
                .then(options::Options::read)
                .transpose()?
                .unwrap_or_default(),
            hashers: Arc::new(Semaphore::new(
                std::thread::available_parallelism().map_or(1, usize::from),
            )),
        })
    }

    fn endpoint_index(&self, bucket: usize) -> usize {
        if self.endpoints.len() == 1 { 0 } else { bucket }
    }

    async fn fresh_credentials(&self) -> Result<Option<Credentials>> {
        let Some(authentication) = &self.authentication else {
            return Ok(None);
        };
        let mut credentials = authentication.credentials.lock().await;
        if expiring(&credentials) {
            *credentials = authentication.provider.provide_credentials().await?;
        }
        Ok(Some(credentials.clone()))
    }
}

pub fn validate_interface(name: &str) -> Result<()> {
    anyhow::ensure!(
        !name.is_empty() && name.len() < 16 && !name.as_bytes().contains(&0),
        "invalid network interface"
    );
    #[cfg(target_os = "linux")]
    {
        tokio::net::TcpSocket::new_v4()?
            .bind_device(Some(name.as_bytes()))
            .with_context(|| format!("bind S3 interface {name}"))?;
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    anyhow::bail!("interface binding requires Linux")
}

pub struct HttpTarget {
    interface: Option<String>,
    address: String,
    pub host: String,
    tls: Option<(TlsConnector, ServerName<'static>)>,
}

pub type HttpConnection = Option<SendRequest<Full<Bytes>>>;

impl HttpTarget {
    pub fn from_url(url: &url::Url) -> Result<Self> {
        Self::new(url, url.host_str().context("endpoint host")?.to_owned())
    }

    fn new(url: &url::Url, name: String) -> Result<Self> {
        let port = url.port_or_known_default().context("endpoint port")?;
        let tls = if url.scheme() == "https" {
            let mut roots = rustls::RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            if let Some(path) = std::env::var_os("AWS_CA_BUNDLE") {
                for cert in CertificateDer::pem_file_iter(path).context("read AWS_CA_BUNDLE")? {
                    roots.add(cert?)?;
                }
            }
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()?
                .with_root_certificates(roots)
                .with_no_client_auth();
            let server = ServerName::try_from(name.trim_matches(['[', ']']).to_owned())?;
            Some((TlsConnector::from(Arc::new(config)), server))
        } else {
            None
        };
        Ok(Self {
            interface: None,
            address: format!("{name}:{port}"),
            host: url
                .port()
                .map_or_else(|| name.clone(), |p| format!("{name}:{p}")),
            tls,
        })
    }

    async fn tcp(&self) -> Result<TcpStream> {
        let Some(name) = &self.interface else {
            return Ok(TcpStream::connect(&self.address).await?);
        };
        #[cfg(not(target_os = "linux"))]
        anyhow::bail!("cannot bind interface {name} on this platform");
        #[cfg(target_os = "linux")]
        {
            let mut last = None;
            for address in tokio::net::lookup_host(&self.address).await? {
                let socket = if address.is_ipv4() {
                    tokio::net::TcpSocket::new_v4()?
                } else {
                    tokio::net::TcpSocket::new_v6()?
                };
                socket.bind_device(Some(name.as_bytes()))?;
                match socket.connect(address).await {
                    Ok(stream) => return Ok(stream),
                    Err(error) => last = Some(error),
                }
            }
            Err(last.context("no resolved S3 addresses")?)
                .with_context(|| format!("connect via {name}"))
        }
    }

    async fn connect_direct(&self) -> Result<DirectStream> {
        let connect = async {
            let tcp = self.tcp().await?;
            tcp.set_nodelay(true)?;
            anyhow::Ok(match &self.tls {
                Some((tls, name)) => {
                    DirectStream::Tls(Box::new(tls.connect(name.clone(), tcp).await?))
                }
                None => DirectStream::Tcp(tcp),
            })
        };
        tokio::time::timeout(CONNECT_TIMEOUT, connect)
            .await
            .unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()))
            .with_context(|| format!("connect {}", self.address))
    }

    async fn connect(&self) -> Result<SendRequest<Full<Bytes>>> {
        let tcp = self
            .tcp()
            .await
            .with_context(|| format!("connect {}", self.address))?;
        tcp.set_nodelay(true)?;
        match &self.tls {
            Some((tls, name)) => handshake(tls.connect(name.clone(), tcp).await?).await,
            None => handshake(tcp).await,
        }
    }

    pub async fn send(
        &self,
        connection: &mut HttpConnection,
        request: Request<Full<Bytes>>,
    ) -> Result<Response<Incoming>> {
        let mut send = connection.take();
        if let Some(open) = &mut send
            && open.ready().await.is_err()
        {
            send = None;
        }
        let mut send = match send {
            Some(open) => open,
            None => Box::pin(self.connect()).await?,
        };
        let response = send.send_request(request).await;
        *connection = Some(send);
        Ok(response?)
    }
}

async fn handshake<T>(io: T) -> Result<SendRequest<Full<Bytes>>>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut send, connection) = hyper::client::conn::http1::handshake(TokioIo::new(io)).await?;
    tokio::spawn(connection);
    send.ready().await?;
    Ok(send)
}

fn expiring(credentials: &Credentials) -> bool {
    credentials
        .expiry()
        .is_some_and(|at| at < SystemTime::now() + Duration::from_secs(300))
}

struct CachedRawRead {
    bucket: usize,
    method: &'static str,
    key: String,
    path: String,
    raw: Vec<u8>,
}

pub struct Conn {
    wire: Arc<Wire>,
    direct: Vec<Option<DirectStream>>,
    connections: Vec<HttpConnection>,
    /// Idle connections and buffers for concurrent multipart parts, kept between uploads.
    pub parts: Vec<(Conn, Vec<u8>)>,
    credentials: Option<Credentials>,
    timestamp: Option<i64>,
    amz_date: String,
    key_date: String,
    v2_date: String,
    scope: String,
    cred_prefix: String,
    hmac_key: Option<lc_hmac::Key>,
    ipad_block: [u8; 64],
    opad_block: [u8; 64],
    has_hmac: bool,
    to_sign_prefix_len: usize,
    cached_read: Option<Box<CachedRawRead>>,
    // Reusable scratch buffers (zero allocations on hot path)
    path_buf: String,
    canonical_buf: Vec<u8>,
    signed_buf: String,
    to_sign_buf: Vec<u8>,
    req_buf: Vec<u8>,
    read_buf: Vec<u8>,
}

impl Conn {
    pub async fn new(wire: Arc<Wire>) -> Result<Self> {
        let credentials = wire.fresh_credentials().await?;
        let count = wire.endpoints.len();
        let direct = (0..count).map(|_| None).collect();
        let connections = (0..count).map(|_| None).collect();
        Ok(Self {
            wire,
            direct,
            connections,
            parts: Vec::new(),
            credentials,
            timestamp: None,
            amz_date: String::with_capacity(16),
            key_date: String::with_capacity(8),
            v2_date: String::with_capacity(32),
            scope: String::with_capacity(64),
            cred_prefix: String::with_capacity(128),
            hmac_key: None,
            ipad_block: [0; 64],
            opad_block: [0; 64],
            has_hmac: false,
            to_sign_prefix_len: 0,
            cached_read: None,
            path_buf: String::with_capacity(128),
            canonical_buf: Vec::with_capacity(512),
            signed_buf: String::with_capacity(128),
            to_sign_buf: Vec::with_capacity(320),
            req_buf: Vec::with_capacity(1024),
            read_buf: vec![0u8; READ_BUF_SIZE],
        })
    }

    async fn prepare_signing(&mut self) -> Result<()> {
        if self.credentials.as_ref().is_some_and(expiring) {
            self.credentials = Box::pin(self.wire.fresh_credentials()).await?;
            self.key_date.clear();
            self.hmac_key = None;
            self.has_hmac = false;
            self.cached_read = None;
        }
        let credentials = self
            .credentials
            .as_ref()
            .context("S3 request requires credentials")?;
        let secs = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        let mut date_changed = false;
        if self.timestamp != Some(secs) {
            let now = chrono::DateTime::from_timestamp(secs, 0).unwrap_or_else(chrono::Utc::now);
            self.amz_date.clear();
            use std::fmt::Write;
            let _ = write!(self.amz_date, "{}", now.format("%Y%m%dT%H%M%SZ"));
            if self.wire.signature_v2 {
                self.v2_date.clear();
                let _ = write!(self.v2_date, "{}", now.format("%a, %d %b %Y %H:%M:%S GMT"));
            }
            self.timestamp = Some(secs);
            self.cached_read = None;
            date_changed = true;
        }
        let date = &self.amz_date[..8];
        if self.key_date != date || !self.has_hmac {
            let mut secret = Vec::with_capacity(4 + credentials.secret_access_key().len());
            secret.extend_from_slice(b"AWS4");
            secret.extend_from_slice(credentials.secret_access_key().as_bytes());
            let k_date = hmac_sha256_raw(&secret, date.as_bytes());
            let k_region = hmac_sha256_raw(&k_date, self.wire.region.as_bytes());
            let k_service = hmac_sha256_raw(&k_region, b"s3");
            let k_signing = hmac_sha256_raw(&k_service, b"aws4_request");
            self.hmac_key = Some(lc_hmac::Key::new(lc_hmac::HMAC_SHA256, &k_signing));
            self.ipad_block = [0x36; 64];
            self.opad_block = [0x5c; 64];
            for i in 0..32 {
                self.ipad_block[i] ^= k_signing[i];
                self.opad_block[i] ^= k_signing[i];
            }
            self.has_hmac = true;
            self.key_date.clear();
            self.key_date.push_str(date);
            self.scope.clear();
            use std::fmt::Write;
            let _ = write!(self.scope, "{}/{}/s3/aws4_request", date, self.wire.region);
            self.cred_prefix.clear();
            let _ = write!(
                self.cred_prefix,
                "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders=",
                credentials.access_key_id(),
                self.scope
            );
            date_changed = true;
        }
        if date_changed {
            // Pre-populate `[ipad_block (64B) || "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"]`
            // so per-request HMAC signing only appends the 64-byte canon_hex!
            self.to_sign_buf.clear();
            self.to_sign_buf.extend_from_slice(&self.ipad_block);
            self.to_sign_buf.extend_from_slice(b"AWS4-HMAC-SHA256\n");
            self.to_sign_buf.extend_from_slice(self.amz_date.as_bytes());
            self.to_sign_buf.push(b'\n');
            self.to_sign_buf.extend_from_slice(self.scope.as_bytes());
            self.to_sign_buf.push(b'\n');
            self.to_sign_prefix_len = self.to_sign_buf.len();
        }
        Ok(())
    }

    /// Execute an S3 object request (`GET`, `HEAD`, `PUT`, `DELETE`) over the direct zero-alloc HTTP/1.1 stream.
    #[allow(clippy::too_many_arguments)]
    pub async fn direct_object(
        &mut self,
        bucket: usize,
        method: &'static str,
        key: &str,
        range: Option<&str>,
        body: &[u8],
        on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
        on_chunk: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        self.direct_raw(
            bucket,
            method,
            false,
            Some(key),
            None,
            &[],
            range,
            body,
            None,
            on_head,
            on_chunk,
        )
        .await
    }

    /// SHA-256 of the upload in `buf[..size]`, computed on another thread when it is large. `None`
    /// leaves small bodies to the signer, and covers requests that don't sign their body.
    pub async fn large_payload_hash(
        &self,
        buf: &mut Vec<u8>,
        size: usize,
    ) -> Result<Option<String>> {
        if size < offload_hash_limit() || self.credentials.is_none() || self.wire.signature_v2 {
            return Ok(None);
        }
        let sha256 = |body: &mut [u8]| hex(digest::digest(&digest::SHA256, body).as_ref());
        offload(&self.wire.hashers, buf, size, sha256)
            .await
            .map(Some)
    }

    /// Generate and hash an upload part in `buf[..size]`, on another thread when it is large.
    pub async fn prepare_part<T: Send + 'static>(
        &self,
        buf: &mut Vec<u8>,
        size: usize,
        work: impl FnOnce(&mut [u8]) -> T + Send + 'static,
    ) -> Result<T> {
        if size < offload_hash_limit() {
            return Ok(work(&mut buf[..size]));
        }
        offload(&self.wire.hashers, buf, size, work).await
    }

    /// Execute an arbitrary S3 HTTP/1.1 request (object, bucket-root list, or multipart) directly on the TCP/TLS stream.
    #[allow(clippy::too_many_arguments)]
    pub async fn direct_raw(
        &mut self,
        bucket: usize,
        method: &'static str,
        path_is_bucket_root: bool,
        key: Option<&str>,
        query: Option<&str>,
        extra_headers: &[(&str, &str)],
        range: Option<&str>,
        body: &[u8],
        precomputed_sha256: Option<&str>,
        on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
        on_chunk: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let endpoint = self.wire.endpoint_index(bucket);

        // Fast path: 1-key cached raw HTTP/1.1 GET/HEAD bytes (zero signing, zero formatting!)
        let cacheable = self.credentials.is_some()
            && self.wire.cache_reads
            && !path_is_bucket_root
            && extra_headers.is_empty()
            && range.is_none()
            && body.is_empty()
            && precomputed_sha256.is_none()
            && matches!(method, "GET" | "HEAD")
            && query.is_none();

        if self.credentials.is_some() {
            self.prepare_signing().await?;
        }

        let use_cached = cacheable
            && key.is_some_and(|key_str| {
                self.cached_read
                    .as_ref()
                    .is_some_and(|c| c.bucket == bucket && c.method == method && c.key == key_str)
            });

        if use_cached {
            let cached = self.cached_read.as_ref().unwrap();
            return execute_direct_on(
                &self.wire,
                &mut self.direct,
                &mut self.read_buf,
                endpoint,
                method,
                &cached.path,
                &cached.raw,
                &[],
                on_head,
                on_chunk,
            )
            .await;
        }

        // Build encoded path into reusable path_buf
        self.path_buf.clear();
        if path_is_bucket_root {
            let prefix = &self.wire.prefixes[bucket];
            if prefix.is_empty() {
                self.path_buf.push('/');
            } else {
                self.path_buf.push_str(prefix);
            }
        } else {
            self.path_buf.push_str(&self.wire.prefixes[bucket]);
            self.path_buf.push('/');
            if let Some(key_str) = key {
                encode_into(key_str, &mut self.path_buf);
            }
        }

        let coalesce = !body.is_empty() && body.len() <= COALESCE_BODY_LIMIT;
        self.build_http1_request(
            bucket,
            method,
            query,
            extra_headers,
            range,
            body,
            precomputed_sha256,
            coalesce,
        )?;

        if cacheable && let Some(key_str) = key {
            self.cached_read = Some(Box::new(CachedRawRead {
                bucket,
                method,
                key: key_str.to_owned(),
                path: self.path_buf.clone(),
                raw: self.req_buf.clone(),
            }));
        }

        let req_body = if coalesce { &[][..] } else { body };
        execute_direct_on(
            &self.wire,
            &mut self.direct,
            &mut self.read_buf,
            endpoint,
            method,
            &self.path_buf,
            &self.req_buf,
            req_body,
            on_head,
            on_chunk,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    fn build_http1_request(
        &mut self,
        bucket: usize,
        method: &'static str,
        query: Option<&str>,
        extra_headers: &[(&str, &str)],
        range: Option<&str>,
        body: &[u8],
        precomputed_sha256: Option<&str>,
        coalesce: bool,
    ) -> Result<()> {
        let wire = &*self.wire;
        let query = query.unwrap_or(&wire.options.query);
        let endpoint = wire.endpoint_index(bucket);
        let host = wire.endpoints[endpoint].host.as_str();
        let path = self.path_buf.as_str();

        self.req_buf.clear();
        // Request line: METHOD path[?query] HTTP/1.1\r\n
        self.req_buf.extend_from_slice(method.as_bytes());
        self.req_buf.push(b' ');
        self.req_buf.extend_from_slice(path.as_bytes());
        if !query.is_empty() {
            self.req_buf.push(b'?');
            self.req_buf.extend_from_slice(query.as_bytes());
        }
        self.req_buf.extend_from_slice(b" HTTP/1.1\r\nhost: ");
        self.req_buf.extend_from_slice(host.as_bytes());
        self.req_buf.extend_from_slice(b"\r\n");

        if let Some(range) = range {
            self.req_buf.extend_from_slice(b"range: ");
            self.req_buf.extend_from_slice(range.as_bytes());
            self.req_buf.extend_from_slice(b"\r\n");
        }
        if !body.is_empty() || matches!(method, "PUT" | "POST") {
            self.req_buf.extend_from_slice(b"content-length: ");
            let _ = write!(self.req_buf, "{}", body.len());
            self.req_buf.extend_from_slice(b"\r\n");
        }

        let Some(credentials) = self.credentials.as_ref() else {
            anyhow::ensure!(
                matches!(method, "GET" | "HEAD"),
                "unsigned object access requires GET or HEAD"
            );
            for (name, value) in extra_headers {
                self.req_buf.extend_from_slice(name.as_bytes());
                self.req_buf.extend_from_slice(b": ");
                self.req_buf.extend_from_slice(value.as_bytes());
                self.req_buf.extend_from_slice(b"\r\n");
            }
            self.req_buf.extend_from_slice(b"\r\n");
            if coalesce {
                self.req_buf.extend_from_slice(body);
            }
            return Ok(());
        };

        let token = credentials.session_token();
        if let Some(token) = token {
            self.req_buf.extend_from_slice(b"x-amz-security-token: ");
            self.req_buf.extend_from_slice(token.as_bytes());
            self.req_buf.extend_from_slice(b"\r\n");
        }

        if wire.signature_v2 {
            let date = &self.v2_date;
            let mut v2_to_sign = Vec::with_capacity(64 + path.len());
            v2_to_sign.extend_from_slice(method.as_bytes());
            v2_to_sign.extend_from_slice(b"\n\n\n");
            v2_to_sign.extend_from_slice(date.as_bytes());
            v2_to_sign.push(b'\n');
            if let Some(token) = token {
                v2_to_sign.extend_from_slice(b"x-amz-security-token:");
                v2_to_sign.extend_from_slice(token.as_bytes());
                v2_to_sign.push(b'\n');
            }
            v2_to_sign.extend_from_slice(path.as_bytes());
            let mut mac =
                Hmac::<sha1::Sha1>::new_from_slice(credentials.secret_access_key().as_bytes())?;
            mac.update(&v2_to_sign);
            let signature = STANDARD.encode(mac.finalize().into_bytes());
            self.req_buf.extend_from_slice(b"date: ");
            self.req_buf.extend_from_slice(date.as_bytes());
            self.req_buf.extend_from_slice(b"\r\nauthorization: AWS ");
            self.req_buf
                .extend_from_slice(credentials.access_key_id().as_bytes());
            self.req_buf.push(b':');
            self.req_buf.extend_from_slice(signature.as_bytes());
            self.req_buf.extend_from_slice(b"\r\n\r\n");
            if coalesce {
                self.req_buf.extend_from_slice(body);
            }
            return Ok(());
        }

        // SigV4 (zero-allocation, aws-lc-rs hardware SHA-256 + cached HMAC key)
        let mut payload_hex_arr = [0u8; 64];
        let payload_hex: &str = if let Some(pre) = precomputed_sha256 {
            pre
        } else if body.is_empty() {
            EMPTY_SHA256_HEX
        } else {
            let d = digest::digest(&digest::SHA256, body);
            encode_hex_32(d.as_ref(), &mut payload_hex_arr);
            std::str::from_utf8(&payload_hex_arr).unwrap()
        };

        let amz_date = self.amz_date.as_str();
        self.canonical_buf.clear();
        self.canonical_buf.extend_from_slice(method.as_bytes());
        self.canonical_buf.push(b'\n');
        self.canonical_buf.extend_from_slice(path.as_bytes());
        self.canonical_buf.push(b'\n');
        self.canonical_buf.extend_from_slice(query.as_bytes());
        self.canonical_buf.push(b'\n');

        let signed_headers: &str = if wire.options.headers.is_empty() && extra_headers.is_empty() {
            self.canonical_buf.extend_from_slice(b"host:");
            self.canonical_buf.extend_from_slice(host.as_bytes());
            self.canonical_buf
                .extend_from_slice(b"\nx-amz-content-sha256:");
            self.canonical_buf.extend_from_slice(payload_hex.as_bytes());
            self.canonical_buf.extend_from_slice(b"\nx-amz-date:");
            self.canonical_buf.extend_from_slice(amz_date.as_bytes());
            self.canonical_buf.push(b'\n');
            if let Some(token) = token {
                self.canonical_buf
                    .extend_from_slice(b"x-amz-security-token:");
                self.canonical_buf.extend_from_slice(token.as_bytes());
                self.canonical_buf.push(b'\n');
                "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
            } else {
                "host;x-amz-content-sha256;x-amz-date"
            }
        } else {
            let mut hdrs: Vec<(&str, &str)> =
                Vec::with_capacity(4 + wire.options.headers.len() + extra_headers.len());
            hdrs.push(("host", host));
            hdrs.push(("x-amz-content-sha256", payload_hex));
            hdrs.push(("x-amz-date", amz_date));
            if let Some(token) = token {
                hdrs.push(("x-amz-security-token", token));
            }
            for (name, value) in &wire.options.headers {
                self.req_buf.extend_from_slice(name.as_bytes());
                self.req_buf.extend_from_slice(b": ");
                self.req_buf.extend_from_slice(value.as_bytes());
                self.req_buf.extend_from_slice(b"\r\n");
                hdrs.push((name.as_str(), value.as_str()));
            }
            for &(name, value) in extra_headers {
                self.req_buf.extend_from_slice(name.as_bytes());
                self.req_buf.extend_from_slice(b": ");
                self.req_buf.extend_from_slice(value.as_bytes());
                self.req_buf.extend_from_slice(b"\r\n");
                hdrs.push((name, value));
            }
            hdrs.sort_unstable_by_key(|h| h.0);
            self.signed_buf.clear();
            for (name, value) in hdrs {
                if !self.signed_buf.is_empty() {
                    self.signed_buf.push(';');
                }
                self.signed_buf.push_str(name);
                self.canonical_buf.extend_from_slice(name.as_bytes());
                self.canonical_buf.push(b':');
                self.canonical_buf.extend_from_slice(value.as_bytes());
                self.canonical_buf.push(b'\n');
            }
            self.signed_buf.as_str()
        };

        self.canonical_buf.push(b'\n');
        self.canonical_buf
            .extend_from_slice(signed_headers.as_bytes());
        self.canonical_buf.push(b'\n');
        self.canonical_buf.extend_from_slice(payload_hex.as_bytes());

        let canon_hash = digest::digest(&digest::SHA256, &self.canonical_buf);
        let mut canon_hex = [0u8; 64];
        encode_hex_32(canon_hash.as_ref(), &mut canon_hex);

        // Fast zero-HMAC_CTX_copy_ex HMAC-SHA256:
        // to_sign_buf already contains `[ipad_block || "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"]`
        self.to_sign_buf.truncate(self.to_sign_prefix_len);
        self.to_sign_buf.extend_from_slice(&canon_hex);
        let inner = digest::digest(&digest::SHA256, &self.to_sign_buf);
        let mut outer_in = [0u8; 96];
        outer_in[..64].copy_from_slice(&self.opad_block);
        outer_in[64..].copy_from_slice(inner.as_ref());
        let sig = digest::digest(&digest::SHA256, &outer_in);
        let mut sig_hex = [0u8; 64];
        encode_hex_32(sig.as_ref(), &mut sig_hex);

        self.req_buf.extend_from_slice(b"x-amz-date: ");
        self.req_buf.extend_from_slice(amz_date.as_bytes());
        self.req_buf
            .extend_from_slice(b"\r\nx-amz-content-sha256: ");
        self.req_buf.extend_from_slice(payload_hex.as_bytes());
        self.req_buf.extend_from_slice(b"\r\nauthorization: ");
        self.req_buf.extend_from_slice(self.cred_prefix.as_bytes());
        self.req_buf.extend_from_slice(signed_headers.as_bytes());
        self.req_buf.extend_from_slice(b", Signature=");
        self.req_buf.extend_from_slice(&sig_hex);
        self.req_buf.extend_from_slice(b"\r\n\r\n");

        if coalesce {
            self.req_buf.extend_from_slice(body);
        }
        Ok(())
    }

    pub async fn post_form(
        &mut self,
        bucket: usize,
        bucket_name: &str,
        key: &str,
        entries: Option<&[u8]>,
        payload: &[u8],
    ) -> Result<Response<Incoming>> {
        self.prepare_signing().await?;
        let credentials = self
            .credentials
            .as_ref()
            .context("S3 POST requires credentials")?;
        let mut fields = vec![
            ("bucket", bucket_name.to_owned()),
            ("key", key.to_owned()),
            ("x-amz-algorithm", "AWS4-HMAC-SHA256".to_owned()),
            ("x-amz-date", self.amz_date.clone()),
            (
                "x-amz-credential",
                format!(
                    "{}/{}/{}/s3/aws4_request",
                    credentials.access_key_id(),
                    self.key_date,
                    self.wire.region
                ),
            ),
        ];
        if let Some(token) = credentials.session_token() {
            fields.push(("x-amz-security-token", token.to_owned()));
        }
        let expiry = chrono::Utc::now() + chrono::TimeDelta::minutes(5);
        let mut conditions: Vec<_> = fields
            .iter()
            .map(|(name, value)| serde_json::json!({(*name): value}))
            .collect();
        if entries.is_none() {
            let size = payload.len();
            conditions.push(serde_json::json!(["content-length-range", size, size]));
        }
        let policy = serde_json::json!({
            "expiration": expiry.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "conditions": conditions,
        });
        let policy = STANDARD.encode(serde_json::to_vec(&policy)?);
        let hmac_key = self
            .hmac_key
            .as_ref()
            .context("missing SigV4 signing key")?;
        let sig = lc_hmac::sign(hmac_key, policy.as_bytes());
        fields.push(("x-amz-signature", hex(sig.as_ref())));
        fields.push(("policy", policy));
        let boundary = uuid::Uuid::new_v4().simple().to_string();
        let mut body = Vec::with_capacity(payload.len() + entries.map_or(0, <[u8]>::len) + 2048);
        for (name, value) in fields {
            form_field(&mut body, &boundary, name, value.as_bytes());
        }
        if let Some(entries) = entries {
            form_field(&mut body, &boundary, "x-minio-fanout-list", entries);
        }
        let filename = if entries.is_some() {
            "fanout-content"
        } else {
            "object"
        };
        let header = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
        );
        body.extend_from_slice(header.as_bytes());
        body.extend_from_slice(payload);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let wire = &self.wire;
        let endpoint = wire.endpoint_index(bucket);
        let http = &wire.endpoints[endpoint];
        let request = Request::post(format!("{}/", wire.prefixes[bucket]))
            .header("host", &http.host)
            .header(
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Full::new(body.into()))?;
        if entries.is_none() {
            self.exchange(bucket, request).await
        } else {
            http.send(&mut self.connections[endpoint], request).await
        }
    }

    fn unsigned_request(
        &self,
        bucket: usize,
        method: Method,
        key: &str,
    ) -> hyper::http::request::Builder {
        let target = &self.wire.endpoints[self.wire.endpoint_index(bucket)];
        Request::builder()
            .method(method)
            .uri(format!("{}/{}", self.wire.prefixes[bucket], encode(key)))
            .header("host", &target.host)
    }

    pub async fn options(
        &mut self,
        bucket: usize,
        key: &str,
        origin: &str,
        method: &str,
    ) -> Result<()> {
        use hyper::header::{
            ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
            ACCESS_CONTROL_REQUEST_METHOD, ORIGIN,
        };

        let request = self
            .unsigned_request(bucket, Method::OPTIONS, key)
            .header(ORIGIN, origin)
            .header(ACCESS_CONTROL_REQUEST_METHOD, method)
            .body(Full::new(Bytes::new()))?;
        let response = self.exchange(bucket, request).await?;
        let allowed = response
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|value| value.to_str().ok());
        anyhow::ensure!(
            allowed.is_some_and(|value| value == origin || value == "*"),
            "CORS response did not allow the configured origin"
        );
        anyhow::ensure!(
            response
                .headers()
                .get_all(ACCESS_CONTROL_ALLOW_METHODS)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .flat_map(|value| value.split(','))
                .any(|value| value.trim() == method),
            "CORS response did not allow {method}"
        );
        response.into_body().collect().await?;
        Ok(())
    }

    pub async fn admin(dataset: &Dataset) -> Result<Self> {
        let endpoint = dataset
            .endpoint
            .as_deref()
            .context("admin API requires an explicit endpoint")?;
        let mut target = dataset.clone();
        target.virtual_host = false;
        let mut wire = Wire::new(&target, Some(endpoint), true, &crate::Load::default()).await?;
        wire.region.clear();
        Self::new(Arc::new(wire)).await
    }

    pub async fn send_admin(
        &mut self,
        method: Method,
        path: &str,
        query: &str,
    ) -> Result<Response<Incoming>> {
        self.prepare_signing().await?;
        let request = self.signed_request(0, method, path.into(), query, None, Bytes::new())?;
        self.exchange(0, request).await
    }

    fn signed_request(
        &self,
        bucket: usize,
        method: Method,
        path: String,
        query: &str,
        range: Option<&str>,
        body: Bytes,
    ) -> Result<Request<Full<Bytes>>> {
        let credentials = self
            .credentials
            .as_ref()
            .context("S3 request requires credentials")?;
        let amz_date = &self.amz_date;
        let wire = &*self.wire;
        let endpoint = wire.endpoint_index(bucket);
        let http = &wire.endpoints[endpoint];
        let token = credentials.session_token();
        let mut request = Request::builder()
            .method(method.clone())
            .header("host", &http.host);
        if let Some(range) = range {
            request = request.header("range", range);
        }
        if let Some(token) = token {
            request = request.header("x-amz-security-token", token);
        }
        let payload = if body.is_empty() {
            EMPTY_SHA256_HEX.to_owned()
        } else {
            hex(digest::digest(&digest::SHA256, &body).as_ref())
        };
        let mut headers = vec![
            ("host", http.host.as_str()),
            ("x-amz-content-sha256", payload.as_str()),
            ("x-amz-date", amz_date.as_str()),
        ];
        if let Some(token) = token {
            headers.push(("x-amz-security-token", token));
        }
        for (name, value) in &wire.options.headers {
            request = request.header(name, value);
            headers.push((name, value));
        }
        headers.sort_unstable_by_key(|h| h.0);
        let mut signed = String::new();
        let mut canonical = format!("{method}\n{path}\n{query}\n");
        for (name, value) in headers {
            if !signed.is_empty() {
                signed.push(';');
            }
            signed.push_str(name);
            canonical += &format!("{name}:{value}\n");
        }
        canonical += &format!("\n{signed}\n{payload}");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{}\n{}",
            self.scope,
            hex(digest::digest(&digest::SHA256, canonical.as_bytes()).as_ref())
        );
        let hmac_key = self
            .hmac_key
            .as_ref()
            .context("missing SigV4 signing key")?;
        let sig = lc_hmac::sign(hmac_key, to_sign.as_bytes());
        let uri = hyper::Uri::try_from(if query.is_empty() {
            path
        } else {
            format!("{path}?{query}")
        })?;
        let request = request
            .uri(uri)
            .header("x-amz-date", amz_date.as_str())
            .header("x-amz-content-sha256", payload)
            .header(
                "authorization",
                format!(
                    "{}{signed}, Signature={}",
                    self.cred_prefix,
                    hex(sig.as_ref())
                ),
            );
        Ok(request.body(Full::new(body))?)
    }

    async fn exchange(
        &mut self,
        bucket: usize,
        request: Request<Full<Bytes>>,
    ) -> Result<Response<Incoming>> {
        let method = request.method().clone();
        let uri = request.uri().clone();
        let path = uri.path();
        let endpoint = self.wire.endpoint_index(bucket);
        let response = self.wire.endpoints[endpoint]
            .send(&mut self.connections[endpoint], request)
            .await
            .with_context(|| format!("{method} {path}"))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let text = Limited::new(response.into_body(), 64 * 1024)
            .collect()
            .await
            .map_err(|e| crate::retry::HttpFailure {
                status: status.as_u16(),
                message: format!("{method} {path}: {status}: {e}"),
            })?
            .to_bytes();
        let text = String::from_utf8_lossy(&text);
        let code = text
            .split_once("<Code>")
            .and_then(|(_, rest)| rest.split_once("</Code>"))
            .map_or("", |(code, _)| code);
        Err(crate::retry::HttpFailure {
            status: status.as_u16(),
            message: format!("{method} {path}: {status} {code}"),
        }
        .into())
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_direct_on(
    wire: &Wire,
    direct: &mut [Option<DirectStream>],
    read_buf: &mut Vec<u8>,
    endpoint: usize,
    method: &'static str,
    path: &str,
    req_head: &[u8],
    req_body: &[u8],
    on_head: impl FnOnce(&ResponseHead, &[u8]) -> Result<()>,
    on_chunk: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let slot = &mut direct[endpoint];
    // The stream leaves its slot during the exchange, so a request that fails or is cancelled
    // halfway drops the connection. Such failures are reported, never silently sent again.
    let mut reusable = None;
    if let Some(mut stream) = slot.take()
        && stream.is_reusable().await
    {
        reusable = Some(stream);
    }
    let mut stream = match reusable {
        Some(stream) => stream,
        None => Box::pin(wire.endpoints[endpoint].connect_direct()).await?,
    };
    let done = exchange_direct(
        &mut stream,
        method,
        path,
        req_head,
        req_body,
        read_buf,
        on_head,
        on_chunk,
    )
    .await?;
    if done.keep_alive {
        *slot = Some(stream);
    }
    match done.failure {
        Some(failure) => Err(failure.into()),
        None => Ok(()),
    }
}

fn form_field(body: &mut Vec<u8>, boundary: &str, name: &str, value: &[u8]) {
    let header = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n");
    body.extend_from_slice(header.as_bytes());
    body.extend_from_slice(value);
    body.extend_from_slice(b"\r\n");
}

/// Smallest body worth hashing on another thread. With SHA instructions the handoff costs more than
/// it saves on smaller bodies: 64 KiB PUTs took about 30% more CPU.
fn offload_hash_limit() -> usize {
    #[cfg(target_arch = "x86_64")]
    let sha_instructions = std::arch::is_x86_feature_detected!("sha");
    #[cfg(target_arch = "aarch64")]
    let sha_instructions = std::arch::is_aarch64_feature_detected!("sha2");
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let sha_instructions = false;
    if sha_instructions {
        256 * 1024
    } else {
        64 * 1024
    }
}

/// Without CPU support for SHA-256, hashing 8 MiB takes tens of milliseconds, even with AWS-LC's
/// AVX2 version. On the runtime's only thread that would stall every other request, so large bodies
/// are hashed on other threads.
///
/// The thread borrows `buf` by taking it, which avoids a copy. If the request is cancelled
/// meanwhile, `buf` stays empty and the next upload allocates a new one.
async fn offload<T: Send + 'static>(
    hashers: &Arc<Semaphore>,
    buf: &mut Vec<u8>,
    size: usize,
    work: impl FnOnce(&mut [u8]) -> T + Send + 'static,
) -> Result<T> {
    // A started hash can't be cancelled. Holding the permit until it ends keeps requests that time
    // out from piling up bodies.
    let permit = hashers.clone().acquire_owned().await?;
    let mut body = std::mem::take(buf);
    let (body, output) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let output = work(&mut body[..size]);
        (body, output)
    })
    .await?;
    *buf = body;
    Ok(output)
}

#[inline]
fn hmac_sha256_raw(key: &[u8], message: &[u8]) -> [u8; 32] {
    let k = lc_hmac::Key::new(lc_hmac::HMAC_SHA256, key);
    let tag = lc_hmac::sign(&k, message);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

#[inline]
pub(crate) fn encode_hex_32(bytes: &[u8], out: &mut [u8; 64]) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for (i, &b) in bytes[..32].iter().enumerate() {
        out[i * 2] = DIGITS[usize::from(b >> 4)];
        out[i * 2 + 1] = DIGITS[usize::from(b & 15)];
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        output.push(char::from(DIGITS[usize::from(b >> 4)]));
        output.push(char::from(DIGITS[usize::from(b & 15)]));
    }
    output
}

#[inline]
pub(crate) fn encode_into(path: &str, out: &mut String) {
    if path
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/'))
    {
        out.push_str(path);
        return;
    }
    const UPPER: &[u8; 16] = b"0123456789ABCDEF";
    out.reserve(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(UPPER[usize::from(b >> 4)]));
            out.push(char::from(UPPER[usize::from(b & 15)]));
        }
    }
}

#[inline]
pub(crate) fn encode_query_into(value: &str, out: &mut String) {
    const UPPER: &[u8; 16] = b"0123456789ABCDEF";
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(UPPER[usize::from(b >> 4)]));
            out.push(char::from(UPPER[usize::from(b & 15)]));
        }
    }
}

fn encode(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    encode_into(path, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aws_signing_key_example() {
        let mut key = b"AWS4wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_vec();
        for part in ["20150830", "us-east-1", "iam", "aws4_request"] {
            key = hmac_sha256_raw(&key, part.as_bytes()).to_vec();
        }
        assert_eq!(
            hex(&key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
        assert_eq!(encode("a b/c~d+é"), "a%20b/c~d%2B%C3%A9");
    }

    #[tokio::test]
    async fn offloaded_hashes_return_the_buffer_and_do_not_queue_bodies() {
        use sha2::{Digest, Sha256};
        let sha256 = |body: &mut [u8]| hex(&Sha256::digest(body));
        let hashers = Arc::new(Semaphore::new(1));
        // The buffer can be longer than the object, after a larger upload.
        let mut buf = (0..=255).cycle().take(1_048_577).collect::<Vec<u8>>();
        let original = buf.clone();
        for size in [65_536, 1_048_577] {
            let hash = offload(&hashers, &mut buf, size, sha256).await.unwrap();
            assert_eq!(
                hash,
                hex(&Sha256::digest(&original[..size])),
                "{size} bytes"
            );
            assert!(buf == original, "the upload buffer changed");
        }
        let busy = hashers.clone().acquire_owned().await.unwrap();
        let waiting = offload(&hashers, &mut buf, 65_536, sha256);
        let timeout = tokio::time::timeout(Duration::from_millis(10), waiting);
        assert!(timeout.await.is_err() && buf == original);
        drop(busy);
        offload(&hashers, &mut buf, 65_536, sha256).await.unwrap();
    }
}
