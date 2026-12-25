pub mod options;
use crate::Dataset;
use anyhow::{Context, Result};
use aws_config::default_provider::credentials::DefaultCredentialsChain;
use aws_lc_rs::digest;
use aws_sdk_s3::config::{Credentials, ProvideCredentials, Region, SharedCredentialsProvider};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Response, body::Incoming, client::conn::http1::SendRequest};
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::{Mutex, Semaphore},
};
use tokio_rustls::TlsConnector;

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
            None => self.connect().await?,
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

pub struct Conn {
    wire: Arc<Wire>,
    connections: Vec<HttpConnection>,
    credentials: Option<Credentials>,
    timestamp: Option<i64>,
    amz_date: String,
    key_date: String,
    key: Vec<u8>,
    read: Option<Box<SignedRead>>,
}

struct SignedRead {
    bucket: usize,
    key: String,
    request: Request<Full<Bytes>>,
}

impl Conn {
    pub async fn new(wire: Arc<Wire>) -> Result<Self> {
        let credentials = wire.fresh_credentials().await?;
        let connections = (0..wire.endpoints.len()).map(|_| None).collect();
        Ok(Self {
            wire,
            connections,
            credentials,
            timestamp: None,
            amz_date: String::new(),
            key_date: String::new(),
            key: Vec::new(),
            read: None,
        })
    }

    async fn prepare_signing(&mut self) -> Result<()> {
        if self.credentials.as_ref().is_some_and(expiring) {
            self.credentials = self.wire.fresh_credentials().await?;
            self.key_date.clear();
            self.read = None;
        }
        let credentials = self
            .credentials
            .as_ref()
            .context("S3 request requires credentials")?;
        let now = chrono::Utc::now();
        if self.timestamp != Some(now.timestamp()) {
            self.amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
            self.timestamp = Some(now.timestamp());
            self.read = None;
        }
        let date = &self.amz_date[..8];
        if self.key_date != date {
            let secret = format!("AWS4{}", credentials.secret_access_key());
            self.key = [date, &self.wire.region, "s3", "aws4_request"]
                .iter()
                .fold(secret.into_bytes(), |key, part| hmac(&key, part.as_bytes()));
            self.key_date = date.to_owned();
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
        fields.push(("x-amz-signature", hex(&hmac(&self.key, policy.as_bytes()))));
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

    pub async fn send(
        &mut self,
        bucket: usize,
        method: Method,
        key: &str,
        range: Option<&str>,
        body: Bytes,
    ) -> Result<Response<Incoming>> {
        if self.credentials.is_none() {
            anyhow::ensure!(
                matches!(method, Method::GET | Method::HEAD),
                "unsigned object access requires GET or HEAD"
            );
            let request = self.unsigned_request(bucket, method, key);
            let request = if let Some(range) = range {
                request.header("range", range)
            } else {
                request
            };
            return self.exchange(bucket, request.body(Full::new(body))?).await;
        }
        self.prepare_signing().await?;
        let cacheable = self.wire.cache_reads
            && range.is_none()
            && body.is_empty()
            && matches!(method, Method::GET | Method::HEAD);
        if cacheable
            && let Some(read) = &self.read
            && read.bucket == bucket
            && read.key == key
            && read.request.method() == method
        {
            return self.exchange(bucket, read.request.clone()).await;
        }
        let path = format!("{}/{}", self.wire.prefixes[bucket], encode(key));
        let request = self
            .signed_request(bucket, method, path, &self.wire.options.query, range, body)
            .await?;
        if cacheable {
            self.read = Some(Box::new(SignedRead {
                bucket,
                key: key.to_owned(),
                request: request.clone(),
            }));
        }
        self.exchange(bucket, request).await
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
        let request = self
            .signed_request(0, method, path.into(), query, None, Bytes::new())
            .await?;
        self.exchange(0, request).await
    }

    async fn signed_request(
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
        if wire.signature_v2 {
            let date = chrono::Utc::now()
                .format("%a, %d %b %Y %H:%M:%S GMT")
                .to_string();
            let security = token
                .map(|v| format!("x-amz-security-token:{v}\n"))
                .unwrap_or_default();
            let resource = format!("{method}\n\n\n{date}\n{security}{path}");
            let mut mac =
                Hmac::<sha1::Sha1>::new_from_slice(credentials.secret_access_key().as_bytes())?;
            mac.update(resource.as_bytes());
            let signature = STANDARD.encode(mac.finalize().into_bytes());
            return Ok(request
                .uri(path)
                .header("date", date)
                .header(
                    "authorization",
                    format!("AWS {}:{signature}", credentials.access_key_id()),
                )
                .body(Full::new(body))?);
        }
        let payload = payload_hash(&wire.hashers, &body).await?;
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
        let scope = format!("{}/{}/s3/aws4_request", self.key_date, wire.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex(&Sha256::digest(canonical))
        );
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
                    "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
                    credentials.access_key_id(),
                    hex(&hmac(&self.key, to_sign.as_bytes()))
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

fn form_field(body: &mut Vec<u8>, boundary: &str, name: &str, value: &[u8]) {
    let header = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n");
    body.extend_from_slice(header.as_bytes());
    body.extend_from_slice(value);
    body.extend_from_slice(b"\r\n");
}

/// Without CPU support for SHA-256, hashing 8 MiB takes tens of milliseconds, even with AWS-LC, which
/// uses AVX2 where sha2 does not. On the runtime's only thread that would stall every other
/// request, so large bodies are hashed on other threads.
async fn payload_hash(hashers: &Arc<Semaphore>, body: &Bytes) -> Result<String> {
    if body.len() < 64 * 1024 {
        return Ok(sha256(body));
    }
    // A started hash can't be cancelled. Holding the permit until it ends keeps requests that time
    // out from piling up bodies.
    let permit = hashers.clone().acquire_owned().await?;
    let body = body.clone();
    let hash = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        sha256(&body)
    });
    Ok(hash.await?)
}

fn sha256(data: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, data).as_ref())
}

fn hmac(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(message);
    mac.finalize().into_bytes().to_vec()
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        output.push(char::from(DIGITS[usize::from(b >> 4)]));
        output.push(char::from(DIGITS[usize::from(b & 15)]));
    }
    output
}

fn encode(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(char::from(b));
        } else {
            out += &format!("%{b:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aws_signing_key_example() {
        let key = ["20150830", "us-east-1", "iam", "aws4_request"]
            .iter()
            .fold(
                b"AWS4wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_vec(),
                |key, part| hmac(&key, part.as_bytes()),
            );
        assert_eq!(
            hex(&key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
        assert_eq!(encode("a b/c~d+é"), "a%20b/c~d%2B%C3%A9");
    }

    #[tokio::test]
    async fn payload_hashes_match_and_do_not_queue_bodies() {
        let hashers = Arc::new(Semaphore::new(1));
        for size in [0, 65_535, 65_536, 1_048_577] {
            let body = Bytes::from(vec![7; size]);
            let hash = payload_hash(&hashers, &body).await.unwrap();
            assert_eq!(hash, hex(&Sha256::digest(&body)), "{size} bytes");
        }
        let busy = hashers.clone().acquire_owned().await.unwrap();
        let body = Bytes::from(vec![7; 65_536]);
        let waiting = payload_hash(&hashers, &body);
        let timeout = tokio::time::timeout(Duration::from_millis(10), waiting);
        assert!(timeout.await.is_err() && body.is_unique());
        drop(busy);
        payload_hash(&hashers, &body).await.unwrap();
    }
}
