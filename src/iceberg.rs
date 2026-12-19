mod planning;

use crate::{
    Dataset, Existing, Op, engine, init_run, lock, open,
    wire::{HttpConnection, HttpTarget},
};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use clap::{Args, Subcommand};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, StatusCode, header};
use serde_json::{Value, json};
use std::{
    env,
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;
use url::form_urlencoded;
use uuid::Uuid;

const PROPERTY: &str = "s3anvil.commit";

#[derive(Subcommand)]
pub enum Command {
    /// Create an isolated namespace and a set of empty Iceberg tables
    Prepare(Prepare),
    /// List, load and check catalog namespaces and tables
    CatalogRead(Existing),
    /// Commit table property updates
    CatalogCommits(Existing),
    /// Run 80% catalog reads and 20% table property commits
    CatalogMixed(Existing),
    /// Write Parquet and commit a new Iceberg snapshot
    CatalogAppend(Existing),
    /// List, load and check Iceberg views
    CatalogViews(Existing),
    /// Commit Iceberg view property updates
    CatalogViewCommits(Existing),
    /// Request and fetch server-side table scan plans
    CatalogPlan(Existing),
}

#[derive(Args)]
pub struct Prepare {
    #[arg(long)]
    endpoint: String,
    #[arg(long = "peer-endpoint")]
    peer_endpoints: Vec<String>,
    #[arg(long)]
    resolve_endpoints: bool,
    #[arg(long)]
    warehouse: String,
    /// S3 endpoint for the warehouse files used by catalog-append.
    #[arg(long)]
    data_endpoint: Option<String>,
    #[arg(long, default_value = "us-east-1")]
    data_region: String,
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u64).range(1..))]
    tables: u64,
    /// Create one Iceberg SQL view per table
    #[arg(long)]
    views: bool,
    #[arg(long, default_value = "runs")]
    output: PathBuf,
}

pub async fn run(command: Command) -> Result<()> {
    let (op, args) = match command {
        Command::Prepare(args) => return prepare(args).await,
        Command::CatalogRead(args) => (Op::CatalogRead, args),
        Command::CatalogCommits(args) => (Op::CatalogCommits, args),
        Command::CatalogMixed(args) => (Op::CatalogMixed, args),
        Command::CatalogAppend(args) => (Op::CatalogAppend, args),
        Command::CatalogViews(args) => (Op::CatalogViews, args),
        Command::CatalogViewCommits(args) => (Op::CatalogViewCommits, args),
        Command::CatalogPlan(args) => (Op::CatalogPlan, args),
    };
    let _lock = lock(&args.run)?;
    let dataset = open(&args.run)?;
    op.validate_dataset(&dataset)?;
    engine::run(
        &tokio::sync::OnceCell::new(),
        &args.run,
        &dataset,
        op,
        args.concurrency,
        args.load,
    )
    .await
}

async fn prepare(args: Prepare) -> Result<()> {
    let (endpoint, peer_endpoints) = crate::endpoints::resolve(
        Some(args.endpoint),
        args.peer_endpoints,
        args.resolve_endpoints,
    )
    .await?;
    let dataset = Dataset {
        version: 1,
        id: Uuid::new_v4().to_string(),
        bucket: args.warehouse,
        additional_buckets: vec![],
        managed_buckets: false,
        worker_prefixes: None,
        key_pattern: None,
        interface: None,
        endpoint,
        peer_endpoints,
        observe_endpoint: None,
        region: args.data_region,
        virtual_host: false,
        cors_origin: None,
        cors_method: None,
        objects: args.tables,
        seed_objects: None,
        existing_objects: Vec::new(),
        select_query: None,
        anonymous: false,
        size: 0,
        min_size: None,
        random_size: false,
        cosbench_groups: Vec::new(),
        size_weights: None,
        part_size: None,
        min_part_size: None,
        archive_class: None,
        checksum: None,
        sse_s3: false,
        sse_kms_key_id: None,
        sse_c: false,
        customer_key: None,
        seed: 0,
        zero_payload: false,
        write_only: false,
        write_phase: None,
        iceberg: true,
        iceberg_views: args.views,
        iceberg_data_endpoint: args.data_endpoint,
        zip: false,
        batch: None,
    };
    dataset.validate()?;
    let catalog = Catalog::open(&dataset, dataset.endpoint.as_deref().unwrap()).await?;
    let (_dir, _lock) = init_run(&args.output, &dataset)?;
    let mut connection = None;
    catalog
        .json(
            &mut connection,
            Method::POST,
            &catalog.namespaces,
            json!({"namespace": [catalog.namespace], "properties": {}}),
        )
        .await?;
    for n in 0..dataset.objects {
        let name = table_name(n);
        let schema = json!({"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "type": "long", "required": true}
        ]});
        let (table, _) = catalog
            .json(
                &mut connection,
                Method::POST,
                &catalog.tables,
                json!({
                    "name": name,
                    "schema": schema,
                    "stage-create": false
                }),
            )
            .await
            .with_context(|| format!("create Iceberg table {name}"))?;
        validate_table(&table)?;
        if dataset.iceberg_views {
            catalog.create_view(&mut connection, n, schema).await?;
        }
    }
    Ok(())
}

pub async fn clean(dataset: &Dataset) -> Result<()> {
    let catalog = Catalog::open(dataset, dataset.endpoint.as_deref().unwrap()).await?;
    let mut connection = None;
    for n in 0..dataset.objects {
        if dataset.iceberg_views {
            catalog.delete(&mut connection, &catalog.view(n)).await?;
        }
        let path = format!("{}?purgeRequested=true", catalog.table(n));
        catalog.delete(&mut connection, &path).await?;
    }
    catalog
        .delete(&mut connection, &catalog.namespace_path)
        .await
}

fn table_name(n: u64) -> String {
    format!("table_{n:016x}")
}

enum Auth {
    Anonymous,
    Bearer(header::HeaderValue),
    ClientCredentials {
        path: String,
        form: Bytes,
        token: Mutex<Option<Token>>,
    },
}

struct Token {
    bearer: header::HeaderValue,
    renew_at: Option<Instant>,
}

impl Auth {
    fn from_env(path: String) -> Result<Self> {
        if let Some(token) = env::var_os("ICEBERG_TOKEN") {
            return Ok(Self::Bearer(bearer(
                token.to_str().context("ICEBERG_TOKEN must be UTF-8")?,
            )?));
        }
        let id = env::var_os("ICEBERG_CLIENT_ID");
        let secret = env::var_os("ICEBERG_CLIENT_SECRET");
        let (id, secret) = match (
            id.as_ref().and_then(|v| v.to_str()),
            secret.as_ref().and_then(|v| v.to_str()),
        ) {
            (Some(id), Some(secret)) if !id.is_empty() && !secret.is_empty() => (id, secret),
            (None, None) if id.is_none() && secret.is_none() => return Ok(Self::Anonymous),
            _ => bail!(
                "ICEBERG_CLIENT_ID and ICEBERG_CLIENT_SECRET must both be set to nonempty UTF-8 values"
            ),
        };
        let form = form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "client_credentials")
            .append_pair("client_id", id)
            .append_pair("client_secret", secret)
            .finish();
        Ok(Self::ClientCredentials {
            path,
            form: form.into(),
            token: Mutex::new(None),
        })
    }

    async fn header(
        &self,
        http: &HttpTarget,
        connection: &mut HttpConnection,
    ) -> Result<Option<header::HeaderValue>> {
        match self {
            Self::Anonymous => Ok(None),
            Self::Bearer(value) => Ok(Some(value.clone())),
            Self::ClientCredentials { path, form, token } => {
                let mut token = token.lock().await;
                if let Some(current) = &*token
                    && current.renew_at.is_none_or(|at| Instant::now() < at)
                {
                    return Ok(Some(current.bearer.clone()));
                }
                let request = Request::post(path)
                    .header(header::HOST, &http.host)
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Full::new(form.clone()))?;
                let (status, body) = exchange(http, connection, request)
                    .await
                    .context("Iceberg OAuth token request")?;
                ensure!(
                    status.is_success(),
                    "Iceberg OAuth token request returned {status}"
                );
                let value: Value = serde_json::from_slice(&body)
                    .context("invalid Iceberg OAuth token response")?;
                let bearer = bearer(
                    value["access_token"]
                        .as_str()
                        .context("missing Iceberg access token")?,
                )?;
                let renew_at = value["expires_in"].as_u64().and_then(|seconds| {
                    let advance = (seconds / 10).min(60);
                    Instant::now().checked_add(Duration::from_secs(seconds.saturating_sub(advance)))
                });
                *token = Some(Token {
                    bearer: bearer.clone(),
                    renew_at,
                });
                Ok(Some(bearer))
            }
        }
    }
}

fn bearer(token: &str) -> Result<header::HeaderValue> {
    ensure!(!token.is_empty(), "empty Iceberg access token");
    let mut value = header::HeaderValue::from_str(&format!("Bearer {token}"))?;
    value.set_sensitive(true);
    Ok(value)
}

async fn exchange(
    http: &HttpTarget,
    connection: &mut HttpConnection,
    request: Request<Full<Bytes>>,
) -> Result<(StatusCode, Bytes)> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let response = http.send(connection, request).await?;
        let status = response.status();
        let body = Limited::new(response.into_body(), 16 * 1024 * 1024)
            .collect()
            .await
            .map_err(|error| anyhow::anyhow!("read Iceberg response: {error}"))?
            .to_bytes();
        Ok((status, body))
    })
    .await
    .context("Iceberg request timed out")?
}

pub struct Catalog {
    http: HttpTarget,
    auth: Auth,
    namespace: String,
    namespaces: String,
    namespace_path: String,
    tables: String,
    views: String,
}

impl Catalog {
    pub async fn open(dataset: &Dataset, endpoint: &str) -> Result<Self> {
        let url = Dataset::validate_endpoint(endpoint)?;
        let base = format!("{}/v1", url.path().trim_end_matches('/'));
        let http = HttpTarget::from_url(&url)?;
        let auth = Auth::from_env(format!("{base}/oauth/tokens"))?;
        let namespace = format!("s3anvil_{}", dataset.id.replace('-', ""));
        let mut catalog = Self {
            http,
            auth,
            namespace,
            namespaces: String::new(),
            namespace_path: String::new(),
            tables: String::new(),
            views: String::new(),
        };
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("warehouse", &dataset.bucket)
            .finish();
        let (value, _) = catalog
            .json(
                &mut None,
                Method::GET,
                &format!("{base}/config?{query}"),
                Value::Null,
            )
            .await?;
        let mut path = url.clone();
        let prefix = value["overrides"]["prefix"]
            .as_str()
            .or_else(|| value["defaults"]["prefix"].as_str());
        {
            let mut segments = path
                .path_segments_mut()
                .map_err(|()| anyhow::anyhow!("invalid catalog URL"))?;
            segments.pop_if_empty().push("v1");
            if let Some(prefix) = prefix.filter(|v| !v.is_empty()) {
                ensure!(!matches!(prefix, "." | ".."), "invalid catalog prefix");
                segments.push(prefix);
            }
            segments.push("namespaces");
        }
        catalog.namespaces = path.path().into();
        catalog.namespace_path = format!("{}/{}", catalog.namespaces, catalog.namespace);
        catalog.tables = format!("{}/tables", catalog.namespace_path);
        catalog.views = format!("{}/views", catalog.namespace_path);
        Ok(catalog)
    }

    fn table(&self, n: u64) -> String {
        format!("{}/{}", self.tables, table_name(n))
    }

    fn view(&self, n: u64) -> String {
        format!("{}/view_{n:016x}", self.views)
    }

    async fn create_view(
        &self,
        connection: &mut HttpConnection,
        n: u64,
        schema: Value,
    ) -> Result<()> {
        let table = table_name(n);
        let (view, _) = self
            .json(
                connection,
                Method::POST,
                &self.views,
                json!({
                    "name": format!("view_{n:016x}"),
                    "schema": schema,
                    "view-version": {
                        "version-id": 1,
                        "timestamp-ms": SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64,
                        "schema-id": 0,
                        "summary": {},
                        "representations": [{"type": "sql", "sql": format!("SELECT id FROM {table}"), "dialect": "ansi"}],
                        "default-namespace": [self.namespace]
                    },
                    "properties": {}
                }),
            )
            .await
            .with_context(|| format!("create Iceberg view for {table}"))?;
        validate_view(&view)
    }

    async fn send(
        &self,
        connection: &mut HttpConnection,
        method: Method,
        path: &str,
        data: Value,
    ) -> Result<(StatusCode, Bytes)> {
        let mut request = Request::builder()
            .method(method.clone())
            .uri(path)
            .header(header::HOST, &self.http.host)
            .header(header::ACCEPT, "application/json");
        if let Some(token) = self.auth.header(&self.http, connection).await? {
            request = request.header(header::AUTHORIZATION, token);
        }
        let body = if data.is_null() {
            Bytes::new()
        } else {
            request = request.header(header::CONTENT_TYPE, "application/json");
            serde_json::to_vec(&data)?.into()
        };
        exchange(&self.http, connection, request.body(Full::new(body))?)
            .await
            .with_context(|| format!("{method} {path}"))
    }

    async fn json(
        &self,
        connection: &mut HttpConnection,
        method: Method,
        path: &str,
        data: Value,
    ) -> Result<(Value, u64)> {
        let (status, body) = self.send(connection, method.clone(), path, data).await?;
        ensure!(status.is_success(), "{method} {path} returned {status}");
        let value = if body.is_empty() && method == Method::HEAD {
            Value::Null
        } else {
            serde_json::from_slice(&body)
                .with_context(|| format!("invalid JSON from {method} {path}"))?
        };
        Ok((value, body.len() as u64))
    }

    async fn delete(&self, connection: &mut HttpConnection, path: &str) -> Result<()> {
        let (status, _) = self
            .send(connection, Method::DELETE, path, Value::Null)
            .await?;
        ensure!(
            status.is_success() || status == StatusCode::NOT_FOUND,
            "DELETE {path} returned {status}"
        );
        Ok(())
    }

    pub async fn request(
        &self,
        connection: &mut HttpConnection,
        op: Op,
        n: u64,
        index: u64,
        phase: Uuid,
        require_files: bool,
    ) -> Result<u64> {
        if op == Op::CatalogPlan {
            return self.plan_scan(connection, n, require_files).await;
        }
        if op == Op::CatalogViews {
            return self.read_view(connection, n, index).await;
        }
        if matches!(op, Op::CatalogCommits | Op::CatalogViewCommits) {
            let value = format!("{phase}-{index}");
            let view = op == Op::CatalogViewCommits;
            let (path, name) = if view {
                (self.view(n), format!("view_{n:016x}"))
            } else {
                (self.table(n), table_name(n))
            };
            let (response, bytes) = self
                .json(
                    connection,
                    Method::POST,
                    &path,
                    json!({
                        "identifier": {"namespace": [self.namespace], "name": name},
                        "requirements": [],
                        "updates": [{"action": "set-properties", "updates": {(PROPERTY): value}}]
                    }),
                )
                .await?;
            if view {
                validate_view(&response)?;
            } else {
                validate_table(&response)?;
            }
            ensure!(
                response["metadata"]["properties"][PROPERTY] == value,
                "committed property missing from {path}"
            );
            return Ok(bytes);
        }
        let table;
        let (method, path, collection) = match index % 6 {
            0 => (Method::GET, self.namespaces.as_str(), Some("namespaces")),
            1 => (Method::GET, self.namespace_path.as_str(), Some("namespace")),
            2 => (Method::HEAD, self.namespace_path.as_str(), None),
            3 => (Method::GET, self.tables.as_str(), Some("identifiers")),
            kind => {
                table = self.table(n);
                (
                    if kind == 4 { Method::HEAD } else { Method::GET },
                    table.as_str(),
                    None,
                )
            }
        };
        let check_table = method == Method::GET && collection.is_none();
        let (value, bytes) = self.json(connection, method, path, Value::Null).await?;
        if let Some(field) = collection {
            ensure!(
                value[field].is_array(),
                "missing {field} in response from {path}"
            );
            if field == "namespace" {
                ensure!(
                    value[field] == json!([self.namespace]),
                    "wrong namespace in response from {path}"
                );
            }
        }
        if check_table {
            validate_table(&value)?;
        }
        Ok(bytes)
    }

    async fn read_view(&self, connection: &mut HttpConnection, n: u64, index: u64) -> Result<u64> {
        if index.is_multiple_of(3) {
            let (list, bytes) = self
                .json(connection, Method::GET, &self.views, Value::Null)
                .await?;
            ensure!(list["identifiers"].is_array(), "missing view identifiers");
            return Ok(bytes);
        }
        let method = if index % 3 == 1 {
            Method::HEAD
        } else {
            Method::GET
        };
        let (value, bytes) = self
            .json(connection, method.clone(), &self.view(n), Value::Null)
            .await?;
        if method == Method::GET {
            validate_view(&value)?;
        }
        Ok(bytes)
    }

    pub async fn append(
        &self,
        connection: &mut HttpConnection,
        client: &aws_sdk_s3::Client,
        n: u64,
        request: crate::snapshot::Append,
        retried: &mut u64,
    ) -> Result<u64> {
        let table = self.table(n);
        let (mut current, _) = self
            .json(connection, Method::GET, &table, Value::Null)
            .await?;
        validate_table(&current)?;
        let files = crate::snapshot::upload(client, &current["metadata"], &request).await?;
        for attempt in 0..=request.retries {
            if attempt != 0 {
                tokio::time::sleep(Duration::from_millis(5 << attempt.min(5))).await;
                *retried += 1;
                (current, _) = self
                    .json(connection, Method::GET, &table, Value::Null)
                    .await?;
                validate_table(&current)?;
            }
            let commit = crate::snapshot::stage(client, &current["metadata"], &files).await?;
            let payload = json!({
                "identifier": {"namespace": [self.namespace], "name": table_name(n)},
                "requirements": [
                    {"type": "assert-table-uuid", "uuid": current["metadata"]["table-uuid"]},
                    {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": commit.parent}
                ],
                "updates": [
                    {"action": "add-snapshot", "snapshot": commit.snapshot},
                    {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": commit.id}
                ]
            });
            let (status, body) = self.send(connection, Method::POST, &table, payload).await?;
            if status == StatusCode::CONFLICT && attempt < request.retries {
                let error: Value =
                    serde_json::from_slice(&body).context("invalid Iceberg conflict response")?;
                if error["error"]["type"] == "CommitFailedException" {
                    continue;
                }
            }
            ensure!(
                status.is_success(),
                "commit Iceberg snapshot at {table} returned {status}"
            );
            let response =
                serde_json::from_slice(&body).context("invalid Iceberg commit response")?;
            validate_table(&response)?;
            ensure!(
                response["metadata"]["current-snapshot-id"] == commit.id,
                "committed snapshot missing from {table}"
            );
            return Ok(commit.written);
        }
        unreachable!("last configured attempt returns a result")
    }
}

fn validate_table(value: &Value) -> Result<()> {
    ensure!(
        value["metadata-location"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
            && value["metadata"]["table-uuid"]
                .as_str()
                .is_some_and(|uuid| Uuid::parse_str(uuid).is_ok()),
        "missing table metadata location or UUID"
    );
    Ok(())
}

fn validate_view(value: &Value) -> Result<()> {
    let metadata = &value["metadata"];
    ensure!(
        value["metadata-location"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
            && metadata["view-uuid"]
                .as_str()
                .is_some_and(|uuid| Uuid::parse_str(uuid).is_ok())
            && metadata["current-version-id"].as_i64().is_some()
            && metadata["versions"]
                .as_array()
                .is_some_and(|versions| versions
                    .iter()
                    .any(|version| version["version-id"] == metadata["current-version-id"])),
        "missing Iceberg view metadata location, UUID or current version"
    );
    Ok(())
}
