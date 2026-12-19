use anyhow::{Context, Result, ensure};
use apache_avro::{Reader, Schema, Writer, types::Value as Avro};
use aws_sdk_s3::{Client, primitives::ByteStream};
use bytes::Bytes;
use parquet::{
    data_type::Int64Type,
    file::{properties::WriterProperties, writer::SerializedFileWriter},
    schema::{parser::parse_message_type, types::TypePtr},
};
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use uuid::Uuid;

const MAX_MANIFEST_LIST: usize = 16 * 1024 * 1024;

const MANIFEST: &str = r#"{
    "type": "record",
    "name": "manifest_entry",
    "fields": [
      {"name":"status","type":"int","field-id":0},
      {"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
      {"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
      {"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
      {"name":"data_file","field-id":2,"type":{
        "type":"record","name":"r2","fields":[
          {"name":"content","type":"int","field-id":134},
          {"name":"file_path","type":"string","field-id":100},
          {"name":"file_format","type":"string","field-id":101},
          {"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102},
          {"name":"record_count","type":"long","field-id":103},
          {"name":"file_size_in_bytes","type":"long","field-id":104}
        ]
      }}
    ]
}"#;

const MANIFEST_LIST: &str = r#"{
    "type": "record",
    "name": "manifest_file",
    "fields": [
      {"name":"manifest_path","type":"string","field-id":500},
      {"name":"manifest_length","type":"long","field-id":501},
      {"name":"partition_spec_id","type":"int","field-id":502},
      {"name":"content","type":"int","field-id":517},
      {"name":"sequence_number","type":"long","field-id":515},
      {"name":"min_sequence_number","type":"long","field-id":516},
      {"name":"added_snapshot_id","type":"long","field-id":503},
      {"name":"added_files_count","type":"int","field-id":504},
      {"name":"existing_files_count","type":"int","field-id":505},
      {"name":"deleted_files_count","type":"int","field-id":506},
      {"name":"added_rows_count","type":"long","field-id":512},
      {"name":"existing_rows_count","type":"long","field-id":513},
      {"name":"deleted_rows_count","type":"long","field-id":514}
    ]
}"#;

static ENTRY_SCHEMA: LazyLock<Schema> =
    LazyLock::new(|| Schema::parse_str(MANIFEST).expect("static Iceberg manifest schema"));
static LIST_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(MANIFEST_LIST).expect("static Iceberg manifest list schema")
});
static DATA_SCHEMA: LazyLock<TypePtr> = LazyLock::new(|| {
    Arc::new(
        parse_message_type("message table { REQUIRED INT64 id = 1; }")
            .expect("static Parquet schema"),
    )
});
static DATA_PROPERTIES: LazyLock<Arc<WriterProperties>> =
    LazyLock::new(|| Arc::new(WriterProperties::builder().build()));

#[derive(Clone, Copy)]
struct Location<'a> {
    bucket: &'a str,
    key: &'a str,
}

impl<'a> Location<'a> {
    fn parse(value: &'a str) -> Result<Self> {
        let (bucket, key) = value
            .strip_prefix("s3://")
            .and_then(|path| path.split_once('/'))
            .context("Iceberg data location must be an s3:// bucket and key")?;
        ensure!(
            !bucket.is_empty() && !key.is_empty(),
            "empty Iceberg data bucket or key"
        );
        Ok(Self { bucket, key })
    }

    async fn put(self, client: &Client, body: Vec<u8>) -> Result<()> {
        client
            .put_object()
            .bucket(self.bucket)
            .key(self.key)
            .body(ByteStream::from(body))
            .send()
            .await
            .with_context(|| format!("write s3://{}/{}", self.bucket, self.key))?;
        Ok(())
    }

    async fn read_list(self, client: &Client) -> Result<Bytes> {
        let reply = client
            .get_object()
            .bucket(self.bucket)
            .key(self.key)
            .send()
            .await
            .with_context(|| format!("read s3://{}/{}", self.bucket, self.key))?;
        ensure!(
            reply
                .content_length()
                .is_some_and(|length| (0..=MAX_MANIFEST_LIST as i64).contains(&length)),
            "Iceberg manifest list exceeds 16 MiB or is missing a length"
        );
        Ok(reply.body.collect().await?.into_bytes())
    }
}

#[derive(Clone, Copy)]
pub struct Files {
    pub rows: u32,
    pub count: u16,
}

pub struct Append {
    pub phase: Uuid,
    pub index: u64,
    pub files: Files,
    pub retries: u8,
}

struct Table<'a> {
    uuid: &'a str,
    location: &'a str,
    schema_id: i64,
    schema: &'a Value,
}

impl<'a> Table<'a> {
    fn parse(metadata: &'a Value) -> Result<Self> {
        ensure!(
            metadata["format-version"] == 2,
            "append requires Iceberg format version 2"
        );
        let uuid = metadata["table-uuid"]
            .as_str()
            .context("missing table UUID")?;
        let location = metadata["location"]
            .as_str()
            .context("missing table location")?
            .trim_end_matches('/');
        let schema_id = metadata["current-schema-id"]
            .as_i64()
            .context("missing current schema id")?;
        let schema = metadata["schemas"]
            .as_array()
            .and_then(|schemas| {
                schemas
                    .iter()
                    .find(|schema| schema["schema-id"] == schema_id)
            })
            .context("missing current table schema")?;
        ensure!(
            schema["fields"].as_array().is_some_and(|fields| {
                fields.len() == 1
                    && fields[0]["id"] == 1
                    && fields[0]["name"] == "id"
                    && fields[0]["type"] == "long"
                    && fields[0]["required"] == true
            }) && metadata["default-spec-id"] == 0
                && metadata["partition-specs"]
                    .as_array()
                    .is_some_and(|specs| specs.iter().any(|spec| {
                        spec["spec-id"] == 0 && spec["fields"].as_array().is_some_and(Vec::is_empty)
                    })),
            "snapshot workload requires its original unpartitioned id schema"
        );
        Ok(Self {
            uuid,
            location,
            schema_id,
            schema,
        })
    }
}

struct DataFile {
    path: String,
    size: i64,
}

pub struct Uploaded {
    table_uuid: String,
    location: String,
    suffix: String,
    rows_per_file: i64,
    data: Vec<DataFile>,
}

pub async fn upload(client: &Client, metadata: &Value, request: &Append) -> Result<Uploaded> {
    let table = Table::parse(metadata)?;
    let Files { count, rows } = request.files;
    let suffix = format!("{}-{:016x}", request.phase, request.index);
    let mut files = Vec::with_capacity(usize::from(count));
    for offset in 0..count {
        let file_index = request
            .index
            .wrapping_mul(u64::from(count))
            .wrapping_add(u64::from(offset));
        let path = format!("{}/data/{suffix}-{offset:04x}.parquet", table.location);
        let data = parquet(file_index, rows)?;
        let size = data.len() as i64;
        Location::parse(&path)?.put(client, data).await?;
        files.push(DataFile { path, size });
    }
    Ok(Uploaded {
        table_uuid: table.uuid.to_owned(),
        location: table.location.to_owned(),
        suffix,
        rows_per_file: i64::from(rows),
        data: files,
    })
}

pub struct Commit {
    pub id: i64,
    pub parent: Option<i64>,
    pub snapshot: Value,
    pub written: u64,
}

pub async fn stage(client: &Client, metadata: &Value, uploaded: &Uploaded) -> Result<Commit> {
    let table = Table::parse(metadata)?;
    ensure!(
        table.uuid == uploaded.table_uuid && table.location == uploaded.location,
        "Iceberg table identity or location changed while appending"
    );
    let Table {
        location,
        schema_id,
        schema,
        ..
    } = table;
    let suffix = &uploaded.suffix;
    let parent = metadata["current-snapshot-id"]
        .as_i64()
        .filter(|id| *id != -1);
    let previous = if let Some(parent) = parent {
        let list = metadata["snapshots"]
            .as_array()
            .and_then(|snapshots| {
                snapshots
                    .iter()
                    .find(|snapshot| snapshot["snapshot-id"] == parent)
            })
            .and_then(|snapshot| snapshot["manifest-list"].as_str())
            .context("missing current manifest list")?;
        Some(Location::parse(list)?.read_list(client).await?)
    } else {
        None
    };
    let sequence = metadata["last-sequence-number"]
        .as_i64()
        .and_then(|seq| seq.checked_add(1))
        .context("missing or overflowing Iceberg sequence number")?;
    let id = (Uuid::new_v4().as_u128() as i64 & (i64::MAX - 1)) + 1;
    let manifest_path = format!("{location}/metadata/{suffix}-{id}-m0.avro");
    let list_path = format!("{location}/metadata/snap-{id}-{suffix}.avro");
    let mut manifest = manifest_writer(schema)?;
    let mut data_bytes = 0;
    for file in &uploaded.data {
        data_bytes += file.size as u64;
        manifest.append(data_entry(
            id,
            sequence,
            &file.path,
            uploaded.rows_per_file,
            file.size,
        ))?;
    }
    let manifest = manifest.into_inner()?;
    let count = uploaded.data.len() as i32;
    let records = uploaded.rows_per_file * i64::from(count);
    let list_entry = record([
        ("manifest_path", Avro::String(manifest_path.clone())),
        ("manifest_length", Avro::Long(manifest.len() as i64)),
        ("partition_spec_id", Avro::Int(0)),
        ("content", Avro::Int(0)),
        ("sequence_number", Avro::Long(sequence)),
        ("min_sequence_number", Avro::Long(sequence)),
        ("added_snapshot_id", Avro::Long(id)),
        ("added_files_count", Avro::Int(count)),
        ("existing_files_count", Avro::Int(0)),
        ("deleted_files_count", Avro::Int(0)),
        ("added_rows_count", Avro::Long(records)),
        ("existing_rows_count", Avro::Long(0)),
        ("deleted_rows_count", Avro::Long(0)),
    ]);
    let mut writer = Writer::new(&LIST_SCHEMA, Vec::new());
    writer.add_user_metadata("snapshot-id".into(), id.to_string())?;
    if let Some(parent) = parent {
        writer.add_user_metadata("parent-snapshot-id".into(), parent.to_string())?;
    }
    writer.add_user_metadata("sequence-number".into(), sequence.to_string())?;
    writer.add_user_metadata("format-version".into(), "2")?;
    if let Some(previous) = previous {
        for entry in Reader::with_schema(&LIST_SCHEMA, previous.as_ref())? {
            writer.append(entry.context("decode previous Iceberg manifest list")?)?;
        }
    }
    writer.append(list_entry)?;
    let list = writer.into_inner()?;
    ensure!(
        list.len() <= MAX_MANIFEST_LIST,
        "Iceberg manifest list exceeds 16 MiB"
    );
    let written = data_bytes + (manifest.len() + list.len()) as u64;
    Location::parse(&manifest_path)?
        .put(client, manifest)
        .await?;
    Location::parse(&list_path)?.put(client, list).await?;
    let mut snapshot = json!({
        "snapshot-id": id, "sequence-number": sequence, "timestamp-ms": chrono::Utc::now().timestamp_millis(),
        "schema-id": schema_id, "manifest-list": list_path,
        "summary": {
            "operation": "append", "added-data-files": count.to_string(), "added-records": records.to_string(),
            "added-files-size": data_bytes.to_string()
        }
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = json!(parent);
    }
    Ok(Commit {
        id,
        parent,
        snapshot,
        written,
    })
}

fn parquet(index: u64, rows: u32) -> Result<Vec<u8>> {
    let first = index.wrapping_mul(u64::from(rows)) as i64;
    let values: Vec<_> = (0..rows)
        .map(|row| first.wrapping_add(i64::from(row)))
        .collect();
    let mut writer =
        SerializedFileWriter::new(Vec::new(), DATA_SCHEMA.clone(), DATA_PROPERTIES.clone())?;
    let mut group = writer.next_row_group()?;
    let mut column = group.next_column()?.context("missing Parquet id column")?;
    column
        .typed::<Int64Type>()
        .write_batch(&values, None, None)?;
    column.close()?;
    group.close()?;
    Ok(writer.into_inner()?)
}

fn manifest_writer(schema: &Value) -> Result<Writer<'static, Vec<u8>>> {
    let mut writer = Writer::new(&ENTRY_SCHEMA, Vec::new());
    writer.add_user_metadata("schema".into(), schema.to_string())?;
    writer.add_user_metadata("schema-id".into(), schema["schema-id"].to_string())?;
    writer.add_user_metadata("partition-spec".into(), "[]")?;
    writer.add_user_metadata("partition-spec-id".into(), "0")?;
    writer.add_user_metadata("format-version".into(), "2")?;
    writer.add_user_metadata("content".into(), "data")?;
    Ok(writer)
}

fn data_entry(id: i64, sequence: i64, path: &str, rows: i64, size: i64) -> Avro {
    record([
        ("status", Avro::Int(1)),
        ("snapshot_id", Avro::Union(1, Box::new(Avro::Long(id)))),
        (
            "sequence_number",
            Avro::Union(1, Box::new(Avro::Long(sequence))),
        ),
        (
            "file_sequence_number",
            Avro::Union(1, Box::new(Avro::Long(sequence))),
        ),
        (
            "data_file",
            record([
                ("content", Avro::Int(0)),
                ("file_path", Avro::String(path.to_owned())),
                ("file_format", Avro::String("PARQUET".to_owned())),
                ("partition", Avro::Record(Vec::new())),
                ("record_count", Avro::Long(rows)),
                ("file_size_in_bytes", Avro::Long(size)),
            ]),
        ),
    ])
}

fn record<const N: usize>(fields: [(&str, Avro); N]) -> Avro {
    Avro::Record(
        fields
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
    )
}
