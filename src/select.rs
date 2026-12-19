use anyhow::{Context, Result, bail, ensure};
use aws_sdk_s3::{
    Client,
    types::{
        CompressionType, CsvInput, CsvOutput, ExpressionType, FileHeaderInfo, InputSerialization,
        JsonInput, JsonOutput, JsonType, OutputSerialization, SelectObjectContentEventStream,
    },
};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Args)]
pub struct Options {
    #[arg(
        long,
        conflicts_with = "anonymous",
        help = "Save an S3 Select SQL expression"
    )]
    select_query: Option<String>,
    #[arg(
        long,
        requires = "select_query",
        value_enum,
        help = "Select input format. Defaults to csv"
    )]
    select_input: Option<Input>,
    #[arg(
        long,
        requires = "select_query",
        value_enum,
        help = "Select output format. Defaults to csv"
    )]
    select_output: Option<Output>,
    #[arg(
        long,
        requires = "select_query",
        help = "Expected SHA-256 of each object's query results in hex"
    )]
    select_sha256: Option<String>,
}

impl Options {
    pub fn resolve(self) -> Result<Option<Query>> {
        let Some(expression) = self.select_query else {
            return Ok(None);
        };
        let query = Query {
            expression,
            input: self.select_input.unwrap_or(Input::Csv),
            output: self.select_output.unwrap_or(Output::Csv),
            sha256: self.select_sha256,
        };
        query.validate()?;
        Ok(Some(query))
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Input {
    Csv,
    CsvHeader,
    JsonLines,
    JsonDocument,
}

#[derive(Clone, Copy, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Output {
    Csv,
    Json,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Query {
    expression: String,
    input: Input,
    output: Output,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
}

impl Query {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.expression.trim().is_empty() && self.expression.len() <= 256 * 1024,
            "S3 Select SQL must contain between 1 and 262144 bytes"
        );
        if let Some(sha256) = &self.sha256 {
            ensure!(
                sha256.len() == 64 && sha256.bytes().all(|b| b.is_ascii_hexdigit()),
                "S3 Select SHA-256 must contain exactly 64 hexadecimal digits"
            );
        }
        Ok(())
    }

    pub async fn execute(&self, client: &Client, bucket: &str, key: &str) -> Result<u64> {
        let input = InputSerialization::builder().compression_type(CompressionType::None);
        let input = match self.input {
            Input::Csv => input.csv(
                CsvInput::builder()
                    .file_header_info(FileHeaderInfo::None)
                    .build(),
            ),
            Input::CsvHeader => input.csv(
                CsvInput::builder()
                    .file_header_info(FileHeaderInfo::Use)
                    .build(),
            ),
            Input::JsonLines => input.json(JsonInput::builder().r#type(JsonType::Lines).build()),
            Input::JsonDocument => {
                input.json(JsonInput::builder().r#type(JsonType::Document).build())
            }
        };
        let output = OutputSerialization::builder();
        let output = match self.output {
            Output::Csv => output.csv(CsvOutput::builder().build()),
            Output::Json => output.json(JsonOutput::builder().build()),
        };
        let mut stream = client
            .select_object_content()
            .bucket(bucket)
            .key(key)
            .expression(&self.expression)
            .expression_type(ExpressionType::Sql)
            .input_serialization(input.build())
            .output_serialization(output.build())
            .send()
            .await
            .context("start S3 Select query")?
            .payload;
        let mut verified = self.sha256.as_ref().map(|_| Sha256::new());
        let mut bytes = 0u64;
        let mut ended = false;
        while let Some(event) = stream.recv().await.context("read S3 Select event")? {
            use SelectObjectContentEventStream::*;

            ensure!(!ended, "S3 Select event after End");
            match event {
                Records(records) => {
                    let chunk = records
                        .payload()
                        .context("missing S3 Select record payload")?
                        .as_ref();
                    bytes = bytes
                        .checked_add(chunk.len() as u64)
                        .context("S3 Select byte count overflow")?;
                    if let Some(verified) = &mut verified {
                        verified.update(chunk);
                    }
                }
                End(_) => ended = true,
                Cont(_) | Progress(_) | Stats(_) => {}
                _ => bail!("unrecognized S3 Select event"),
            }
        }
        ensure!(ended, "S3 Select stream ended before End");
        if let Some((verified, expected)) = verified.zip(self.sha256.as_deref()) {
            let actual = crate::wire::hex(&verified.finalize());
            ensure!(
                actual.eq_ignore_ascii_case(expected),
                "S3 Select result SHA-256 mismatch: expected {expected}, received {actual}"
            );
        }
        Ok(bytes)
    }
}
