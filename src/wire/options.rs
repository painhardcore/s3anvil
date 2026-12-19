use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Input {
    headers: BTreeMap<String, String>,
    query: BTreeMap<String, String>,
}

#[derive(Default, serde::Serialize)]
pub struct Options {
    pub headers: BTreeMap<String, String>,
    pub query: String,
}

fn extension(name: &str) -> bool {
    name.starts_with("x-")
        && name.len() > 2
        && !name.starts_with("x-amz-")
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Options {
    pub fn read() -> Result<Self> {
        let raw = std::env::var("S3ANVIL_SIGNED_OPTIONS").context("set S3ANVIL_SIGNED_OPTIONS")?;
        let input: Input = serde_json::from_str(&raw)
            .map_err(|_| anyhow::anyhow!("invalid S3ANVIL_SIGNED_OPTIONS JSON"))?;
        ensure!(
            !input.headers.is_empty() || !input.query.is_empty(),
            "empty signed options"
        );
        let mut headers = BTreeMap::new();
        for (name, value) in input.headers {
            let name = name.to_ascii_lowercase();
            ensure!(
                extension(&name)
                    || matches!(
                        name.as_str(),
                        "content-type"
                            | "cache-control"
                            | "content-disposition"
                            | "consistency-control"
                    )
                    || (name.starts_with("x-amz-meta-") && name.len() > 11),
                "expected a custom x- header, x-amz-meta- header, consistency-control or content setting"
            );
            ensure!(
                hyper::header::HeaderName::from_bytes(name.as_bytes()).is_ok()
                    && value.bytes().all(|b| b == b' ' || b.is_ascii_graphic()),
                "invalid signed header"
            );
            let value = value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
            if name == "consistency-control" {
                ensure!(
                    matches!(
                        value.as_str(),
                        "all"
                            | "available"
                            | "strong-global"
                            | "strong-site"
                            | "read-after-new-write"
                            | "weak"
                    ),
                    "invalid StorageGRID consistency control"
                );
            }
            ensure!(
                headers.insert(name, value).is_none(),
                "duplicate signed header"
            );
        }
        let mut query = Vec::new();
        for (name, value) in input.query {
            ensure!(
                extension(&name),
                "expected a lowercase custom x- query parameter"
            );
            query.push(format!(
                "{name}={}",
                super::encode(&value).replace('/', "%2F")
            ));
        }
        Ok(Self {
            headers,
            query: query.join("&"),
        })
    }
}

pub fn contains_value(message: &str) -> bool {
    let Ok(raw) = std::env::var("S3ANVIL_SIGNED_OPTIONS") else {
        return false;
    };
    let Ok(input) = serde_json::from_str::<Input>(&raw) else {
        return false;
    };
    input.headers.values().any(|value| {
        let normal = value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
        !normal.is_empty() && (message.contains(value) || message.contains(&normal))
    }) || input.query.values().any(|value| {
        !value.is_empty()
            && (message.contains(value)
                || message.contains(&super::encode(value).replace('/', "%2F")))
    })
}
