use anyhow::{Context, Result, ensure};
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumType};
use base64::{Engine, engine::general_purpose::STANDARD};
use clap::ValueEnum;
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Checksum {
    Crc32,
    Crc32c,
    #[value(name = "crc64nvme")]
    Crc64Nvme,
    Sha1,
    Sha256,
    #[serde(rename = "crc32-fo")]
    #[value(name = "crc32-fo")]
    Crc32Full,
    #[serde(rename = "crc32c-fo")]
    #[value(name = "crc32c-fo")]
    Crc32cFull,
    Md5,
    Md5cs,
    Sha512,
    Xxh64,
    Xxh3,
    Xxh128,
}

impl Checksum {
    pub fn multipart_type(self) -> ChecksumType {
        match self {
            Self::Crc64Nvme | Self::Crc32Full | Self::Crc32cFull => ChecksumType::FullObject,
            _ => ChecksumType::Composite,
        }
    }

    pub fn buffered(self) -> bool {
        matches!(
            self,
            Self::Md5 | Self::Md5cs | Self::Sha512 | Self::Xxh64 | Self::Xxh3 | Self::Xxh128
        )
    }

    pub fn digest(self, data: &[u8]) -> Option<(Self, String)> {
        use xxhash_rust::{
            xxh3::{xxh3_64, xxh3_128},
            xxh64::xxh64,
        };
        let value = match self {
            Self::Md5 | Self::Md5cs => STANDARD.encode(Md5::digest(data)),
            Self::Sha512 => {
                STANDARD.encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA512, data))
            }
            Self::Xxh64 => STANDARD.encode(xxh64(data, 0).to_be_bytes()),
            Self::Xxh3 => STANDARD.encode(xxh3_64(data).to_be_bytes()),
            Self::Xxh128 => STANDARD.encode(xxh3_128(data).to_be_bytes()),
            _ => return None,
        };
        Some((self, value))
    }

    pub fn verify(self, value: Option<&str>, expected: Option<&str>) -> Result<()> {
        let length = match self {
            Self::Crc32 | Self::Crc32Full | Self::Crc32c | Self::Crc32cFull => 4,
            Self::Crc64Nvme | Self::Xxh3 | Self::Xxh64 => 8,
            Self::Sha1 => 20,
            Self::Sha256 => 32,
            Self::Sha512 => 64,
            Self::Xxh128 | Self::Md5cs => 16,
            Self::Md5 => return Ok(()),
        };
        let value = value.with_context(|| {
            format!(
                "missing {} checksum in response",
                ChecksumAlgorithm::from(self).as_str()
            )
        })?;
        let digest = value.split_once('-').map_or(value, |(digest, _)| digest);
        ensure!(
            STANDARD.decode(digest)?.len() == length,
            "invalid response checksum length"
        );
        ensure!(
            expected.is_none_or(|digest| digest == value),
            "response checksum differs from uploaded payload"
        );
        Ok(())
    }
}

impl From<Checksum> for ChecksumAlgorithm {
    fn from(value: Checksum) -> Self {
        match value {
            Checksum::Crc32 | Checksum::Crc32Full => Self::Crc32,
            Checksum::Crc32c | Checksum::Crc32cFull => Self::Crc32C,
            Checksum::Crc64Nvme => Self::Crc64Nvme,
            Checksum::Sha1 => Self::Sha1,
            Checksum::Sha256 => Self::Sha256,
            Checksum::Md5 | Checksum::Md5cs => Self::Md5,
            Checksum::Sha512 => Self::Sha512,
            Checksum::Xxh64 => Self::Xxhash64,
            Checksum::Xxh3 => Self::Xxhash3,
            Checksum::Xxh128 => Self::Xxhash128,
        }
    }
}

#[derive(Clone)]
pub struct CustomerKey {
    key: String,
    md5: String,
}

impl CustomerKey {
    pub fn from_env() -> Result<Self> {
        let value = std::env::var("S3ANVIL_SSE_CUSTOMER_KEY")
            .context("set S3ANVIL_SSE_CUSTOMER_KEY to a base64-encoded AES-256 key")?;
        let bytes = STANDARD
            .decode(value.trim())
            .context("invalid base64 customer key")?;
        ensure!(bytes.len() == 32, "SSE-C requires a 32-byte customer key");
        Ok(Self {
            key: STANDARD.encode(&bytes),
            md5: STANDARD.encode(Md5::digest(bytes)),
        })
    }

    pub fn algorithm(&self) -> String {
        "AES256".into()
    }

    pub fn key(&self) -> String {
        self.key.clone()
    }

    pub fn md5(&self) -> String {
        self.md5.clone()
    }

    pub fn verify(&self, algorithm: Option<&str>, md5: Option<&str>) -> Result<()> {
        ensure!(
            algorithm == Some("AES256") && md5 == Some(self.md5.as_str()),
            "object response missing expected SSE-C encryption metadata"
        );
        Ok(())
    }
}
