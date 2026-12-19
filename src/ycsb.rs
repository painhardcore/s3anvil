use crate::{Dataset, KeyOrder, Load, Mix, Op, engine};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::Client;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, clap::ValueEnum, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Profile {
    A,
    B,
    C,
    D,
    E,
    F,
}

impl Profile {
    pub fn mix(self) -> Mix {
        let (get, put, list) = match self {
            Self::A | Self::F => (1, 1, 0),
            Self::B | Self::D => (19, 1, 0),
            Self::C => (1, 0, 0),
            Self::E => (0, 1, 19),
        };
        Mix {
            get,
            put,
            list,
            ..Default::default()
        }
    }

    pub fn max_payloads(self) -> u64 {
        match self {
            Self::A | Self::B => 2,
            Self::F => 3,
            Self::E => 100,
            _ => 1,
        }
    }

    pub fn order(self) -> KeyOrder {
        if self == Self::D {
            KeyOrder::Latest
        } else {
            KeyOrder::Zipfian
        }
    }

    pub fn validate(self, op: Op, d: &Dataset, load: Load) -> Result<()> {
        ensure!(
            op == Op::Mixed
                && load.mix.is_none()
                && load.sequence.is_none()
                && load.key_order.is_none()
                && load.read_scope.is_none()
                && load.write_scope.is_none()
                && !load.post
                && !load.size_only,
            "YCSB requires verified mixed traffic with preset key and operation selection"
        );
        ensure!(
            matches!(self, Self::D | Self::E) == load.live_keys.is_some(),
            "supply --live-keys for YCSB D and E only"
        );
        ensure!(
            d.size == d.minimum_size() && d.size > 0 && !d.read_only(),
            "YCSB requires fixed nonempty seeded records"
        );
        if self == Self::E {
            ensure!(
                d.bucket_count() == 1 && d.worker_prefixes.is_none() && !d.has_directory_bucket(),
                "YCSB scans require one lexicographically ordered bucket and a shared prefix"
            );
        }
        Ok(())
    }

    pub fn label(self, op: Op) -> Op {
        match (self, op) {
            (Self::A | Self::B, Op::Put) => Op::Update,
            (Self::F, Op::Put) => Op::ReadModifyWrite,
            (Self::E, Op::List) => Op::Scan,
            _ => op,
        }
    }

    pub async fn request(
        self,
        c: &Client,
        d: &Dataset,
        op: Op,
        key: u64,
        index: u64,
    ) -> Result<u64> {
        let get = || engine::single_request(c, d, Op::Get, key, None);
        let put = || engine::single_request(c, d, Op::Put, key, None);
        match self.label(op) {
            Op::Get => get().await,
            Op::Put => put().await,
            Op::Update => Ok(get().await? + put().await?),
            Op::ReadModifyWrite => Ok(get().await? + get().await? + put().await?),
            Op::Scan => scan(c, d, key, index).await,
            _ => unreachable!(),
        }
    }
}

async fn scan(client: &Client, d: &Dataset, start: u64, index: u64) -> Result<u64> {
    let count = fastrand::Rng::with_seed(d.seed.rotate_left(11) ^ index).usize(1..=100);
    let prefix = format!(
        "{}writes/{}/",
        d.prefix(),
        d.write_phase.context("missing YCSB pool")?
    );
    let mut previous = None;
    let mut remaining = count;
    let mut next = None;
    let mut bytes = 0;
    loop {
        let page = client
            .list_objects_v2()
            .bucket(d.bucket_for(start))
            .prefix(&prefix)
            .set_start_after((start > 0 && next.is_none()).then(|| d.key(start - 1)))
            .set_continuation_token(next.clone())
            .max_keys(remaining as i32)
            .send()
            .await?;
        for object in page.contents() {
            let name = object.key().context("missing scan key")?;
            let n = d.key_index(name)?;
            ensure!(
                remaining > 0 && name == d.key(n) && previous.map_or(n == start, |last| n > last),
                "unexpected YCSB scan order"
            );
            bytes += engine::single_request(client, d, Op::Get, n, None).await?;
            remaining -= 1;
            previous = Some(n);
        }
        if remaining == 0 || !page.is_truncated().unwrap_or_default() {
            break;
        }
        let token = page
            .next_continuation_token()
            .context("missing scan token")?;
        ensure!(
            !page.contents().is_empty() && Some(token) != next.as_deref(),
            "scan did not advance"
        );
        next = Some(token.to_owned());
    }
    ensure!(previous.is_some(), "scan missed its starting key");
    Ok(bytes)
}
