use crate::{Dataset, Load, Op, retry::HttpFailure};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, clap::ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Fault {
    Timeout,
    Reset,
    Throttle,
    Corrupt,
}

impl Load {
    pub fn validate_fault(&self, op: Op, d: &Dataset) -> Result<()> {
        let Some(fault) = self.fault else {
            ensure!(
                self.fault_every.is_none() && self.fault_attempts.is_none(),
                "fault options require --fault"
            );
            return Ok(());
        };
        ensure!(
            matches!(op, Op::Get | Op::Range | Op::Stat),
            "faults require get, range or stat"
        );
        ensure!(
            self.fault_every.unwrap_or(1) > 0,
            "fault interval must be positive"
        );
        let attempts = self.fault_attempts.unwrap_or(1);
        ensure!(
            attempts > 0 && attempts <= self.read_retries.unwrap_or(0).saturating_add(1),
            "fault attempts exceed available attempts"
        );
        if fault == Fault::Corrupt {
            ensure!(
                op != Op::Stat && !self.size_only && d.minimum_size() > 0,
                "corruption requires verified nonempty reads"
            );
        }
        if fault == Fault::Timeout {
            ensure!(
                self.request_timeout_ms.is_some(),
                "timeout injection requires --request-timeout-ms"
            );
        }
        ensure!(
            attempts == 1 || matches!(fault, Fault::Reset | Fault::Throttle),
            "only resets and throttles can affect retries"
        );
        Ok(())
    }

    pub fn injected(&self, index: u64, retries_left: u8) -> Option<Fault> {
        self.fault.filter(|_| {
            index.is_multiple_of(self.fault_every.unwrap_or(1))
                && self.read_retries.unwrap_or(0) - retries_left < self.fault_attempts.unwrap_or(1)
        })
    }

    pub fn read_chunk(&self, mut data: bytes::Bytes, first: bool) -> bytes::Bytes {
        if first && !data.is_empty() && self.fault == Some(Fault::Corrupt) {
            let mut changed = bytes::BytesMut::from(data.as_ref());
            changed[0] ^= 1;
            data = changed.freeze();
        }
        data
    }
}

impl Fault {
    pub async fn inject(self) -> Result<()> {
        match self {
            Self::Timeout => std::future::pending().await,
            Self::Reset => Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "injected connection reset",
            )
            .into()),
            Self::Throttle => Err(HttpFailure {
                status: 503,
                message: "injected 503 SlowDown".into(),
            }
            .into()),
            Self::Corrupt => Ok(()),
        }
    }
}
