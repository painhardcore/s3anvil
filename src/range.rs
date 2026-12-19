use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{fmt, ops::Range, str::FromStr};

#[derive(Clone, Copy, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct ReadRange {
    first: usize,
    last: usize,
    random_size: Option<usize>,
}

impl ReadRange {
    pub fn partition(size: usize, parts: usize, n: usize) -> Self {
        let width = size / parts;
        let extra = size % parts;
        let first = n * width + n.min(extra);
        Self {
            first,
            last: first + width + usize::from(n < extra) - 1,
            random_size: None,
        }
    }

    pub fn validate(self, minimum_object_size: usize) -> Result<()> {
        ensure!(
            self.last < minimum_object_size,
            "byte range must fit the smallest object"
        );
        Ok(())
    }

    pub fn select(self, seed: u64) -> Range<usize> {
        let end = self.last + 1;
        match self.random_size {
            Some(size) => {
                let offset = fastrand::Rng::with_seed(seed).usize(self.first..=end - size);
                offset..offset + size
            }
            None => self.first..end,
        }
    }
}

impl FromStr for ReadRange {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let (bounds, random_size) = match value.split_once('/') {
            Some((bounds, size)) => (
                bounds,
                Some(size.parse::<usize>().context("invalid range size")?),
            ),
            None => (value, None),
        };
        let (first, last) = bounds
            .split_once('-')
            .context("expected FIRST-LAST[/SIZE]")?;
        let first = first.parse::<usize>().context("invalid range start")?;
        let last = last.parse::<usize>().context("invalid range end")?;
        ensure!(
            first <= last && last < usize::MAX,
            "invalid byte range bounds"
        );
        ensure!(
            random_size.is_none_or(|size| size > 0 && size <= last - first + 1),
            "byte range size must fit the bounds"
        );
        Ok(Self {
            first,
            last,
            random_size,
        })
    }
}

impl TryFrom<String> for ReadRange {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<ReadRange> for String {
    fn from(value: ReadRange) -> Self {
        value.to_string()
    }
}

impl fmt::Display for ReadRange {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{}-{}", self.first, self.last)?;
        if let Some(size) = self.random_size {
            write!(out, "/{size}")?;
        }
        Ok(())
    }
}
