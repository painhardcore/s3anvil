use crate::{Mix, Op};
use anyhow::{Result, bail, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "Vec<Op>", into = "Vec<Op>")]
pub(crate) struct Sequence {
    slots: [Op; 32],
    len: usize,
}

impl TryFrom<Vec<Op>> for Sequence {
    type Error = anyhow::Error;

    fn try_from(ops: Vec<Op>) -> Result<Self> {
        let len = ops.len();
        ensure!(
            (1..=32).contains(&len),
            "sequence requires 1 to 32 operations"
        );
        let mut slots = [Op::Get; 32];
        for (slot, op) in slots.iter_mut().zip(ops) {
            if !matches!(
                op,
                Op::Get | Op::Put | Op::Stat | Op::Range | Op::List | Op::Delete
            ) {
                bail!("unsupported sequence operation {op:?}");
            }
            *slot = op;
        }
        Ok(Self { slots, len })
    }
}

impl From<Sequence> for Vec<Op> {
    fn from(value: Sequence) -> Self {
        value.slots[..value.len].to_vec()
    }
}

impl std::str::FromStr for Sequence {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        text.split(',')
            .map(|op| Op::from_str(op, false).map_err(anyhow::Error::msg))
            .collect::<Result<Vec<_>>>()?
            .try_into()
    }
}

impl Sequence {
    pub fn pick(self, index: u64) -> Op {
        self.slots[(index % self.len as u64) as usize]
    }

    pub fn weights(self) -> Mix {
        let mut mix = Mix::default();
        for op in &self.slots[..self.len] {
            match op {
                Op::Get => mix.get += 1,
                Op::Put => mix.put += 1,
                Op::Stat => mix.stat += 1,
                Op::Range => mix.range += 1,
                Op::List => mix.list += 1,
                Op::Delete => mix.delete += 1,
                _ => unreachable!(),
            }
        }
        mix
    }
}
