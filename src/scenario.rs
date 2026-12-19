mod limits;
pub mod warp;
pub use limits::Limits;

use crate::{Dataset, Existing, Load, NewRun, Op, cluster, create, engine, read};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::Value;
use std::{collections::HashMap, fs, path::Path, sync::Arc};
use tokio::{sync::OnceCell, task::JoinSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scenario {
    version: u8,
    dataset: NewRun,
    phases: Vec<Stage>,
    #[serde(default)]
    warmup: Vec<Stage>,
    #[serde(default)]
    cleanup: bool,
    seed_objects: Option<u64>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum Stage {
    Operation(Op),
    Configured(Box<StageConfig>),
    Parallel(Parallel),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parallel {
    parallel: Vec<StageConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageConfig {
    pub(crate) op: Op,
    pub(crate) concurrency: Option<usize>,
    pub(crate) load: Option<Load>,
    #[serde(default)]
    pub(crate) agents: Vec<String>,
}

pub struct Phase {
    pub op: Op,
    pub concurrency: usize,
    pub load: Load,
    pub agents: Vec<String>,
}

#[derive(Debug)]
pub struct Interrupted;

impl std::fmt::Display for Interrupted {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("scenario interrupted")
    }
}

impl std::error::Error for Interrupted {}

impl Phase {
    pub async fn run(
        self,
        client: &tokio::sync::OnceCell<aws_sdk_s3::Client>,
        dataset: &Dataset,
        output: &Path,
    ) -> Result<()> {
        if self.agents.is_empty() {
            return engine::run(
                client,
                output,
                dataset,
                self.op,
                self.concurrency,
                self.load,
            )
            .await;
        }
        let dataset = dataset.clone();
        let args = Existing {
            run: output.to_owned(),
            concurrency: self.concurrency,
            load: self.load,
        };
        tokio::task::spawn_blocking(move || {
            cluster::coordinate_phase(&dataset, self.op, args, self.agents)
        })
        .await?
    }
}

impl Stage {
    pub(crate) fn groups(mut groups: Vec<StageConfig>) -> Self {
        if groups.len() == 1 {
            Self::Configured(Box::new(groups.pop().unwrap()))
        } else {
            Self::Parallel(Parallel { parallel: groups })
        }
    }

    pub fn resolve(self, dataset: &NewRun) -> Vec<Phase> {
        match self {
            Self::Operation(op) => vec![Phase {
                op,
                concurrency: dataset.concurrency,
                load: dataset.load,
                agents: Vec::new(),
            }],
            Self::Configured(stage) => vec![stage.resolve(dataset)],
            Self::Parallel(stage) => stage
                .parallel
                .into_iter()
                .map(|group| group.resolve(dataset))
                .collect(),
        }
    }

    fn op(&self) -> Option<Op> {
        match self {
            Self::Operation(op) => Some(*op),
            Self::Configured(stage) => Some(stage.op),
            Self::Parallel(_) => None,
        }
    }
}

impl StageConfig {
    fn resolve(self, dataset: &NewRun) -> Phase {
        Phase {
            op: self.op,
            concurrency: self.concurrency.unwrap_or(dataset.concurrency),
            load: self.load.unwrap_or(dataset.load),
            agents: self.agents,
        }
    }
}

pub async fn run_stage(
    mut groups: Vec<Phase>,
    client: &Arc<OnceCell<aws_sdk_s3::Client>>,
    dataset: &Dataset,
    output: &Path,
    stage: usize,
) -> Result<()> {
    if groups.len() == 1 {
        return groups.pop().unwrap().run(client, dataset, output).await;
    }
    let output = output.join(format!("stage-{}", stage + 1));
    fs::create_dir(&output)?;
    let work: Vec<_> = (0..groups.len())
        .map(|index| {
            let dir = output.join(format!("group-{}", index + 1));
            fs::create_dir(&dir)?;
            Ok(dir)
        })
        .collect::<Result<_>>()?;
    let mut tasks = JoinSet::new();
    for (group, dir) in groups.into_iter().zip(work) {
        let client = Arc::clone(client);
        let dataset = dataset.clone();
        tasks.spawn(async move {
            group
                .run(&client, &dataset, &dir)
                .await
                .with_context(|| format!("workgroup {}", dir.display()))
        });
    }
    let mut errors = Vec::new();
    let mut interruption = None;
    while let Some(task) = tasks.join_next().await {
        if let Err(error) = task.map_err(anyhow::Error::from).and_then(|result| result) {
            if error.is::<Interrupted>() {
                interruption.get_or_insert(error);
            } else {
                errors.push(format!("{error:#}"));
            }
        }
    }
    ensure!(errors.is_empty(), "{}", errors.join("\n"));
    interruption.map_or(Ok(()), Err)
}

pub async fn run(path: &Path, variables: Vec<String>, limits: Limits) -> Result<()> {
    let mut vars = HashMap::new();
    for variable in &variables {
        let (key, text) = variable
            .split_once('=')
            .context("expected --var NAME=JSON")?;
        ensure!(!key.is_empty(), "expected a variable name");
        let value: Value = serde_json::from_str(text)
            .with_context(|| format!("invalid JSON for variable {key}"))?;
        ensure!(
            vars.insert(key, value).is_none(),
            "duplicate variable {key}"
        );
    }
    let mut document = read(path)?;
    substitute(&mut document, &vars)?;
    let scenario: Scenario = serde_json::from_value(document)
        .with_context(|| format!("invalid scenario {}", path.display()))?;
    ensure!(
        scenario.version == 1
            && matches!(
                scenario.phases.first().and_then(Stage::op),
                Some(Op::Put | Op::MultipartPut | Op::Snowball | Op::Fanout | Op::ZipGet)
            ),
        "version 1 scenarios must begin with put, multipart-put, snowball, fanout or zip-get"
    );
    create(
        scenario.dataset,
        scenario.phases,
        scenario.warmup,
        scenario.cleanup,
        scenario.seed_objects,
        limits,
    )
    .await
}

fn substitute(value: &mut Value, vars: &HashMap<&str, Value>) -> Result<()> {
    match value {
        Value::Object(map) if map.len() == 1 && map.contains_key("$var") => {
            let key = map["$var"]
                .as_str()
                .context("expected a string variable name")?;
            *value = vars
                .get(key)
                .with_context(|| format!("missing variable {key}"))?
                .clone();
        }
        Value::Object(map) => {
            for field in map.values_mut() {
                substitute(field, vars)?;
            }
        }
        Value::Array(values) => {
            for item in values {
                substitute(item, vars)?;
            }
        }
        _ => {}
    }
    Ok(())
}
