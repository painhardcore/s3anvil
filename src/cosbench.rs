mod driver;
mod selector;
use crate::{
    Load, MAX_OBJECT_SIZE, Mix, NewRun, Op, create,
    scenario::{Stage, StageConfig},
    scope::Scope,
};
use anyhow::{Context, Result, bail, ensure};
use roxmltree::{Document, Node};
pub(crate) use selector::{Group, Picker};
use selector::{Selector, Target};
use std::{collections::HashMap, fs, io::Read, path::PathBuf};

#[derive(clap::Args)]
pub struct Args {
    workload: PathBuf,
    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long, default_value = "us-east-1")]
    region: String,
    #[arg(long, default_value = ".s3anvil")]
    output: PathBuf,
    #[arg(long = "agent")]
    agents: Vec<String>,
    #[arg(
        long = "driver",
        conflicts_with = "agents",
        help = "Send S3 missions including XML credentials to this trusted COSBench Java driver URL"
    )]
    drivers: Vec<String>,
    #[command(flatten)]
    limits: crate::scenario::Limits,
}

type Settings<'a> = HashMap<&'a str, &'a str>;

pub async fn run(args: Args) -> Result<()> {
    let document = if args.workload == std::path::Path::new("-") {
        let mut document = String::new();
        std::io::stdin().read_to_string(&mut document)?;
        document
    } else {
        fs::read_to_string(&args.workload).context("read COSBench workload")?
    };
    let document = Document::parse(&document).context("parse COSBench XML")?;
    let root = document.root_element();
    ensure!(
        root.has_tag_name("workload"),
        "expected a COSBench workload"
    );
    let storage = child(root, "storage")?;
    ensure!(
        storage.attribute("type") == Some("s3"),
        "COSBench workflow requires S3 storage"
    );
    let storage = settings(storage)?;
    for (name, value) in &storage {
        ensure!(
            matches!(*name, "endpoint" | "accesskey" | "secretkey") || value.is_empty(),
            "unsupported COSBench storage setting {name}"
        );
    }
    let endpoint = args
        .endpoint
        .or_else(|| storage.get("endpoint").map(|value| (*value).to_owned()));
    let root_storage = child(root, "storage")?;
    for nested in root
        .descendants()
        .filter(|node| node.has_tag_name("storage"))
    {
        ensure!(
            nested == root_storage
                || nested
                    .attributes()
                    .map(|a| (a.name(), a.value()))
                    .eq(root_storage.attributes().map(|a| (a.name(), a.value()))),
            "COSBench stage and work storage must repeat the workload storage"
        );
    }
    let workflow = child(root, "workflow")?;
    let Timeline {
        mut stages,
        pauses_before: mut pauses,
        trailing_delay,
    } = timeline(workflow)?;
    ensure!(
        stages.len() >= 5,
        "expected COSBench init, prepare, measurement, cleanup and dispose stages"
    );
    if !args.drivers.is_empty() {
        ensure!(
            args.limits == Default::default(),
            "native scenario budgets require native execution"
        );
        return driver::run(
            &args.drivers,
            &stages,
            &pauses,
            storage,
            endpoint.context("missing driver S3 endpoint")?,
            args.output,
        )
        .await;
    }
    let init = setup(stages[0], "init")?;
    let prepare_node = only_work(stages[1])?;
    let prepare = setup(stages[1], "prepare")?;
    let teardown = setup(stages.pop().unwrap(), "dispose")?;
    let cleanup = setup(stages.pop().unwrap(), "cleanup")?;
    let skipped_cleanup_delay =
        pauses.split_off(pauses.len() - 2).iter().sum::<u64>() + trailing_delay;
    if skipped_cleanup_delay > 0 {
        eprintln!(
            "skipping {skipped_cleanup_delay} s of COSBench delay after the last measurement stage"
        );
    }
    let pause = |seconds: u64| (seconds > 0).then_some(seconds);
    let layout = Layout {
        prefix: init.get("cprefix").copied().unwrap_or_default(),
        object_prefix: prepare.get("oprefix").copied().unwrap_or_default(),
        containers: range(&init, "containers")?,
        objects: range(&prepare, "objects")?,
        size: ObjectSizes::parse(&prepare)?,
    };
    for preset in [&prepare, &cleanup, &teardown] {
        ensure!(
            layout.scope(preset)? == layout.containers,
            "COSBench setup must cover the same containers"
        );
    }
    let mut phases = vec![Stage::groups(vec![StageConfig {
        op: Op::Put,
        concurrency: Some(workers(prepare_node)?),
        load: Some(Load {
            pause_s: pause(pauses[0] + pauses[1]),
            ..Load::default()
        }),
        agents: Vec::new(),
    }])];
    let mut last_object = layout.objects.1;
    let mut cosbench_groups = Vec::new();
    for (stage, &seconds) in stages[2..].iter().zip(&pauses[2..]) {
        let groups = non_storage_elements(*stage)
            .map(|work| {
                let mut group =
                    layout.group(work, &args.agents, &mut last_object, &mut cosbench_groups)?;
                if let Some(load) = &mut group.load {
                    load.pause_s = pause(seconds);
                }
                Ok(group)
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(!groups.is_empty(), "COSBench stage has no workgroups");
        phases.push(Stage::groups(groups));
    }
    let clean_bounds = range(&cleanup, "objects")?;
    ensure!(
        clean_bounds.0 <= layout.objects.0
            && clean_bounds.1 >= last_object
            && cleanup.get("oprefix").copied().unwrap_or_default() == layout.object_prefix,
        "COSBench cleanup must cover the prepared and written keys"
    );
    let containers = layout.container_count();
    let objects = layout.key_bounds((layout.objects.0, last_object))?.1 + 1;
    let prepared = layout.key_bounds(layout.objects)?.1 + 1;
    let size = layout.size;
    let weights = if size.selector.custom() {
        Some(crate::sizes::Sizes::Cosbench(size.clone()))
    } else if size.step > 1 {
        Some(crate::sizes::Sizes::equally_weighted(
            size.minimum..=size.maximum,
            size.step,
        ))
    } else {
        None
    };
    create(
        NewRun {
            cosbench_groups,
            bucket: None,
            prefix_per_worker: false,
            key_template: None,
            key_width: None,
            managed_buckets: Some(
                u16::try_from(containers).context("too many COSBench containers")?,
            ),
            additional_buckets: Vec::new(),
            endpoint,
            interface: None,
            peer_endpoints: Vec::new(),
            resolve_endpoints: false,
            observe_endpoint: None,
            region: args.region,
            objects,
            batch_size: None,
            size: weights.is_none().then_some(size.maximum),
            min_size: (weights.is_none() && size.minimum < size.maximum).then_some(size.minimum),
            random_size: false,
            size_weights: weights,
            part_size: None,
            min_part_size: None,
            archive_class: None,
            checksum: None,
            sse_s3: false,
            sse_kms_key_id: None,
            sse_c: false,
            seed: 1,
            zero_payload: false,
            concurrency: 1,
            virtual_host: false,
            cors_origin: None,
            cors_method: None,
            output: args.output,
            load: Load::default(),
        },
        phases,
        Vec::new(),
        true,
        Some(prepared),
        args.limits,
    )
    .await
}

struct Layout<'a> {
    prefix: &'a str,
    object_prefix: &'a str,
    containers: (u64, u64),
    objects: (u64, u64),
    size: ObjectSizes,
}

impl Layout<'_> {
    fn container_count(&self) -> u64 {
        self.containers.1 - self.containers.0 + 1
    }

    fn scope(&self, config: &Settings<'_>) -> Result<(u64, u64)> {
        let containers = range(config, "containers")?;
        self.check_scope(config, containers)?;
        Ok(containers)
    }

    fn check_scope(&self, config: &Settings<'_>, containers: (u64, u64)) -> Result<()> {
        ensure!(
            containers.0 >= self.containers.0
                && containers.1 <= self.containers.1
                && config.get("cprefix").copied().unwrap_or_default() == self.prefix,
            "COSBench containers must belong to the initialized set"
        );
        Ok(())
    }

    fn key_bounds(&self, range: (u64, u64)) -> Result<(u64, u64)> {
        ensure!(
            range.0 >= self.objects.0,
            "COSBench object range starts before the prepared keys"
        );
        let buckets = self.container_count();
        let offset = range.0 - self.objects.0;
        let count = range.1 - self.objects.0 + 1;
        let end = count
            .checked_mul(buckets)
            .context("COSBench key count overflow")?;
        Ok((offset * buckets, end - 1))
    }

    fn group(
        &self,
        work: Node<'_, '_>,
        agents: &[String],
        last_object: &mut u64,
        groups: &mut Vec<Group>,
    ) -> Result<StageConfig> {
        ensure!(
            work.has_tag_name("work") && work.attribute("type").is_none_or(|kind| kind == "normal"),
            "unsupported COSBench measurement workgroup"
        );
        ensure!(
            work.attributes().all(|attr| matches!(
                attr.name(),
                "name"
                    | "workers"
                    | "runtime"
                    | "rampup"
                    | "rampdown"
                    | "type"
                    | "totalOps"
                    | "totalBytes"
                    | "config"
            )),
            "unsupported COSBench workgroup option"
        );
        let concurrency = workers(work)?;
        crate::engine::validate_concurrency(concurrency)?;
        let workers = concurrency as u64;
        let limit = |name| -> Result<Option<u64>> {
            let count = work
                .attribute(name)
                .unwrap_or("0")
                .parse::<u64>()
                .with_context(|| format!("invalid COSBench {name}"))?;
            Ok((count > 0).then_some(count))
        };
        let duration_s = limit("runtime")?;
        let mut per_worker = limit("totalOps")?.map(|n| n / workers);
        let total_bytes = limit("totalBytes")?;
        if let Some(bytes) = total_bytes {
            ensure!(
                self.size.minimum == self.size.maximum && self.size.minimum > 0,
                "COSBench totalBytes requires a fixed nonzero object size"
            );
            let count = (bytes / workers).div_ceil(self.size.minimum as u64);
            per_worker = Some(per_worker.map_or(count, |ops| ops.min(count)));
        }
        ensure!(
            duration_s.is_some() != per_worker.is_some() && per_worker != Some(0),
            "COSBench work needs runtime or finite limits of at least one operation per worker"
        );
        let requests = per_worker
            .map(|n| n.checked_mul(workers).context("COSBench request overflow"))
            .transpose()?;
        let mut group = Group {
            rampup: limit("rampup")?.unwrap_or(0),
            rampdown: limit("rampdown")?.unwrap_or(0),
            container_base: self.containers.0,
            object_base: self.objects.0,
            ..Group::default()
        };
        let mut mix = Mix::default();
        let mut read_scope = None;
        let mut write_scope = None;
        for operation in non_storage_elements(work) {
            ensure!(
                operation.has_tag_name("operation"),
                "unsupported COSBench work element"
            );
            let mut config = settings(work)?;
            config.extend(settings(operation)?);
            ensure!(
                config.keys().all(|key| matches!(
                    *key,
                    "cprefix" | "oprefix" | "containers" | "objects" | "sizes" | "hashcheck"
                )),
                "unsupported COSBench operation setting"
            );
            validate_ignored_hashcheck(&config)?;
            let kind = operation.attribute("type");
            let list_bucket = kind == Some("list") && !config.contains_key("objects");
            ensure!(
                config.get("oprefix").copied().unwrap_or_default() == self.object_prefix
                    || list_bucket && !config.contains_key("oprefix"),
                "COSBench operation must use the prepared object prefix"
            );
            let select = |name| -> Result<Selector> {
                let pattern = config
                    .get(name)
                    .with_context(|| format!("missing COSBench {name} selector"))?;
                Selector::try_from((*pattern).to_owned())
            };
            let target = Target {
                containers: select("containers")?,
                objects: (!list_bucket).then(|| select("objects")).transpose()?,
            };
            let containers = target.containers.bounds();
            self.check_scope(&config, containers)?;
            let objects = target
                .objects
                .as_ref()
                .map_or(self.objects, Selector::bounds);
            let (start, end) = self.key_bounds(objects)?;
            let first_bucket = containers.0 - self.containers.0;
            let last_bucket = containers.1 - self.containers.0;
            let scope: Scope = format!("{start}-{end}@{first_bucket}-{last_bucket}").parse()?;
            let weight = operation.attribute("ratio").unwrap_or("100").parse()?;
            ensure!(weight > 0, "COSBench operation ratio must be positive");
            match kind {
                Some("read") => {
                    ensure!(
                        mix.get == 0 && objects.1 <= self.objects.1,
                        "COSBench workgroups support one read range within the prepared keys"
                    );
                    mix.get = weight;
                    group.read = Some(target);
                    read_scope = Some(scope);
                }
                Some("write") => {
                    ensure!(
                        mix.put == 0 && self.size.matches(&ObjectSizes::parse(&config)?),
                        "COSBench workgroups support one write range with the prepared size distribution"
                    );
                    mix.put = weight;
                    group.write = Some(target);
                    write_scope = Some(scope);
                    *last_object = (*last_object).max(objects.1);
                }
                Some("list") => {
                    ensure!(mix.list == 0, "duplicate COSBench list operation");
                    mix.list = weight;
                    group.list = Some(target);
                }
                Some("delete") => {
                    ensure!(mix.delete == 0, "duplicate COSBench delete operation");
                    mix.delete = weight;
                    group.delete = Some(target);
                }
                _ => bail!("COSBench workgroups support read, write, list and delete operations"),
            }
        }
        ensure!(mix.total() > 0, "COSBench workgroup has no operations");
        ensure!(
            mix.list == 0 && mix.delete == 0 || total_bytes.is_none(),
            "COSBench totalBytes cannot include list or delete"
        );
        let cosbench_group = group.custom().then(|| {
            read_scope = None;
            write_scope = None;
            groups.push(group);
            groups.len() - 1
        });
        Ok(StageConfig {
            op: Op::Mixed,
            concurrency: Some(concurrency),
            load: Some(Load {
                duration_s,
                requests,
                mix: Some(mix),
                cosbench_group,
                read_scope,
                write_scope,
                ..Load::default()
            }),
            agents: agents.to_vec(),
        })
    }
}

fn non_storage_elements<'a, 'input>(
    node: Node<'a, 'input>,
) -> impl Iterator<Item = Node<'a, 'input>> {
    node.children()
        .filter(|child| child.is_element() && !child.has_tag_name("storage"))
}

fn child<'a, 'input>(node: Node<'a, 'input>, name: &str) -> Result<Node<'a, 'input>> {
    node.children()
        .find(|child| child.is_element() && child.has_tag_name(name))
        .with_context(|| format!("missing COSBench {name}"))
}

fn only_work<'a, 'input>(stage: Node<'a, 'input>) -> Result<Node<'a, 'input>> {
    let mut items = non_storage_elements(stage);
    let work = items.next().context("missing COSBench setup work")?;
    ensure!(
        work.has_tag_name("work") && items.next().is_none(),
        "expected one COSBench setup work"
    );
    Ok(work)
}

fn setup<'a, 'input>(stage: Node<'a, 'input>, kind: &str) -> Result<Settings<'a>> {
    let work = only_work(stage)?;
    ensure!(
        work.attribute("type") == Some(kind),
        "expected COSBench {kind} stage"
    );
    let values = settings(work)?;
    validate_ignored_hashcheck(&values)?;
    ensure!(
        values.keys().all(|key| match *key {
            "cprefix" | "containers" => true,
            "hashcheck" => kind == "prepare",
            "objects" | "oprefix" => matches!(kind, "prepare" | "cleanup"),
            "sizes" => kind == "prepare",
            _ => false,
        }),
        "unsupported COSBench {kind} setting"
    );
    for name in ["containers", "objects"] {
        ensure!(
            values
                .get(name)
                .is_none_or(|value| value.starts_with("r(") || value.starts_with("c(")),
            "COSBench setup selectors must use r(...) or c(...)"
        );
    }
    Ok(values)
}

fn validate_ignored_hashcheck(config: &Settings<'_>) -> Result<()> {
    ensure!(
        config
            .get("hashcheck")
            .is_none_or(|value| matches!(*value, "true" | "false")),
        "COSBench hashcheck must be true or false"
    );
    Ok(())
}

struct Timeline<'a, 'input> {
    stages: Vec<Node<'a, 'input>>,
    pauses_before: Vec<u64>,
    trailing_delay: u64,
}

fn timeline<'a, 'input>(workflow: Node<'a, 'input>) -> Result<Timeline<'a, 'input>> {
    let (mut stages, mut pauses_before, mut pending) = (Vec::new(), Vec::new(), 0u64);
    for stage in non_storage_elements(workflow) {
        ensure!(
            stage.has_tag_name("workstage"),
            "expected COSBench workstages"
        );
        ensure!(
            stage
                .attributes()
                .all(|a| matches!(a.name(), "name" | "closuredelay")),
            "unsupported COSBench workstage option"
        );
        let delay: u64 = stage
            .attribute("closuredelay")
            .unwrap_or("0")
            .parse()
            .context("invalid COSBench closuredelay")?;
        let works: Vec<_> = non_storage_elements(stage).collect();
        let delay_stage = !works.is_empty()
            && works.iter().all(|work| {
                work.attribute("type") == Some("delay")
                    && non_storage_elements(*work).all(|op| op.attribute("type") == Some("delay"))
            });
        if !delay_stage {
            ensure!(
                works
                    .iter()
                    .all(|work| work.attribute("type") != Some("delay")),
                "COSBench delay works need a stage of their own"
            );
            stages.push(stage);
            pauses_before.push(pending);
            pending = 0;
        }
        pending = pending
            .checked_add(delay)
            .context("COSBench delay overflow")?;
        ensure!(
            pending <= 86400,
            "COSBench delays must total at most 86400 seconds"
        );
    }
    Ok(Timeline {
        stages,
        pauses_before,
        trailing_delay: pending,
    })
}

fn settings<'a, 'input>(node: Node<'a, 'input>) -> Result<Settings<'a>> {
    let mut values = HashMap::new();
    for part in node
        .attribute("config")
        .unwrap_or_default()
        .split(';')
        .filter(|part| !part.trim().is_empty())
    {
        let (key, value) = part
            .split_once('=')
            .context("invalid COSBench configuration entry")?;
        ensure!(
            values.insert(key.trim(), value.trim()).is_none(),
            "duplicate COSBench setting {key}"
        );
    }
    Ok(values)
}

fn range(config: &Settings<'_>, name: &str) -> Result<(u64, u64)> {
    let selector = config
        .get(name)
        .with_context(|| format!("missing COSBench {name} selector"))?;
    let (kind, values) = selector
        .split_once('(')
        .context("invalid COSBench selector")?;
    let values = values
        .strip_suffix(')')
        .context("invalid COSBench selector")?;
    let (first, last) = match kind {
        "c" => (values, values),
        "r" | "u" => values
            .split_once(',')
            .context("COSBench range needs two bounds")?,
        _ => bail!("unsupported COSBench {name} selector"),
    };
    let first = first.trim().parse::<u64>()?;
    let last = last.trim().parse::<u64>()?;
    ensure!(
        first <= last && last < u64::MAX,
        "invalid COSBench {name} bounds"
    );
    Ok((first, last))
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ObjectSizes {
    selector: Selector,
    pub minimum: usize,
    pub maximum: usize,
    step: usize,
}

impl ObjectSizes {
    fn parse(config: &Settings<'_>) -> Result<Self> {
        let value = config.get("sizes").context("missing COSBench sizes")?;
        Self::from_pattern(value)
    }

    fn matches(&self, other: &Self) -> bool {
        self.minimum == other.minimum
            && self.maximum == other.maximum
            && self.step == other.step
            && (!self.selector.custom() && !other.selector.custom()
                || self.selector == other.selector)
    }

    pub(crate) fn sample(&self, seed: u64, index: u64) -> usize {
        self.selector
            .pick(index, &mut fastrand::Rng::with_seed(seed)) as usize
            * self.step
    }

    pub(crate) fn pattern(self) -> String {
        let unit = match self.step {
            1 => "B",
            1000 => "KB",
            1_000_000 => "MB",
            _ => "GB",
        };
        format!("{}{unit}", String::from(self.selector))
    }

    pub(crate) fn from_pattern(value: &str) -> Result<Self> {
        let (selector, unit) = value.split_once(')').context("invalid COSBench sizes")?;
        let selector = Selector::try_from(format!("{selector})"))?;
        let (minimum, maximum) = selector.bounds();
        let step = match unit.trim().to_ascii_uppercase().as_str() {
            "" | "B" => 1,
            "KB" => 1_000,
            "MB" => 1_000_000,
            "GB" => 1_000_000_000,
            _ => bail!("unsupported COSBench size unit"),
        };
        let bytes = |bound| {
            usize::try_from(bound)?
                .checked_mul(step)
                .context("COSBench object size overflow")
        };
        let (minimum, maximum) = (bytes(minimum)?, bytes(maximum)?);
        ensure!(
            minimum <= maximum && maximum <= MAX_OBJECT_SIZE,
            "invalid COSBench size bounds"
        );
        Ok(Self {
            minimum,
            maximum,
            step: if minimum == maximum && !selector.custom() {
                1
            } else {
                step
            },
            selector,
        })
    }
}

fn workers(work: Node<'_, '_>) -> Result<usize> {
    work.attribute("workers")
        .context("COSBench work needs workers")?
        .parse()
        .context("invalid COSBench worker count")
}
