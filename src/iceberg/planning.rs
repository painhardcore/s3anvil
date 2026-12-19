use super::{Catalog, HttpConnection};
use anyhow::{Context, Result, bail, ensure};
use hyper::Method;
use serde_json::{Value, json};
use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};
use url::form_urlencoded;

impl Catalog {
    pub(super) async fn plan_scan(
        &self,
        connection: &mut HttpConnection,
        n: u64,
        require_files: bool,
    ) -> Result<u64> {
        let table = self.table(n);
        let mut cancel = None;
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            self.fetch_plan(connection, &table, &mut cancel, require_files),
        )
        .await
        .context("Iceberg scan planning timed out")
        .and_then(|result| result);
        if let (Err(error), Some(path)) = (&result, cancel)
            && let Err(cancel_error) = self.delete(connection, &path).await
        {
            bail!("{error:#}; cancelling scan plan also failed: {cancel_error:#}");
        }
        result
    }

    async fn fetch_plan(
        &self,
        connection: &mut HttpConnection,
        table: &str,
        cancel: &mut Option<String>,
        require_files: bool,
    ) -> Result<u64> {
        let plan_path = format!("{table}/plan");
        let (mut value, mut bytes) = self
            .json(connection, Method::POST, &plan_path, json!({}))
            .await?;
        if let Some(id) = value["plan-id"].as_str() {
            ensure!(!matches!(id, "" | "." | ".."), "invalid Iceberg plan ID");
            let segment: String = form_urlencoded::byte_serialize(id.as_bytes()).collect();
            *cancel = Some(format!("{plan_path}/{}", segment.replace('+', "%20")));
        }
        loop {
            match value["status"].as_str() {
                Some("completed") => break,
                Some("submitted") => {
                    let path = cancel.as_deref().context("missing Iceberg plan ID")?;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let (poll, count) = self
                        .json(connection, Method::GET, path, Value::Null)
                        .await?;
                    value = poll;
                    bytes += count;
                }
                Some("failed" | "cancelled") => {
                    *cancel = None;
                    bail!("Iceberg scan planning returned {}", value["status"]);
                }
                _ => bail!("invalid Iceberg scan planning status"),
            }
        }
        let tasks_path = format!("{table}/tasks");
        let mut tasks = Tasks::default();
        tasks.add(&value)?;
        while let Some(task) = tasks.pending.pop_front() {
            let (page, count) = self
                .json(
                    connection,
                    Method::POST,
                    &tasks_path,
                    json!({"plan-task": task}),
                )
                .await?;
            tasks.add(&page)?;
            bytes += count;
        }
        *cancel = None;
        ensure!(
            !require_files || tasks.files > 0,
            "Iceberg plan contains no file scan tasks"
        );
        Ok(bytes)
    }
}

#[derive(Default)]
struct Tasks {
    seen: HashSet<String>,
    pending: VecDeque<String>,
    size: usize,
    files: usize,
}

impl Tasks {
    fn add(&mut self, value: &Value) -> Result<()> {
        ensure!(value.is_object(), "invalid Iceberg scan tasks");
        let delete_files = array(value, "delete-files")?;
        for task in array(value, "file-scan-tasks")? {
            let data = &task["data-file"];
            ensure!(
                data["content"] == "data"
                    && data["file-path"]
                        .as_str()
                        .is_some_and(|path| !path.is_empty())
                    && data["record-count"].as_u64().is_some()
                    && data["file-size-in-bytes"].as_u64().is_some(),
                "invalid Iceberg data file in scan task"
            );
            for reference in array(task, "delete-file-references")? {
                ensure!(
                    reference
                        .as_u64()
                        .is_some_and(|index| index < delete_files.len() as u64),
                    "invalid Iceberg delete file reference in scan task"
                );
            }
            self.files += 1;
        }
        for task in array(value, "plan-tasks")? {
            let token = task.as_str().context("invalid Iceberg plan task token")?;
            self.size += token.len();
            ensure!(
                self.seen.len() < 1024 && self.size <= 16 * 1024 * 1024,
                "Iceberg scan plan exceeded continuation limit"
            );
            ensure!(
                self.seen.insert(token.to_owned()),
                "repeated Iceberg plan task token"
            );
            self.pending.push_back(token.to_owned());
        }
        Ok(())
    }
}

fn array<'a>(value: &'a Value, field: &str) -> Result<&'a [Value]> {
    match value.get(field) {
        None => Ok(&[]),
        Some(value) => value
            .as_array()
            .map(Vec::as_slice)
            .with_context(|| format!("invalid Iceberg {field}")),
    }
}
