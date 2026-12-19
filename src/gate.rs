use crate::{read, report::ResultFile};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    io::Write,
    path::{Path, PathBuf},
};

#[derive(clap::Args)]
pub struct Args {
    #[arg(required = true)]
    results: Vec<PathBuf>,
    #[arg(long, default_value_t = 0)]
    max_failed: u64,
    #[arg(long, default_value_t = 0)]
    max_missed: u64,
    #[arg(long, default_value_t = 1)]
    min_successful: u64,
    #[arg(long)]
    max_retried: Option<u64>,
    #[arg(long)]
    max_p99_us: Option<u64>,
    #[arg(long)]
    junit: Option<PathBuf>,
}

fn xml(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_control() && !matches!(*c, '\u{fffe}' | '\u{ffff}'))
        .collect::<String>()
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

pub fn junit(path: &Path, name: &str, rows: &[Value]) -> Result<()> {
    let count = |status: &str| rows.iter().filter(|row| row["status"] == status).count();
    let mut output = tempfile::NamedTempFile::new_in(
        path.parent()
            .filter(|s| !s.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?;
    writeln!(
        output,
        "<testsuite name=\"{}\" tests=\"{}\" failures=\"{}\" skipped=\"{}\">",
        xml(name),
        rows.len(),
        count("fail"),
        count("unsupported") + count("denied") + count("disabled")
    )?;
    for row in rows {
        let case = row["case"].as_str().context("missing check name")?;
        write!(output, "<testcase name=\"{}\">", xml(case))?;
        match row["status"].as_str() {
            Some("fail") => write!(
                output,
                "<failure message=\"{}\"/>",
                xml(row["error"].as_str().unwrap_or("check failed"))
            )?,
            Some("unsupported" | "denied" | "disabled") => write!(
                output,
                "<skipped message=\"{}\"/>",
                xml(row["status"].as_str().unwrap())
            )?,
            Some("pass" | "supported") => {}
            _ => anyhow::bail!("unknown test status"),
        }
        writeln!(output, "</testcase>")?;
    }
    writeln!(output, "</testsuite>")?;
    output
        .persist_noclobber(path)
        .with_context(|| format!("write new JUnit report {}", path.display()))?;
    Ok(())
}

impl Args {
    fn check(&self, path: &Path) -> Result<()> {
        let r: ResultFile = read(path)?;
        let summary = r.summary()?;
        ensure!(
            !r.interrupted && r.cancelled == 0 && r.unaccounted()? == 0,
            "interrupted or incomplete result"
        );
        ensure!(
            r.failed > 0 || r.first_error.is_none(),
            "phase failed outside a request"
        );
        ensure!(
            r.successful >= self.min_successful,
            "successful {} below minimum {}",
            r.successful,
            self.min_successful
        );
        ensure!(
            r.failed <= self.max_failed,
            "failed {} above maximum {}",
            r.failed,
            self.max_failed
        );
        ensure!(
            r.missed <= self.max_missed,
            "missed {} above maximum {}",
            r.missed,
            self.max_missed
        );
        if let Some(max) = self.max_retried {
            ensure!(
                r.retried <= max,
                "retried {} above maximum {max}",
                r.retried
            );
        }
        if let Some(max) = self.max_p99_us {
            let measured = summary["p99_us"].as_u64().context("p99 unavailable")?;
            ensure!(measured <= max, "p99 {measured} us above maximum {max} us");
        }
        Ok(())
    }
}

pub fn run(args: Args) -> Result<()> {
    let mut rows = Vec::new();
    for (i, path) in args.results.iter().enumerate() {
        let name = crate::diagnostic::clean(format!(
            "{} {}",
            i + 1,
            path.file_name().unwrap_or_default().to_string_lossy()
        ));
        let row = match args.check(path) {
            Ok(()) => json!({"case":name,"status":"pass"}),
            Err(err) => {
                json!({"case":name,"status":"fail","error":crate::diagnostic::clean(err.to_string())})
            }
        };
        println!("{row}");
        rows.push(row);
    }
    if let Some(path) = args.junit {
        junit(&path, "s3anvil", &rows)?;
    }
    ensure!(
        rows.iter().all(|row| row["status"] == "pass"),
        "correctness gate failed"
    );
    Ok(())
}
