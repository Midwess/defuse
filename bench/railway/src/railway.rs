use crate::report::{self, Event, Report};
use anyhow::{Context, Result, bail, ensure};
use hero::cancellation::{CancellationToken, FutureExtension};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::{collections::HashSet, path::PathBuf, time::Duration};
use url::Url;

const API: &str = "https://backboard.railway.com/graphql/v2";
const METRICS: &[&str] = &[
    "CPU_USAGE",
    "CPU_LIMIT",
    "MEMORY_USAGE_GB",
    "MEMORY_LIMIT_GB",
    "NETWORK_RX_GB",
    "NETWORK_TX_GB",
];

pub struct Railway {
    http: reqwest::Client,
    token: String,
    project: String,
    environment: String,
    service: String,
    deployment: String,
    pub endpoint: Url,
}

impl Railway {
    pub async fn discover(
        project: &str,
        environment: &str,
        service: &str,
        http: reqwest::Client,
    ) -> Result<Self> {
        let output = tokio::process::Command::new("railway")
            .args(["list", "--json"])
            .kill_on_drop(true)
            .output()
            .await
            .context("install Railway CLI and run railway login")?;
        ensure!(
            output.status.success(),
            "railway list failed; run railway login"
        );
        let projects: Value =
            serde_json::from_slice(&output.stdout).context("read Railway CLI projects")?;
        let projects: Vec<_> = projects
            .as_array()
            .context("invalid Railway project list")?
            .iter()
            .filter(|entry| entry["name"] == project || entry["id"] == project)
            .collect();
        ensure!(
            projects.len() == 1,
            "select one Railway project by name or ID"
        );
        let project = projects[0];
        let environment = edge_id(&project["environments"]["edges"], environment)?;
        let service = edge_id(&project["services"]["edges"], service)?;
        let mut target = Self {
            token: cli_token()?,
            project: id(project)?,
            environment,
            service,
            http,
            deployment: String::new(),
            endpoint: Url::parse("wss://example.invalid")?,
        };
        let state = target.state().await?;
        ensure!(
            state["latestDeployment"]["status"] == "SUCCESS",
            "Railway service has no successful latest deployment"
        );
        target.deployment = id(&state["latestDeployment"])?;
        let list = &state["domains"];
        let domains: Vec<_> = ["serviceDomains", "customDomains"]
            .into_iter()
            .flat_map(|key| list[key].as_array().into_iter().flatten())
            .filter_map(|entry| entry["domain"].as_str())
            .collect();
        let domain = match domains.as_slice() {
            [domain] => domain,
            [] => bail!("Railway service has no public domain"),
            _ => bail!(
                "Railway service has multiple domains; select a service with one unambiguous public endpoint"
            ),
        };
        target.endpoint = Url::parse(&format!("wss://{domain}"))?;
        Ok(target)
    }

    async fn query(&self, query: &str, variables: Value) -> Result<Value> {
        let result: Value = self
            .http
            .post(API)
            .bearer_auth(&self.token)
            .header("User-Agent", "railway-cli/defuse-benchmark")
            .json(&json!({"query":query, "variables":variables}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            result.get("errors").is_none(),
            "Railway rejected a telemetry query"
        );
        result
            .get("data")
            .cloned()
            .context("missing Railway response data")
    }

    async fn state(&self) -> Result<Value> {
        let value = self.query(
            "query($e:String!,$s:String!){serviceInstance(environmentId:$e,serviceId:$s){domains{serviceDomains{domain} customDomains{domain}} latestDeployment{id status}}}",
            json!({"e":self.environment,"s":self.service}),
        ).await?;
        Ok(value["serviceInstance"].clone())
    }

    pub async fn check(&self, report: &Report) -> Result<()> {
        report.record(Event::new("railway", "deployment", json!({
            "id":self.deployment,"project":self.project,"environment":self.environment,"service":self.service,
        })));
        let mut collected = Collected::default();
        self.sample(
            report,
            &mut collected,
            report::now().saturating_sub(900_000),
        )
        .await?;
        ensure!(
            collected.cpu && collected.memory,
            "Railway CPU or memory samples are unavailable"
        );
        Ok(())
    }

    pub async fn monitor(
        self,
        report: Report,
        stop: CancellationToken,
        idle_deadline: Arc<AtomicU64>,
    ) -> Result<()> {
        report.record(Event::new("railway", "deployment", json!({
            "id": self.deployment, "project": self.project, "environment": self.environment, "service": self.service,
        })));
        let started = report::now();
        let mut last = started.saturating_sub(60_000);
        let mut collected = Collected::default();
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            if tick.tick().with_cancel(&stop).await.is_err() {
                break;
            }
            match self
                .sample(&report, &mut collected, last)
                .with_cancel(&stop)
                .await
            {
                Ok(Ok(())) => last = report::now(),
                Ok(Err(error)) => {
                    collected.failed = true;
                    let mut row = Event::new(
                        "railway",
                        "telemetry-error",
                        json!({"error":report::safe_error(&error)}),
                    );
                    row.status = "failed";
                    report.record(row);
                }
                Err(_) => break,
            }
        }
        self.sample(&report, &mut collected, last).await?;
        let after = idle_deadline.load(Ordering::Acquire);
        let before = collected
            .memory_samples
            .iter()
            .rev()
            .find(|(at, _)| **at <= started);
        let peak = collected
            .memory_samples
            .iter()
            .filter(|(at, _)| **at >= started)
            .max_by(|a, b| a.1.total_cmp(b.1));
        let idle = collected
            .memory_samples
            .iter()
            .find(|(at, _)| after != 0 && **at >= after);
        report.record(Event::new(
            "railway",
            "memory-summary",
            json!({
                "baseline": before.map(|(at, gb)| json!({"utc_ms":at,"gb":gb})),
                "peak": peak.map(|(at, gb)| json!({"utc_ms":at,"gb":gb})),
                "after_idle": idle.map(|(at, gb)| json!({"utc_ms":at,"gb":gb})),
            }),
        ));
        ensure!(
            after == 0 || idle.is_some(),
            "Railway idle memory sample has not arrived"
        );
        let state = self.state().await?;
        ensure!(
            state["latestDeployment"]["id"] == self.deployment,
            "Railway deployment changed during load"
        );
        ensure!(
            !collected.failed && collected.memory && collected.cpu && collected.log_count > 0,
            "Railway coverage incomplete; inspect event.csv"
        );
        Ok(())
    }

    async fn logs(&self, from: u64, to: u64) -> Result<Vec<Value>> {
        let mut ranges = vec![(from, to)];
        let mut logs = Vec::new();
        while let Some((from, to)) = ranges.pop() {
            let response = self.query(
                "query($id:String!,$a:DateTime!,$b:DateTime!){deploymentLogs(deploymentId:$id,startDate:$a,endDate:$b,limit:1000){timestamp severity message}}",
                json!({"id":self.deployment,"a":iso(from),"b":iso(to)}),
            ).await?;
            let mut entries = response["deploymentLogs"]
                .as_array()
                .context("invalid Railway logs")?
                .to_vec();
            if entries.len() >= 1_000 {
                ensure!(
                    to - from > 1_000,
                    "Railway log rate exceeded collection capacity"
                );
                let middle = from + (to - from) / 2;
                ranges.push((middle, to));
                ranges.push((from, middle));
            } else {
                logs.append(&mut entries);
            }
        }
        Ok(logs)
    }

    async fn sample(&self, report: &Report, collected: &mut Collected, last: u64) -> Result<()> {
        let now = report::now();
        let since = now.saturating_sub(180_000);
        let (metrics, logs) = tokio::try_join!(
            self.query(
                "query($p:String!,$e:String!,$s:String!,$a:DateTime!,$m:[MetricMeasurement!]!){metrics(projectId:$p,environmentId:$e,serviceId:$s,startDate:$a,measurements:$m,sampleRateSeconds:30){measurement values{ts value}}}",
                json!({"p":self.project,"e":self.environment,"s":self.service,"a":iso(since),"m":METRICS}),
            ),
            self.logs(last.saturating_sub(30_000), now),
        )?;
        for series in metrics["metrics"]
            .as_array()
            .context("invalid Railway metrics")?
        {
            let metric = series["measurement"]
                .as_str()
                .context("missing metric identifier")?;
            for sample in series["values"].as_array().context("invalid samples")? {
                let ts = sample["ts"].as_u64().context("missing sample time")? * 1000;
                if !sample["value"].is_number()
                    || !collected.metrics.insert((metric.to_owned(), ts))
                {
                    continue;
                }
                collected.cpu |= metric == "CPU_USAGE";
                collected.memory |= metric == "MEMORY_USAGE_GB";
                if metric == "MEMORY_USAGE_GB" {
                    collected
                        .memory_samples
                        .insert(ts, sample["value"].as_f64().unwrap());
                }
                let mut row = Event::new(
                    "railway",
                    "resource",
                    json!({"metric":metric,"value":sample["value"]}),
                );
                row.at = ts;
                report.record(row);
            }
        }
        for entry in logs {
            let message = entry["message"].as_str().unwrap_or_default();
            let level = message
                .split_whitespace()
                .find_map(|field| field.strip_prefix("level="))
                .unwrap_or(entry["severity"].as_str().unwrap_or_default());
            if !matches!(level, "warn" | "warning" | "error" | "fatal")
                && !message.contains("event=\"broker.health\"")
                && !message.contains("event=\"broker.cleanup.")
                && !message.contains("event=\"broker.s3.job_traffic\"")
                && !message.contains("event=\"broker.cache.resize.")
                && !message.contains("event=\"broker.memory.trim\"")
                && !message.contains("target=\"defuse_broker::database::open\"")
                && !message.contains("msg=\"Listener ready")
                && !message.contains("msg=\"Slow broker request phase\"")
            {
                continue;
            }
            let timestamp = entry["timestamp"].as_str().unwrap_or_default();
            let key = (timestamp.to_owned(), message.to_owned());
            if !collected.logs.insert(key) {
                continue;
            }
            collected.log_count += 1;
            let message = message
                .split_whitespace()
                .map(|word| {
                    if word.contains("://")
                        || ["token=", "secret=", "password=", "authorization=", "X-Amz-"]
                            .iter()
                            .any(|fragment| {
                                word.to_ascii_lowercase()
                                    .contains(&fragment.to_ascii_lowercase())
                            })
                    {
                        "[redacted]"
                    } else {
                        word
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
            let mut row = Event::new(
                "railway",
                "broker-log",
                json!({
                    "timestamp":timestamp, "severity":entry["severity"], "message":message,
                }),
            );
            if let Ok(at) = chrono::DateTime::parse_from_rfc3339(timestamp) {
                row.at = at.timestamp_millis().max(0) as u64;
            }
            report.record(row);
        }
        let retention = iso(now.saturating_sub(180_000));
        collected.logs.retain(|(time, _)| time >= &retention);
        collected.metrics.retain(|(_, at)| *at >= since);
        Ok(())
    }
}

#[derive(Default)]
struct Collected {
    metrics: HashSet<(String, u64)>,
    logs: HashSet<(String, String)>,
    memory: bool,
    memory_samples: std::collections::BTreeMap<u64, f64>,
    cpu: bool,
    failed: bool,
    log_count: usize,
}

fn id(value: &Value) -> Result<String> {
    Ok(value["id"].as_str().context("missing Railway ID")?.into())
}

fn edge_id(edges: &Value, name: &str) -> Result<String> {
    let matches: Vec<_> = edges
        .as_array()
        .context("missing Railway project records")?
        .iter()
        .map(|entry| &entry["node"])
        .filter(|node| node["name"] == name || node["id"] == name)
        .collect();
    ensure!(
        matches.len() == 1,
        "select exactly one Railway resource matching {name}"
    );
    id(matches[0])
}

fn cli_token() -> Result<String> {
    if let Ok(token) = std::env::var("RAILWAY_API_TOKEN")
        && !token.is_empty()
    {
        return Ok(token);
    }
    let root = PathBuf::from(std::env::var_os("HOME").context("HOME is unavailable")?);
    let file = std::fs::read(root.join(".railway/config.json"))
        .context("Railway CLI auth is unavailable; run railway login or set RAILWAY_API_TOKEN")?;
    let config: Value =
        serde_json::from_slice(&file).context("read Railway CLI authentication config")?;
    Ok(config["user"]["token"]
        .as_str()
        .filter(|token| !token.is_empty())
        .context(
            "Railway CLI token is not stored in config; set RAILWAY_API_TOKEN for metrics and logs",
        )?
        .to_owned())
}

fn iso(millis: u64) -> String {
    chrono::DateTime::from_timestamp_millis(millis as i64)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
