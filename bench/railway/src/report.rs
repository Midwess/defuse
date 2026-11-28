use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone)]
pub struct Report(Arc<Output>);

struct Output {
    events: async_channel::Sender<Event>,
    dropped: AtomicU64,
}

impl Report {
    pub fn new(directory: Option<&Path>) -> io::Result<(Self, JoinHandle<io::Result<()>>)> {
        let writer: Box<dyn Write + Send> = if let Some(dir) = directory {
            fs::create_dir_all(dir)?;
            Box::new(File::create_new(dir.join("event.csv"))?)
        } else {
            Box::new(io::stdout())
        };
        let mut writer = BufWriter::new(writer);
        writeln!(
            writer,
            "utc_ms,source,event,clients,client,scenario,status,bytes,elapsed_us,mib_per_sec,details_json"
        )?;
        let (events, receiver) = async_channel::bounded(16_384);
        let directory = directory.map(Path::to_owned);
        let worker = std::thread::Builder::new()
            .name("benchmark report".into())
            .spawn(move || Self::write(writer, receiver, directory))?;
        let report = Self(Arc::new(Output {
            events,
            dropped: AtomicU64::new(0),
        }));
        Ok((report, worker))
    }

    pub fn record(&self, event: Event) {
        if self.0.events.try_send(event).is_err() {
            self.0.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn finish(&self, worker: JoinHandle<io::Result<()>>) -> io::Result<()> {
        let dropped = self.0.dropped.load(Ordering::Acquire);
        if dropped > 0 {
            let mut event = Event::new(
                "runner",
                "report-overflow",
                serde_json::json!({"dropped":dropped}),
            );
            event.status = "failed";
            let _ = self.0.events.send_blocking(event);
        }
        self.0.events.close();
        worker
            .join()
            .map_err(|_| io::Error::other("benchmark report worker panicked"))??;
        if dropped > 0 {
            return Err(io::Error::other(format!(
                "benchmark report lost {dropped} events"
            )));
        }
        Ok(())
    }

    fn write(
        mut writer: BufWriter<Box<dyn Write + Send>>,
        events: async_channel::Receiver<Event>,
        directory: Option<PathBuf>,
    ) -> io::Result<()> {
        let mut summary = directory.as_ref().map(|_| Summary::default());
        while let Ok(event) = events.recv_blocking() {
            let rate = if event.bytes > 0 && !event.elapsed.is_zero() {
                format!(
                    "{:.4}",
                    event.bytes as f64 / 1_048_576.0 / event.elapsed.as_secs_f64()
                )
            } else {
                String::new()
            };
            let details = event.details.to_string().replace('"', "\"\"");
            if let Some(summary) = &mut summary {
                summary.record(&event);
            }
            writeln!(
                writer,
                "{},{},{},{},{},{},{},{},{},{},\"{}\"",
                event.at,
                event.source,
                event.name,
                event.clients,
                event.client.map(|id| id.to_string()).unwrap_or_default(),
                event.scenario,
                event.status,
                event.bytes,
                event.elapsed.as_micros(),
                rate,
                details,
            )?;
        }
        writer.flush()?;
        if let (Some(dir), Some(summary)) = (directory, summary) {
            summary.write(File::create_new(dir.join("summarize.md"))?)?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Timings {
    samples: u64,
    micros: u64,
    buckets: BTreeMap<u64, u64>,
}

impl Timings {
    fn record(&mut self, elapsed: Duration) {
        let micros = elapsed.as_micros().max(1).min(u64::MAX as u128) as u64;
        let shift = micros.ilog2().saturating_sub(3);
        let width = 1 << shift;
        let upper = micros | (width - 1);
        self.samples += 1;
        self.micros = self.micros.saturating_add(micros);
        *self.buckets.entry(upper).or_default() += 1;
    }

    fn percentile(&self, percentile: u64) -> u64 {
        let rank = (self.samples * percentile).div_ceil(100);
        let mut seen = 0;
        for (&upper, &count) in &self.buckets {
            seen += count;
            if seen >= rank {
                return upper;
            }
        }
        0
    }
}

#[derive(Default)]
struct Summary {
    thresholds: BTreeMap<usize, (u64, u64, Duration)>,
    failures: BTreeMap<(String, String), usize>,
    rejections: BTreeMap<(usize, String, String), u64>,
    memory: Option<Value>,
    timings: BTreeMap<(usize, &'static str), BTreeMap<String, Timings>>,
}

impl Summary {
    fn record(&mut self, event: &Event) {
        match (event.source, event.name) {
            ("runner", "threshold-result") => {
                self.thresholds.insert(
                    event.clients,
                    (
                        event.details["passed"].as_u64().unwrap_or_default(),
                        event.details["failed"].as_u64().unwrap_or_default(),
                        event.elapsed,
                    ),
                );
            }
            ("railway", "memory-summary") => self.memory = Some(event.details.clone()),
            _ => {}
        }
        if event.clients > 0 && event.status == "ok" && !event.elapsed.is_zero() {
            let layer = match event.source {
                "broker-client" => "broker-client",
                "elastic" => "elastic",
                "s3-client" => "s3-client",
                "runner" if event.name == "scenario-payload-wait" => "runner",
                _ => "",
            };
            if !layer.is_empty() {
                let operations = self.timings.entry((event.clients, layer)).or_default();
                if let Some(timing) = operations.get_mut(event.name) {
                    timing.record(event.elapsed);
                } else {
                    let mut timing = Timings::default();
                    timing.record(event.elapsed);
                    operations.insert(event.name.to_owned(), timing);
                }
                if layer == "broker-client"
                    && event.name == "reply"
                    && let Some(operation) = event.details["operation"].as_str()
                {
                    if let Some(timing) = operations.get_mut(operation) {
                        timing.record(event.elapsed);
                    } else {
                        let mut timing = Timings::default();
                        timing.record(event.elapsed);
                        operations.insert(operation.to_owned(), timing);
                    }
                }
            }
        }
        if event.status == "failed" {
            *self
                .failures
                .entry((event.source.to_owned(), event.name.to_owned()))
                .or_default() += 1;
        }
        if event.source == "broker-client"
            && let Some(operation) = event.details["operation"].as_str()
            && let Some(code) = event.details["rejection"].as_str()
        {
            *self
                .rejections
                .entry((event.clients, operation.to_owned(), code.to_owned()))
                .or_default() += 1;
        }
    }

    fn write(&self, output: File) -> io::Result<()> {
        let mut out = BufWriter::new(output);
        writeln!(out, "# Broker benchmark\n")?;
        if !self.thresholds.is_empty() {
            writeln!(
                out,
                "| Clients | Passed | Failed | Seconds |\n| ---: | ---: | ---: | ---: |"
            )?;
            for (clients, (passed, failed, wall)) in &self.thresholds {
                writeln!(
                    out,
                    "| {clients} | {passed} | {failed} | {:.2} |",
                    wall.as_secs_f64()
                )?;
            }
            writeln!(out)?;
        }
        if let Some(memory) = &self.memory {
            writeln!(out, "## Railway memory\n")?;
            for (key, label) in [
                ("baseline", "Baseline"),
                ("peak", "Peak"),
                ("after_idle", "After idle"),
            ] {
                match memory[key]["gb"].as_f64() {
                    Some(gb) => writeln!(out, "- {label} {gb:.3} GB")?,
                    None => writeln!(out, "- {label} sample unavailable")?,
                }
            }
            writeln!(out)?;
        }
        if !self.timings.is_empty() {
            writeln!(out, "## Successful operation latency\n")?;
            writeln!(
                out,
                "Percentiles use the upper edge of a logarithmic latency bucket.\n"
            )?;
            writeln!(
                out,
                "| Clients | Layer | Operation | Samples | Mean ms | p50 ms | p95 ms | p99 ms |\n| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |"
            )?;
            for ((clients, layer), operations) in &self.timings {
                for (operation, timing) in operations {
                    writeln!(
                        out,
                        "| {clients} | {layer} | `{operation}` | {} | {:.3} | {:.3} | {:.3} | {:.3} |",
                        timing.samples,
                        timing.micros as f64 / timing.samples as f64 / 1_000.0,
                        timing.percentile(50) as f64 / 1_000.0,
                        timing.percentile(95) as f64 / 1_000.0,
                        timing.percentile(99) as f64 / 1_000.0,
                    )?;
                }
            }
            writeln!(out)?;
        }
        if !self.rejections.is_empty() {
            writeln!(out, "## Broker rejections\n")?;
            writeln!(
                out,
                "| Clients | Request | Code | Replies |\n| ---: | --- | --- | ---: |"
            )?;
            for ((clients, request, code), count) in &self.rejections {
                writeln!(out, "| {clients} | `{request}` | `{code}` | {count} |")?;
            }
            writeln!(out)?;
        }
        if !self.failures.is_empty() {
            writeln!(out, "## Failed events\n")?;
            for ((source, phase), count) in &self.failures {
                writeln!(out, "- {count} failures in {source}/`{phase}`")?;
            }
            writeln!(out)?;
        }
        writeln!(
            out,
            "See [event.csv](event.csv) for individual timings, errors, and resource samples."
        )?;
        out.flush()
    }
}

pub struct Event {
    pub at: u64,
    pub source: &'static str,
    pub name: &'static str,
    pub clients: usize,
    pub client: Option<usize>,
    pub scenario: usize,
    pub status: &'static str,
    pub bytes: u64,
    pub elapsed: Duration,
    pub details: Value,
}

impl Event {
    pub fn new(source: &'static str, name: &'static str, details: Value) -> Self {
        Self {
            at: now(),
            source,
            name,
            clients: 0,
            client: None,
            scenario: 0,
            status: "ok",
            bytes: 0,
            elapsed: Duration::ZERO,
            details,
        }
    }
}

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn safe_error(error: &dyn std::fmt::Display) -> String {
    error
        .to_string()
        .split_whitespace()
        .map(|word| {
            if word.contains("://") || word.contains("X-Amz-") {
                "[redacted]"
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}
