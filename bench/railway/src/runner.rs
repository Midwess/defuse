use crate::{
    http, ram,
    report::{self, Event, Report},
    scenario,
};
use anyhow::{Result, ensure};
use defuse_elastic::{
    CacheConfig, Elastic, ElasticConfig, Error,
    frame::FrameSlots,
    types::{ByteRange, node::Access, session::Credentials},
};
use futures_util::{StreamExt, stream};
use hero::cancellation::{CancellationToken, FutureExtension};
use serde_json::json;
use std::{
    num::NonZeroU8,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, task::JoinHandle};
use url::Url;

const MIB: usize = 1024 * 1024;
const CACHE_BYTES: usize = 32 * MIB;
const FIXTURE_DEADLINE: Duration = Duration::from_secs(1_800);

pub(crate) struct Runner {
    pub(crate) report: Report,
    pub(crate) endpoint: Url,
    pub(crate) http: reqwest::Client,
    pub(crate) budget: Arc<Semaphore>,
    pub(crate) payload: Semaphore,
    pub(crate) bytes: u64,
    pub(crate) chunk: usize,
    pub(crate) seed: u64,
    pub(crate) scenario_offset: Option<usize>,
    pub(crate) shards: usize,
    pub(crate) shard: usize,
    pub(crate) connection: std::sync::atomic::AtomicU64,
}

struct Session {
    fs: Elastic,
    slots: Arc<FrameSlots>,
    stop: CancellationToken,
    runtime: JoinHandle<Result<(), Error>>,
}

impl Session {
    async fn close(self) -> Result<()> {
        let deadline = CancellationToken::timeout(Duration::from_secs(45));
        let abort = if self.fs.active_draft().is_some() {
            self.fs.abort_draft(&deadline).await
        } else {
            Ok(())
        };
        let closed = self.fs.close(&deadline).await;
        self.stop.cancel();
        let mut runtime = self.runtime;
        let joined = (&mut runtime).with_cancel(&deadline).await;
        if joined.is_err() {
            runtime.abort();
        }
        abort?;
        closed?;
        joined???;
        Ok(())
    }
}

impl Runner {
    fn log<T>(
        &self,
        clients: usize,
        client: usize,
        index: usize,
        name: &'static str,
        bytes: u64,
        started: Instant,
        result: &Result<T>,
    ) {
        let mut row = Event::new(
            "elastic",
            name,
            json!({
                "error":result.as_ref().err().map(|error| report::safe_error(error))
            }),
        );
        row.clients = clients;
        row.client = Some(client);
        row.scenario = index;
        row.bytes = bytes;
        row.elapsed = started.elapsed();
        row.status = if result.is_ok() { "ok" } else { "failed" };
        self.report.record(row);
    }

    async fn connect(
        &self,
        clients: usize,
        id: usize,
        index: usize,
        token: &CancellationToken,
    ) -> Result<Session> {
        let connection = self
            .connection
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let trace = rand::random::<u64>();
        let mut endpoint = self.endpoint.clone();
        endpoint
            .query_pairs_mut()
            .append_pair("defuse_trace", &format!("{trace:016x}"));
        let http = Arc::new(http::Http {
            client: self.http.clone(),
            report: self.report.clone(),
            clients,
            id,
            scenario: index,
        });
        let local = Arc::new(ram::RamIo::new(self.budget.clone()));
        let slots =
            FrameSlots::open(local.clone(), "bench", CACHE_BYTES as u64, MIB, token).await?;
        let remote = Arc::new(defuse_elastic::remote::HttpObjectStorage::new(
            http.clone(),
            Duration::from_secs(30),
        ));
        let config = ElasticConfig {
            write_concurrency: NonZeroU8::MIN,
            read_ahead: false,
            storage_io: Default::default(),
            io_controller: Default::default(),
            broker_url: endpoint,
            cache: CacheConfig {
                dir: "ram".into(),
                disk_size_gb: CACHE_BYTES as f64 / 1_000_000_000.0,
                memory_size_gb: 0.001,
            },
        };
        let fs = Elastic::connect(
            config,
            http,
            Some(local),
            Some(remote),
            Some(slots.clone()),
            Credentials {
                uid: 0,
                gid: (self.seed as u32)
                    .wrapping_add(id as u32)
                    .wrapping_add((clients as u32) << 10),
                supplementary_groups: Vec::new().into(),
            },
            token,
        )
        .await?;
        let output = self.report.clone();
        fs.observe_rpc(move |timing| {
            let name = match timing.phase {
                defuse_elastic::RpcPhase::Dispatch => "dispatch",
                defuse_elastic::RpcPhase::Reply => "reply",
            };
            let mut row = Event::new("broker-client", name, json!({
                "operation_code": timing.operation, "operation": operation_name(timing.operation),
                "tag": timing.tag, "grouped": timing.grouped, "connection": connection,
                "trace": trace.to_string(),
                "rejection": timing.rejection.map(|code| format!("{code:?}")),
            }));
            row.clients = clients;
            row.client = Some(id);
            row.scenario = index;
            row.elapsed = timing.elapsed;
            if timing.rejection.is_some() {
                row.status = "rejected";
            }
            output.record(row);
        });
        let stop = CancellationToken::new();
        let runtime = tokio::spawn(fs.run(stop.clone()));
        Ok(Session {
            fs,
            slots,
            stop,
            runtime,
        })
    }

    async fn fixture(&self, count: usize, name: &str) -> Result<Vec<u64>> {
        let token = CancellationToken::timeout(FIXTURE_DEADLINE);
        let session = self.connect(count, usize::MAX, 0, &token).await?;
        let result = async {
            if self.shard > 0 {
                self.wait_for_marker(&session.fs, self.shard - 1, b"runner-fixture-ready", &token)
                    .await?;
            }
            let mut attempts = 0;
            let root = loop {
                scenario::begin(&session.fs, &token).await?;
                let node = session
                    .fs
                    .create_directory(0, name.as_bytes(), 0o700, scenario::operation().0, &token)
                    .await?;
                match scenario::publish(&session.fs, &token).await {
                    Ok(()) => break node.inode.0,
                    Err(error)
                        if attempts < 4
                            && matches!(
                                error.downcast_ref::<Error>(),
                                Some(Error::Conflict { .. })
                            ) =>
                    {
                        attempts += 1;
                        session.fs.abort_draft(&token).await?;
                    }
                    Err(error) => return Err(error.context("publishing the runner fixture root")),
                }
            };
            scenario::begin(&session.fs, &token).await?;
            let mut children = Vec::with_capacity(count);
            for id in 0..count {
                if id != 0 && id % 64 == 0 {
                    scenario::publish(&session.fs, &token)
                        .await
                        .map_err(|error| {
                            error.context(format!("publishing fixture children before index {id}"))
                        })?;
                    scenario::begin(&session.fs, &token).await?;
                }
                let node = session
                    .fs
                    .create_directory(
                        root,
                        format!("client-{id}").as_bytes(),
                        0o700,
                        scenario::operation().0,
                        &token,
                    )
                    .await?;
                children.push(node.inode.0);
            }
            if self.shards > 1 {
                session
                    .fs
                    .create_file(
                        root,
                        b"runner-fixture-ready",
                        0o600,
                        scenario::operation().0,
                        &token,
                    )
                    .await?;
            }
            scenario::publish(&session.fs, &token)
                .await
                .map_err(|error| error.context("publishing the completed runner fixture"))?;
            Ok(children)
        }
        .await;
        let closed = session.close().await;
        result.and_then(|children| closed.map(|()| children))
    }

    fn fixture_name(&self, shard: usize) -> String {
        let id = if self.shards == 1 {
            rand::random::<u64>()
        } else {
            self.seed.rotate_left(23) ^ (shard as u64)
        };
        format!("defuse-railway-{id:016x}")
    }

    async fn wait_for_shards(
        &self,
        count: usize,
        name: &str,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let token = cancellation.child_timeout(FIXTURE_DEADLINE);
        let session = self.connect(count, usize::MAX, 0, &token).await?;
        let result = async {
            let fs = &session.fs;
            let root = fs.lookup(0, name.as_bytes(), &token).await?.inode;
            scenario::begin(fs, &token).await?;
            fs.create_file(
                root.0,
                b"runner-ready",
                0o600,
                scenario::operation().0,
                &token,
            )
            .await?;
            scenario::publish(fs, &token).await?;
            for shard in (0..self.shards).filter(|&shard| shard != self.shard) {
                self.wait_for_marker(fs, shard, b"runner-ready", &token)
                    .await?;
            }
            Ok(())
        }
        .await;
        let closed = session.close().await;
        result.and(closed)
    }

    async fn wait_for_marker(
        &self,
        fs: &Elastic,
        shard: usize,
        marker: &[u8],
        token: &CancellationToken,
    ) -> Result<()> {
        let other = self.fixture_name(shard);
        loop {
            match fs.lookup(0, other.as_bytes(), token).await {
                Ok(root) => match fs.lookup(root.inode.0, marker, token).await {
                    Ok(_) => return Ok(()),
                    Err(error) if scenario::not_found(&error) => {}
                    Err(error) => return Err(error.into()),
                },
                Err(error) if scenario::not_found(&error) => {}
                Err(error) => return Err(error.into()),
            }
            let wait = token.child_timeout(Duration::from_millis(500));
            wait.cancelled().with_cancel(token).await?;
        }
    }

    pub(crate) async fn cleanup(&self, name: &str) -> Result<()> {
        let token = CancellationToken::timeout(FIXTURE_DEADLINE);
        let session = self.connect(0, usize::MAX, 0, &token).await?;
        let result = async {
            let root = match session.fs.lookup(0, name.as_bytes(), &token).await {
                Ok(root) => root.inode.0,
                Err(error) if scenario::not_found(&error) => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            // Capture bounded names before deleting. Publishing in batches keeps
            // reclamation independent of the number of clients in a threshold.
            let mut pending = vec![(0, name.as_bytes().to_vec(), root, true)];
            let mut order = Vec::new();
            while let Some((parent, entry, inode, directory)) = pending.pop() {
                order.push((parent, entry, directory));
                if !directory {
                    continue;
                }
                let mut after = 0;
                loop {
                    let page = session.fs.read_directory(inode, after, 128, &token).await?;
                    for (_, name, node) in page.iter(after) {
                        pending.push((
                            inode,
                            name.to_vec(),
                            node.inode.0,
                            node.attributes.mode.0 & 0o170000 == 0o040000,
                        ));
                    }
                    if !page.more {
                        break;
                    }
                    let Some(next) = page.next_cookie(after) else {
                        break;
                    };
                    ensure!(next > after, "fixture listing did not advance");
                    after = next;
                }
            }
            order.reverse();
            for entries in order.chunks(64) {
                scenario::begin(&session.fs, &token).await?;
                for (parent, name, directory) in entries {
                    if *directory {
                        session
                            .fs
                            .remove_directory(*parent, name, scenario::operation().0, &token)
                            .await?;
                    } else {
                        session
                            .fs
                            .unlink_file(*parent, name, scenario::operation().0, &token)
                            .await?;
                    }
                }
                scenario::publish(&session.fs, &token).await?;
            }
            match session.fs.lookup(0, name.as_bytes(), &token).await {
                Err(error) if scenario::not_found(&error) => Ok(()),
                Err(error) => Err(error.into()),
                Ok(_) => anyhow::bail!("fixture cleanup left its root visible"),
            }
        }
        .await;
        let closed = session.close().await;
        result.and(closed)
    }

    async fn user(
        &self,
        session: Session,
        count: usize,
        id: usize,
        index: usize,
        root: u64,
        token: &CancellationToken,
    ) -> Result<u64> {
        let ctx = scenario::Client {
            fs: &session.fs,
            payload: &self.payload,
            root,
            report: &self.report,
            clients: count,
            id,
            scenario: index,
            seed: self.seed ^ (count as u64).rotate_left(16) ^ index as u64,
        };
        let result = async {
            token
                .clone()
                .scope(scenario::execute(scenario::plan(index), &ctx))
                .await?;
            self.exercise_io_controller(&session, count, id, index, root, token)
                .await?;
            session.slots.evict_disposable(token).await?;
            self.write_bulk(&session, count, id, index, root, token)
                .await
        }
        .await;
        let closed = session.close().await;
        let inode = result.and_then(|inode| closed.map(|()| inode))?;
        self.read_bulk(count, id, index, inode, token).await?;
        Ok(self.bytes)
    }

    async fn exercise_io_controller(
        &self,
        session: &Session,
        clients: usize,
        id: usize,
        index: usize,
        root: u64,
        token: &CancellationToken,
    ) -> Result<()> {
        const FRAME: usize = 32 * 1024;
        const FRAMES: usize = 8;
        let _permit = self.payload.acquire().with_cancel(token).await??;
        let fs = &session.fs;
        scenario::begin(fs, token).await?;
        let node = fs
            .create_file(
                root,
                b"io-controller",
                0o600,
                scenario::operation().0,
                token,
            )
            .await?;
        let handle = fs
            .open_file(node.inode.0, Access::ReadWrite, token)
            .await?
            .handle;
        let writer = fs.writer()?;
        let seed = self.seed ^ (id as u64).rotate_left(36);
        let data = scenario::payload(seed, FRAME * FRAMES);
        let start = Instant::now();
        let result = async {
            let initial = scenario::payload(!seed, FRAME);
            let mut attempt = fs.operation_attempt(scenario::operation())?;
            writer
                .write(handle, 0, initial, &mut attempt, token)
                .await?;
            for offset in (0..data.len()).step_by(FRAME) {
                let mut attempt = fs.operation_attempt(scenario::operation())?;
                writer
                    .write(
                        handle,
                        offset as u64,
                        data.slice(offset..offset + FRAME),
                        &mut attempt,
                        token,
                    )
                    .await?;
            }
            Ok(())
        }
        .await;
        self.log(
            clients,
            id,
            index,
            "controller-write",
            (data.len() + FRAME) as u64,
            start,
            &result,
        );
        result?;

        let start = Instant::now();
        let result = async {
            while fs.flush_file(handle, token).await? == defuse_elastic::FlushStatus::Pending {}
            Ok(())
        }
        .await;
        self.log(
            clients,
            id,
            index,
            "controller-flush",
            data.len() as u64,
            start,
            &result,
        );
        result?;

        for phase in ["controller-sequential-read", "controller-repeat-read"] {
            let start = Instant::now();
            let result = async {
                for offset in (0..data.len()).step_by(FRAME) {
                    let range = ByteRange {
                        offset: offset as u64,
                        length: FRAME as u64,
                    };
                    let received = fs.read(handle, range, token).await?;
                    ensure!(
                        received.as_ref() == &data[offset..offset + FRAME],
                        "controller bytes differed at offset {offset}"
                    );
                }
                Ok(())
            }
            .await;
            self.log(clients, id, index, phase, data.len() as u64, start, &result);
            result?;
        }
        writer.close(token).await?;
        scenario::publish(fs, token).await?;
        fs.close_file(handle.0, token).await?;
        Ok(())
    }

    async fn write_bulk(
        &self,
        session: &Session,
        count: usize,
        id: usize,
        index: usize,
        root: u64,
        token: &CancellationToken,
    ) -> Result<u64> {
        let fs = &session.fs;
        scenario::begin(fs, token).await?;
        let node = fs
            .create_file(root, b"bulk", 0o600, scenario::operation().0, token)
            .await?;
        let handle = fs
            .open_file(node.inode.0, Access::ReadWrite, token)
            .await?
            .handle;
        let mut offset = 0;
        while offset < self.bytes {
            let _permit = self.payload.acquire().with_cancel(token).await??;
            let n = (self.bytes - offset).min(self.chunk as u64);
            let start = Instant::now();
            let step = CancellationToken::timeout(Duration::from_secs(90));
            let mut attempt = fs.operation_attempt(scenario::operation())?;
            let result = async {
                scenario::begin(fs, &step).await?;
                let seed = self.seed
                    ^ (count as u64).rotate_left(20)
                    ^ (id as u64).rotate_left(36)
                    ^ offset;
                let generate = Instant::now();
                let bytes = scenario::payload(seed, n as usize);
                self.log(count, id, index, "generate-payload", n, generate, &Ok(()));
                let write =
                    scenario::write_attempt(fs, handle, offset, bytes.clone(), &mut attempt, &step)
                        .await;
                if !step.is_cancelled()
                    && write.as_ref().is_err_and(|error| {
                        matches!(
                            error.downcast_ref::<Error>(),
                            Some(Error::Cancelled(_) | Error::Disconnected)
                        )
                    })
                {
                    self.log(count, id, index, "bulk-write-interrupted", n, start, &write);
                    let retry = Instant::now();
                    let write = scenario::write_attempt(
                        fs,
                        handle,
                        offset,
                        bytes.clone(),
                        &mut attempt,
                        &step,
                    )
                    .await;
                    self.log(count, id, index, "bulk-retry-write", n, retry, &write);
                    write?;
                } else {
                    write?;
                }
                Ok(bytes)
            }
            .with_cancel(token)
            .await?;
            self.log(count, id, index, "bulk-write", n, start, &result);
            let bytes = result?;
            let start = Instant::now();
            let result = async {
                let mut result = scenario::flush(fs, &step).await;
                if matches!(
                    result
                        .as_ref()
                        .err()
                        .and_then(|error| error.downcast_ref::<Error>()),
                    Some(Error::Rejected {
                        code: defuse_elastic::types::ErrorCode::StaleWrite
                    })
                ) {
                    let retry = Instant::now();
                    let replay =
                        scenario::write_attempt(fs, handle, offset, bytes, &mut attempt, &step)
                            .await;
                    self.log(count, id, index, "bulk-replay-write", n, retry, &replay);
                    replay?;
                    result = scenario::flush(fs, &step).await;
                }
                result
            }
            .with_cancel(token)
            .await?;
            self.log(count, id, index, "bulk-flush", n, start, &result);
            result?;
            let start = Instant::now();
            let result = scenario::publish(fs, &step).with_cancel(token).await?;
            self.log(count, id, index, "bulk-publish", n, start, &result);
            result?;
            session.slots.evict_disposable(token).await?;
            offset += n;
            if offset == self.bytes || (offset / self.chunk as u64).is_multiple_of(16) {
                let start = Instant::now();
                let result = async {
                    let published = fs.get_handle_attributes(handle.0, token).await?.size;
                    ensure!(
                        published == offset,
                        "published file size is {published}, expected {offset}"
                    );
                    Ok(())
                }
                .await;
                self.log(
                    count,
                    id,
                    index,
                    "bulk-verify-publication",
                    0,
                    start,
                    &result,
                );
                result?;
            }
        }
        fs.close_file(handle.0, token).await?;
        Ok(node.inode.0)
    }

    async fn read_bulk(
        &self,
        count: usize,
        id: usize,
        index: usize,
        inode: u64,
        token: &CancellationToken,
    ) -> Result<()> {
        let connected_at = Instant::now();
        let connected = self.connect(count, id, index, token).await;
        self.log(
            count,
            id,
            index,
            "cold-read-connect",
            0,
            connected_at,
            &connected
                .as_ref()
                .map(|_| ())
                .map_err(|error| anyhow::anyhow!("{}", report::safe_error(error))),
        );
        let session = connected?;
        let result = async {
            let opened_at = Instant::now();
            let opened = session.fs.open_file(inode, Access::Read, token).await;
            self.log(
                count,
                id,
                index,
                "cold-read-open",
                0,
                opened_at,
                &opened
                    .as_ref()
                    .map(|_| ())
                    .map_err(|error| anyhow::anyhow!("{}", report::safe_error(error))),
            );
            let h = opened?.handle;
            let mut offset = 0;
            while offset < self.bytes {
                let _permit = self.payload.acquire().with_cancel(token).await??;
                let length = (self.bytes - offset).min(self.chunk as u64);
                let start = Instant::now();
                let data = session
                    .fs
                    .read(h, ByteRange { offset, length }, token)
                    .await;
                self.log(
                    count,
                    id,
                    index,
                    "bulk-cold-read",
                    length,
                    start,
                    &data
                        .as_ref()
                        .map(|_| ())
                        .map_err(|e| anyhow::anyhow!("{}", report::safe_error(e))),
                );
                let data = data?;
                let start = Instant::now();
                let seed = self.seed
                    ^ (count as u64).rotate_left(20)
                    ^ (id as u64).rotate_left(36)
                    ^ offset;
                let result = if data == scenario::payload(seed, length as usize) {
                    Ok(())
                } else {
                    Err(anyhow::anyhow!("bulk bytes differed at offset {offset}"))
                };
                self.log(count, id, index, "bulk-verify", length, start, &result);
                result?;
                session.slots.evict_disposable(token).await?;
                offset += length;
            }
            session.fs.close_file(h.0, token).await?;
            Ok(())
        }
        .await;
        let closed = session.close().await;
        result.and(closed)
    }

    pub(crate) async fn threshold(&self, count: usize, token: &CancellationToken) -> Result<()> {
        let first = (count * self.shard) / self.shards;
        let local = (count * (self.shard + 1)) / self.shards - first;
        let name = self.fixture_name(self.shard);
        eprintln!(
            "Starting {local} of {count} clients on runner {} with {} bytes each in {name}",
            self.shard, self.bytes
        );
        let mut start = Event::new(
            "runner",
            "threshold-start",
            json!({
                "fixture":name, "bytes_per_client":self.bytes, "chunk_bytes":self.chunk,
                "shard":self.shard, "shards":self.shards, "local_clients":local,
            }),
        );
        start.clients = count;
        self.report.record(start);
        let start = Instant::now();
        let result = async {
            let roots = self.fixture(local, &name).await?;
            let conns = stream::iter((first..).zip(roots))
                .map(|(id, root)| async move {
                    let index = (id + self.scenario_offset.unwrap_or(count.saturating_sub(10)))
                        % scenario::COUNT;
                    let start = Instant::now();
                    let session = self.connect(count, id, index, token).await;
                    self.log(
                        count,
                        id,
                        index,
                        "connect",
                        0,
                        start,
                        &session
                            .as_ref()
                            .map(|_| ())
                            .map_err(|e| anyhow::anyhow!("{}", report::safe_error(e))),
                    );
                    (id, root, index, session)
                })
                .buffer_unordered(64)
                .collect::<Vec<_>>()
                .await;
            let ready = conns.iter().filter(|(_, _, _, s)| s.is_ok()).count();
            let mut connected = Event::new(
                "runner",
                "clients-ready",
                json!({"ready":ready,"expected":local,"shard":self.shard}),
            );
            connected.clients = count;
            self.report.record(connected);
            if self.shards > 1 {
                self.wait_for_shards(count, &name, token).await?;
            }
            let mut load = Event::new("runner", "load-start", json!({"shard":self.shard}));
            load.clients = count;
            self.report.record(load);
            let users = stream::iter(conns)
                .map(|(id, root, index, session)| async move {
                    let start = Instant::now();
                    let result = futures_util::future::ready(session).await;
                    let result = match result {
                        Ok(session) => self.user(session, count, id, index, root, token).await,
                        Err(error) => Err(error),
                    };
                    self.log(
                        count,
                        id,
                        index,
                        "client-complete",
                        result.as_ref().copied().unwrap_or_default(),
                        start,
                        &result
                            .as_ref()
                            .map(|_| ())
                            .map_err(|e| anyhow::anyhow!("{}", report::safe_error(e))),
                    );
                    result
                })
                .buffer_unordered(local)
                .collect::<Vec<_>>()
                .await;
            let passed = users.iter().filter(|result| result.is_ok()).count();
            let mut summary = Event::new(
                "runner",
                "threshold-result",
                json!({"passed":passed,"failed":local-passed,"shard":self.shard}),
            );
            summary.clients = count;
            summary.bytes = users.iter().filter_map(|v| v.as_ref().ok()).sum();
            summary.elapsed = start.elapsed();
            summary.status = if passed == local { "ok" } else { "failed" };
            self.report.record(summary);
            eprintln!(
                "Finished threshold {count}: {passed}/{local} clients on this runner in {:.2}s",
                start.elapsed().as_secs_f64()
            );
            ensure!(
                passed == local,
                "{passed}/{local} clients completed on this runner"
            );
            Ok(())
        }
        .await;
        let mut retained = Event::new("runner", "fixture-retained", json!({"fixture":name}));
        retained.clients = count;
        self.report.record(retained);
        result
    }
}

fn operation_name(code: u8) -> &'static str {
    static OPERATIONS: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
    let operations = OPERATIONS.get_or_init(|| {
        let source = include_str!("../../../crates/broker-protocol/src/request.rs");
        let input = source
            .split_once("requests! { 'a, value;")
            .map(|(_, text)| text)
            .unwrap_or_default();
        input
            .lines()
            .take_while(|line| *line != "}")
            .filter_map(|line| {
                let name = line.strip_prefix("    ")?.split(['(', ',']).next()?;
                name.as_bytes()
                    .first()?
                    .is_ascii_uppercase()
                    .then_some(name)
            })
            .collect()
    });
    operations.get(code as usize).copied().unwrap_or("unknown")
}
