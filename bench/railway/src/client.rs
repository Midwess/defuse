//! One benchmark client: a real Elastic mount (`LocalRuntime`, the runtime `elastic-cli`
//! mounts with) that writes a tree, publishes it, rewrites part of it, publishes again,
//! and reads a peer's published tree back to check every byte. Contents are a function
//! of a seed and an offset, so any client can verify any other without storing them.

use crate::stats::Stats;
use anyhow::{Context, Result, anyhow, ensure};
use bytes::{Buf, Bytes};
use defuse_broker_protocol::metadata::{GraphQuery, GraphReply, Portion};
use defuse_elastic_native::{
    CacheConfig, LocalConfig, LocalRuntime,
    elastic::FileSystem,
    types::{
        ByteRange, InodeId,
        node::{Access, Permissions},
        session::Credentials,
    },
};
use futures_util::{StreamExt, stream};
use hero::cancellation::CancellationToken;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use url::Url;

const FILES_PER_FOLDER: u32 = 50;
const CHUNK: u64 = 1 << 20;
const LARGE: &str = "large.bin";

/// What every client of a run writes.
pub struct Plan {
    pub broker: Url,
    pub run: String,
    pub seed: u64,
    pub files: u32,
    pub small_max: u32,
    pub large: u64,
    pub concurrency: usize,
    pub memory_mib: u32,
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// The bytes of a file with this seed at `offset`, a multiple of 8.
fn fill(seed: u64, offset: u64, out: &mut [u8]) {
    for (i, word) in out.chunks_mut(8).enumerate() {
        let value = mix(seed ^ mix(offset / 8 + i as u64)).to_le_bytes();
        word.copy_from_slice(&value[..word.len()]);
    }
}

fn content(seed: u64, size: u64) -> Bytes {
    let mut bytes = vec![0; size as usize];
    fill(seed, 0, &mut bytes);
    Bytes::from(bytes)
}

/// A small file as it stands after the client's churn.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Small {
    folder: u32,
    name: String,
    seed: u64,
    size: u64,
}

#[derive(Clone)]
enum Churn {
    Keep,
    Rewrite(u64, u64),
    Rename(String),
    Unlink,
}

/// The tree one client writes, before and after its churn. Deterministic per client.
struct Model {
    top: String,
    folders: u32,
    first: Vec<Small>,
    churn: Vec<Churn>,
    added: Vec<Small>,
    large_seed: u64,
    rewrite_seed: u64,
    rewrite: (u64, u64),
}

impl Model {
    fn new(plan: &Plan, client: usize) -> Self {
        let folders = plan.files.div_ceil(FILES_PER_FOLDER).max(1);
        let base = mix(plan.seed ^ ((client as u64) << 32));
        let size = |seed: u64| {
            let span = u64::from(plan.small_max.saturating_sub(1024)).max(1);
            (1024 + mix(seed) % span) & !7
        };
        let first: Vec<Small> = (0..plan.files)
            .map(|i| {
                let seed = mix(base ^ u64::from(i));
                Small {
                    folder: i / FILES_PER_FOLDER,
                    name: format!("f{i}"),
                    seed,
                    size: size(seed),
                }
            })
            .collect();
        let churn = first
            .iter()
            .enumerate()
            .map(|(i, file)| match mix(file.seed ^ 0xc0ffee) % 10 {
                0 | 1 => {
                    let seed = mix(file.seed ^ 1);
                    Churn::Rewrite(seed, size(seed))
                }
                2 => Churn::Rename(format!("r{i}")),
                3 => Churn::Unlink,
                _ => Churn::Keep,
            })
            .collect();
        let added = (0..plan.files / 10)
            .map(|j| {
                let seed = mix(base ^ (1 << 31) ^ u64::from(j));
                Small {
                    folder: j % folders,
                    name: format!("n{j}"),
                    seed,
                    size: size(seed),
                }
            })
            .collect();
        let large_seed = mix(base ^ 0xb16);
        let start = (plan.large / 4) / CHUNK * CHUNK;
        Self {
            top: format!("bench-{}-c{client}", plan.run),
            folders,
            first,
            churn,
            added,
            large_seed,
            rewrite_seed: mix(large_seed),
            rewrite: (start, (4 * CHUNK).min(plan.large - start)),
        }
    }

    /// The small files after the churn.
    fn last(&self) -> Vec<Small> {
        let mut files: Vec<Small> = self
            .first
            .iter()
            .zip(&self.churn)
            .filter_map(|(file, churn)| match churn {
                Churn::Keep => Some(file.clone()),
                Churn::Rewrite(seed, size) => Some(Small {
                    seed: *seed,
                    size: *size,
                    ..file.clone()
                }),
                Churn::Rename(name) => Some(Small {
                    name: name.clone(),
                    ..file.clone()
                }),
                Churn::Unlink => None,
            })
            .chain(self.added.iter().cloned())
            .collect();
        files.sort();
        files
    }

    /// The large file's bytes at `offset` after the churn.
    fn large(&self, offset: u64, out: &mut [u8]) {
        let (start, length) = self.rewrite;
        let end = offset + out.len() as u64;
        fill(self.large_seed, offset, out);
        let (from, to) = (offset.max(start), end.min(start + length));
        if from < to {
            let range = (from - offset) as usize..(to - offset) as usize;
            fill(self.rewrite_seed, from, &mut out[range]);
        }
    }
}

fn err(error: impl std::fmt::Debug) -> anyhow::Error {
    anyhow!("{error:?}")
}

pub struct Client {
    pub index: usize,
    runtime: Arc<LocalRuntime>,
    stop: CancellationToken,
    background: Mutex<Option<tokio::task::JoinHandle<()>>>,
    model: Model,
    plan: Arc<Plan>,
    pub stats: Mutex<Stats>,
    pub written: std::sync::atomic::AtomicU64,
    pub read: std::sync::atomic::AtomicU64,
    pub mismatches: std::sync::atomic::AtomicU64,
    /// Both publications succeeded, so the published tree is the model's.
    pub completed: std::sync::atomic::AtomicBool,
}

impl Client {
    pub async fn connect(plan: Arc<Plan>, index: usize, token: &CancellationToken) -> Result<Self> {
        let config = LocalConfig {
            broker_url: plan.broker.clone(),
            cache: CacheConfig {
                dir: PathBuf::new(),
                memory_size_gb: f64::from(plan.memory_mib) / 1024.0,
                write_behind: Default::default(),
            },
            storage_io: Default::default(),
        };
        let credentials = Credentials {
            uid: 1000,
            gid: 1000,
            supplementary_groups: Default::default(),
        };
        let runtime = Arc::new(
            LocalRuntime::connect_cached_with_timeout(
                config,
                credentials,
                Duration::from_secs(30),
                token,
            )
            .await
            .map_err(err)?,
        );
        let stop = token.child_token();
        let background = tokio::spawn({
            let run = runtime.run(stop.clone());
            async move {
                let _ = run.await;
            }
        });
        Ok(Self {
            index,
            runtime,
            stop,
            background: Mutex::new(Some(background)),
            model: Model::new(&plan, index),
            plan,
            stats: Default::default(),
            written: Default::default(),
            read: Default::default(),
            mismatches: Default::default(),
            completed: Default::default(),
        })
    }

    fn fs(&self) -> &FileSystem {
        self.runtime.filesystem()
    }

    /// Runs `work` as operation `op`: its time on success, its error otherwise.
    async fn timed<T>(&self, op: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
        let started = Instant::now();
        let result = work.await;
        let mut stats = self.stats.lock().unwrap();
        match &result {
            Ok(_) => stats.record(op, started.elapsed()),
            Err(error) => stats.error(op, error),
        }
        result
    }

    async fn folder(
        &self,
        parent: InodeId,
        name: &str,
        token: &CancellationToken,
    ) -> Result<InodeId> {
        let node = self
            .fs()
            .mkdir(parent, name.as_bytes(), Permissions(0o755), token)
            .await
            .map_err(err)?;
        Ok(node.inode)
    }

    async fn put(&self, parent: InodeId, file: &Small, token: &CancellationToken) -> Result<()> {
        let fs = self.fs();
        let node = fs
            .create(parent, file.name.as_bytes(), Permissions(0o644), token)
            .await
            .map_err(err)?;
        let handle = fs
            .open_file(node.inode, Access::Write, token)
            .await
            .map_err(err)?;
        let written = fs
            .write(handle, 0, content(file.seed, file.size), token)
            .await;
        fs.close(handle).map_err(err)?;
        written.map_err(err)?;
        self.written
            .fetch_add(file.size, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    async fn lookup(
        &self,
        parent: InodeId,
        name: &str,
        token: &CancellationToken,
    ) -> Result<InodeId> {
        Ok(self
            .fs()
            .lookup(parent, name.as_bytes(), token)
            .await
            .map_err(err)?
            .inode)
    }

    async fn publish(&self, op: &str, token: &CancellationToken) -> Result<()> {
        self.timed(op, async {
            match self.runtime.commit(token).await {
                Ok(_) => Ok(()),
                // A conflict reports what failed by code, not the draft's ids.
                Err(defuse_elastic_native::Error::Conflict { report }) => {
                    let codes: BTreeSet<String> = report
                        .conflicts
                        .iter()
                        .map(|conflict| format!("{:?}", conflict.code))
                        .collect();
                    Err(anyhow!(
                        "Conflict: {} failed, {} published, codes {codes:?}",
                        report.failed_count,
                        report.completed_count
                    ))
                }
                Err(error) => {
                    // The draft may still be open on the broker: discard it, so a failed
                    // run leaves nothing for the recovery window to keep.
                    let cleanup = CancellationToken::timeout(Duration::from_secs(30));
                    if let Err(discard) = self.fs().discard(&cleanup).await {
                        eprintln!("Discarding the draft after a failed publish failed: {discard}");
                    }
                    Err(err(error))
                }
            }
        })
        .await
    }

    /// Writes the client's tree and publishes it.
    pub async fn build(&self, token: &CancellationToken) -> Result<()> {
        let model = &self.model;
        let top = self
            .timed("mkdir", self.folder(self.fs().root(), &model.top, token))
            .await?;
        let mut folders = Vec::new();
        for folder in 0..model.folders {
            folders.push(
                self.timed("mkdir", self.folder(top, &format!("d{folder}"), token))
                    .await?,
            );
        }
        let folders = &folders;
        stream::iter(model.first.clone())
            .map(|file: Small| async move {
                let folder = folders[file.folder as usize];
                self.timed("create+write", self.put(folder, &file, token))
                    .await
            })
            .buffer_unordered(self.plan.concurrency)
            .collect::<Vec<Result<()>>>()
            .await
            .into_iter()
            .collect::<Result<()>>()?;
        self.timed("large write", async {
            let fs = self.fs();
            let node = fs
                .create(top, LARGE.as_bytes(), Permissions(0o644), token)
                .await
                .map_err(err)?;
            let handle = fs
                .open_file(node.inode, Access::Write, token)
                .await
                .map_err(err)?;
            let mut offset = 0;
            while offset < self.plan.large {
                let length = CHUNK.min(self.plan.large - offset);
                let mut bytes = vec![0; length as usize];
                fill(model.large_seed, offset, &mut bytes);
                if let Err(error) = fs.write(handle, offset, Bytes::from(bytes), token).await {
                    let _ = fs.close(handle);
                    return Err(err(error));
                }
                offset += length;
            }
            fs.close(handle).map_err(err)?;
            self.written
                .fetch_add(self.plan.large, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        })
        .await?;
        self.publish("publish (first)", token).await
    }

    /// Rewrites, renames, unlinks and adds files, rewrites part of the large file, and
    /// publishes again. Any failed step fails the churn: the model holds only if all ran.
    pub async fn churn(&self, token: &CancellationToken) -> Result<()> {
        let model = &self.model;
        let top = self.lookup(self.fs().root(), &model.top, token).await?;
        let mut folders = Vec::new();
        for folder in 0..model.folders {
            folders.push(self.lookup(top, &format!("d{folder}"), token).await?);
        }
        let folders = &folders;
        stream::iter(model.first.clone().into_iter().zip(model.churn.clone()))
            .map(|(file, churn): (Small, Churn)| async move {
                let folder = folders[file.folder as usize];
                let fs = self.fs();
                match churn {
                    Churn::Keep => Ok(()),
                    Churn::Rewrite(seed, size) => {
                        self.timed("unlink", async {
                            fs.unlink(folder, file.name.as_bytes(), token)
                                .await
                                .map_err(err)
                        })
                        .await?;
                        let new = Small {
                            seed,
                            size,
                            ..file.clone()
                        };
                        self.timed("create+write", self.put(folder, &new, token))
                            .await
                    }
                    Churn::Rename(name) => {
                        self.timed("rename", async {
                            fs.rename(
                                (folder, file.name.as_bytes()),
                                (folder, name.as_bytes()),
                                token,
                            )
                            .await
                            .map_err(err)
                        })
                        .await
                    }
                    Churn::Unlink => {
                        self.timed("unlink", async {
                            fs.unlink(folder, file.name.as_bytes(), token)
                                .await
                                .map_err(err)
                        })
                        .await
                    }
                }
            })
            .buffer_unordered(self.plan.concurrency)
            .collect::<Vec<Result<()>>>()
            .await
            .into_iter()
            .collect::<Result<()>>()?;
        stream::iter(model.added.clone())
            .map(|file: Small| async move {
                let folder = folders[file.folder as usize];
                self.timed("create+write", self.put(folder, &file, token))
                    .await
            })
            .buffer_unordered(self.plan.concurrency)
            .collect::<Vec<Result<()>>>()
            .await
            .into_iter()
            .collect::<Result<()>>()?;
        self.timed("large rewrite", async {
            let fs = self.fs();
            let large = self.lookup(top, LARGE, token).await?;
            let handle = fs
                .open_file(large, Access::ReadWrite, token)
                .await
                .map_err(err)?;
            let (start, length) = model.rewrite;
            let mut bytes = vec![0; length as usize];
            fill(model.rewrite_seed, start, &mut bytes);
            let written = fs.write(handle, start, Bytes::from(bytes), token).await;
            fs.close(handle).map_err(err)?;
            written.map_err(err)?;
            self.written
                .fetch_add(length, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        })
        .await?;
        self.publish("publish (churn)", token).await
    }

    async fn read_all(
        &self,
        inode: InodeId,
        offset: u64,
        length: u64,
        token: &CancellationToken,
    ) -> Result<Vec<u8>> {
        let fs = self.fs();
        let handle = fs
            .open_file(inode, Access::Read, token)
            .await
            .map_err(err)?;
        let read = fs.read(handle, ByteRange { offset, length }, token).await;
        fs.close(handle).map_err(err)?;
        let mut chunks = read.map_err(err)?;
        let bytes = chunks.copy_to_bytes(chunks.remaining()).to_vec();
        self.read
            .fetch_add(bytes.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(bytes)
    }

    fn mismatch(&self, what: &str) {
        self.mismatches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.stats
            .lock()
            .unwrap()
            .error("verify", format!("mismatch in {what}"));
    }

    /// Reads `peer`'s published tree through this client and checks every name and byte.
    /// Returns the peer's folders for the read pressure.
    pub async fn verify(&self, peer: usize, token: &CancellationToken) -> Result<Vec<InodeId>> {
        let model = Model::new(&self.plan, peer);
        // The peer published before this client looks: a miss is the broker's, not a race.
        let top = self
            .timed(
                "lookup (fresh)",
                self.lookup(self.fs().root(), &model.top, token),
            )
            .await?;
        let mut found = vec![top];
        let large = self.lookup(top, LARGE, token).await?;
        let mut offset = 0;
        while offset < self.plan.large {
            let length = (4 * CHUNK).min(self.plan.large - offset);
            let bytes = self
                .timed(
                    "read large (4 MiB)",
                    self.read_all(large, offset, length, token),
                )
                .await?;
            let mut expected = vec![0; length as usize];
            model.large(offset, &mut expected);
            if bytes != expected {
                self.mismatch(&format!("{}/{LARGE} at {offset}", model.top));
            }
            offset += length;
        }
        let last = model.last();
        for folder in 0..model.folders {
            let name = format!("d{folder}");
            let inode = self.lookup(top, &name, token).await?;
            found.push(inode);
            let mut names = BTreeSet::new();
            let mut cursor = None;
            loop {
                let page = self
                    .timed("list (fresh)", async {
                        self.fs()
                            .list(inode, cursor.as_ref(), 256, token)
                            .await
                            .map_err(err)
                    })
                    .await?;
                names.extend(page.entries.into_iter().map(|(name, _)| name));
                match page.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            let files: Vec<Small> = last
                .iter()
                .filter(|file| file.folder == folder)
                .cloned()
                .collect();
            let expected: BTreeSet<Vec<u8>> =
                files.iter().map(|f| f.name.clone().into_bytes()).collect();
            if names != expected {
                self.mismatch(&format!("{}/{name} listing", model.top));
            }
            let checked = stream::iter(files.clone())
                .map(|file: Small| async move {
                    let inode = self.lookup(inode, &file.name, token).await?;
                    let bytes = self
                        .timed("read small", self.read_all(inode, 0, file.size, token))
                        .await?;
                    Ok::<_, anyhow::Error>((
                        bytes == content(file.seed, file.size).as_ref(),
                        file.name,
                    ))
                })
                .buffer_unordered(self.plan.concurrency)
                .collect::<Vec<_>>()
                .await;
            for result in checked {
                match result {
                    Ok((true, _)) => {}
                    Ok((false, file)) => self.mismatch(&format!("{}/{name}/{file}", model.top)),
                    Err(_) => {}
                }
            }
        }
        Ok(found)
    }

    /// Keeps `workers` folder listings in flight against the broker until `until`.
    pub async fn pressure(
        &self,
        folders: Arc<Vec<InodeId>>,
        workers: usize,
        until: Instant,
        stats: Arc<Mutex<Stats>>,
        token: &CancellationToken,
    ) -> Result<()> {
        ensure!(!folders.is_empty(), "no published folders to read");
        let broker = self.fs().broker().context("client has no broker")?;
        let tasks = (0..workers).map(|worker| {
            let (broker, folders, stats) = (broker.clone(), folders.clone(), stats.clone());
            let mut rng = StdRng::seed_from_u64(mix(self.index as u64 ^ (worker as u64) << 20));
            let token = token.clone();
            async move {
                while Instant::now() < until && !token.is_cancelled() {
                    let folder = folders[rng.random_range(0..folders.len())];
                    let portion = if rng.random_bool(0.5) {
                        Portion::Children {
                            folder,
                            after: 0,
                            depth: 1,
                        }
                    } else {
                        Portion::Node(folder)
                    };
                    let query = GraphQuery {
                        since: None,
                        held: None,
                        portions: vec![portion].into(),
                    };
                    let started = Instant::now();
                    let reply = broker.graph(query, &token).await;
                    let failed = {
                        let mut stats = stats.lock().unwrap();
                        match reply {
                            Ok(GraphReply::Graph(_)) => {
                                stats.record("graph", started.elapsed());
                                false
                            }
                            Ok(other) => {
                                stats.error("graph", format!("unexpected reply {other:?}"));
                                true
                            }
                            Err(error) => {
                                stats.error("graph", format!("{error:?}"));
                                true
                            }
                        }
                    };
                    // A failed request (a lost connection) waits before the next one.
                    if failed {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        });
        futures_util::future::join_all(tasks).await;
        Ok(())
    }

    /// Removes the client's tree and publishes the removal.
    pub async fn clean(&self, token: &CancellationToken) -> Result<()> {
        let model = &self.model;
        let fs = self.fs();
        let top = self.lookup(fs.root(), &model.top, token).await?;
        let last = model.last();
        for folder in 0..model.folders {
            let name = format!("d{folder}");
            let inode = self.lookup(top, &name, token).await?;
            let files: Vec<Small> = last
                .iter()
                .filter(|file| file.folder == folder)
                .cloned()
                .collect();
            stream::iter(files)
                .map(|file: Small| async move {
                    self.timed("unlink", async {
                        fs.unlink(inode, file.name.as_bytes(), token)
                            .await
                            .map_err(err)
                    })
                    .await
                })
                .buffer_unordered(self.plan.concurrency)
                .for_each(|_| async {})
                .await;
            self.timed("rmdir", async {
                fs.rmdir(top, name.as_bytes(), token).await.map_err(err)
            })
            .await?;
        }
        fs.unlink(top, LARGE.as_bytes(), token).await.map_err(err)?;
        fs.rmdir(fs.root(), model.top.as_bytes(), token)
            .await
            .map_err(err)?;
        self.publish("publish (removal)", token).await
    }

    pub async fn close(&self, token: &CancellationToken) {
        let _ = self.runtime.close(token).await;
        self.stop.cancel();
        let background = self.background.lock().unwrap().take();
        if let Some(background) = background {
            let _ = background.await;
        }
    }
}
