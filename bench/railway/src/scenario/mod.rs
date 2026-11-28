mod catalog;

use crate::report::{self, Event, Report};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use defuse_elastic::{
    DeviceOperationAttempt, DeviceRange, Elastic, Error,
    types::{
        ByteRange, FileHandleId, Mutation, OperationId,
        content::{Fallocate, FallocateMode, Resize},
        draft::{CommitDraft, CommitStatus},
        locks,
        node::{Access, Node, SetAttributes},
        request,
    },
};
use hero::cancellation::{CancellationToken, FutureExtension};
use serde_json::json;
use std::{collections::HashMap, time::Instant};

pub const COUNT: usize = catalog::COUNT;
pub fn plan(index: usize) -> Vec<Events> {
    catalog::plan(index)
}

#[derive(Debug)]
pub enum Events {
    UserCreateDirectory(&'static str),
    UserCreateFile(&'static str),
    UserCreateOpen(&'static str),
    UserAttributes(&'static str),
    UserDevice(&'static str),
    UserWrite {
        path: &'static str,
        offset: u64,
        bytes: usize,
    },
    UserRead {
        path: &'static str,
        offset: u64,
        bytes: usize,
    },
    UserLookup(&'static str),
    UserList(&'static str),
    UserRename {
        from: &'static str,
        to: &'static str,
    },
    UserDeleteFile(&'static str),
    UserDeleteDirectory(&'static str),
    UserResize {
        path: &'static str,
        size: u64,
    },
    UserSymlink {
        path: &'static str,
        target: &'static str,
    },
    UserReadLink(&'static str),
    UserLink {
        from: &'static str,
        to: &'static str,
    },
    UserFlush,
    UserPublish,
    UserAbort,
    UserReconnect,
    UserStat(&'static str),
    UserSync(&'static str),
    UserLock(&'static str),
    UserUnlock(&'static str),
    UserHeartbeat,
    UserZero {
        path: &'static str,
        offset: u64,
        bytes: usize,
    },
    UserPunch {
        path: &'static str,
        offset: u64,
        bytes: usize,
    },
    UserAllocate {
        path: &'static str,
        offset: u64,
        bytes: usize,
    },
}

impl Events {
    fn name(&self) -> &'static str {
        match self {
            Self::UserCreateDirectory(_) => "create-directory",
            Self::UserCreateFile(_) => "create-file",
            Self::UserCreateOpen(_) => "create-open",
            Self::UserAttributes(_) => "attributes",
            Self::UserDevice(_) => "device-ranges",
            Self::UserWrite { .. } => "write",
            Self::UserRead { .. } => "read",
            Self::UserLookup(_) => "lookup",
            Self::UserList(_) => "list",
            Self::UserRename { .. } => "rename",
            Self::UserDeleteFile(_) => "unlink",
            Self::UserDeleteDirectory(_) => "remove-directory",
            Self::UserResize { .. } => "resize",
            Self::UserSymlink { .. } => "symlink",
            Self::UserReadLink(_) => "read-link",
            Self::UserLink { .. } => "link",
            Self::UserFlush => "flush",
            Self::UserPublish => "publish",
            Self::UserAbort => "abort",
            Self::UserReconnect => "reconnect",
            Self::UserStat(_) => "stat",
            Self::UserSync(_) => "sync",
            Self::UserLock(_) => "lock",
            Self::UserUnlock(_) => "unlock",
            Self::UserHeartbeat => "heartbeat",
            Self::UserZero { .. } => "zero",
            Self::UserPunch { .. } => "punch",
            Self::UserAllocate { .. } => "allocate",
        }
    }
}

pub struct Client<'a> {
    pub fs: &'a Elastic,
    pub payload: &'a tokio::sync::Semaphore,
    pub root: u64,
    pub report: &'a Report,
    pub clients: usize,
    pub id: usize,
    pub scenario: usize,
    pub seed: u64,
}

pub fn operation() -> OperationId {
    OperationId(rand::random())
}

pub async fn begin(fs: &Elastic, token: &CancellationToken) -> Result<()> {
    if fs.active_draft().is_none() {
        fs.begin_draft(None, token).await?;
    }
    Ok(())
}

pub(super) async fn flush(fs: &Elastic, token: &CancellationToken) -> Result<()> {
    while fs.flush(token).await? == defuse_elastic::FlushStatus::Pending {}
    Ok(())
}

pub async fn publish(fs: &Elastic, token: &CancellationToken) -> Result<()> {
    if let Some(draft) = fs.active_draft() {
        let attempt = operation();
        let result = fs
            .commit(
                CommitDraft {
                    draft: draft.clone(),
                    attempt,
                    retry: false,
                },
                token,
            )
            .await;
        if let Err(Error::Conflict { report }) = &result {
            let conflict = report
                .conflicts
                .first()
                .map(|item| (item.inode.0, item.code));
            let details = format!(
                "publication conflicted on {} operations; first inode and code: {conflict:?}",
                report.failed_count
            );
            return result
                .map(|_| ())
                .map_err(|error| anyhow::Error::new(error).context(details));
        }
        result?;
        let status = fs
            .commit_status(
                CommitStatus {
                    draft,
                    attempt,
                    after: 0,
                },
                token,
            )
            .await?;
        ensure!(
            status.terminal && status.failed_count == 0,
            "publication receipt did not confirm success"
        );
    }
    Ok(())
}

async fn parent<'a>(
    fs: &Elastic,
    mut root: u64,
    path: &'a str,
    token: &CancellationToken,
) -> Result<(u64, &'a [u8])> {
    let mut parts = path.split('/').peekable();
    while let Some(component) = parts.next() {
        ensure!(
            !component.is_empty() && component != "." && component != "..",
            "invalid fixture-relative path"
        );
        if parts.peek().is_none() {
            return Ok((root, component.as_bytes()));
        }
        root = fs.lookup(root, component.as_bytes(), token).await?.inode.0;
    }
    anyhow::bail!("empty fixture path");
}

async fn node(fs: &Elastic, root: u64, path: &str, token: &CancellationToken) -> Result<Node> {
    let (parent, name) = parent(fs, root, path, token).await?;
    Ok(fs.lookup(parent, name, token).await?)
}

async fn handle(
    fs: &Elastic,
    root: u64,
    path: &str,
    access: Access,
    token: &CancellationToken,
) -> Result<FileHandleId> {
    Ok(fs
        .open_file(node(fs, root, path, token).await?.inode.0, access, token)
        .await?
        .handle)
}

fn mutation<T>(operation_body: T) -> Mutation<T> {
    Mutation {
        id: operation(),
        attempt: Default::default(),
        operation: operation_body,
    }
}

pub fn payload(seed: u64, bytes: usize) -> Bytes {
    let mut state = seed | 1;
    let mut data = vec![0; bytes];
    for chunk in data.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    data.into()
}

pub async fn write(
    fs: &Elastic,
    h: FileHandleId,
    offset: u64,
    data: Bytes,
    token: &CancellationToken,
) -> Result<()> {
    let mut attempt = fs.operation_attempt(operation())?;
    write_attempt(fs, h, offset, data, &mut attempt, token).await
}

pub(super) async fn write_attempt(
    fs: &Elastic,
    h: FileHandleId,
    offset: u64,
    data: Bytes,
    attempt: &mut defuse_elastic::OperationAttempt,
    token: &CancellationToken,
) -> Result<()> {
    let writer = fs.writer()?;
    writer.write(h, offset, data, attempt, token).await?;
    writer.close(token).await?;
    Ok(())
}

pub async fn execute(events: Vec<Events>, client: &Client<'_>) -> Result<()> {
    let token = CancellationToken::current()?;
    let mut locks = HashMap::new();
    let mut payload = None;
    for (step, event) in events.into_iter().enumerate() {
        if payload.is_none() && matches!(event, Events::UserWrite { .. } | Events::UserRead { .. })
        {
            let started = Instant::now();
            payload = Some(client.payload.acquire().with_cancel(&token).await??);
            let mut queued = Event::new("runner", "scenario-payload-wait", json!({"step":step}));
            queued.clients = client.clients;
            queued.client = Some(client.id);
            queued.scenario = client.scenario;
            queued.elapsed = started.elapsed();
            client.report.record(queued);
        }
        let start = Instant::now();
        let at = report::now();
        let deadline = token.child_timeout(std::time::Duration::from_secs(90));
        let result = deadline
            .clone()
            .scope(execute_event(&event, client, step, &mut locks, &deadline))
            .await;
        let mut row = Event::new(
            "elastic",
            event.name(),
            json!({
                "step": step, "workflow": catalog::name(client.scenario), "event": format!("{event:?}"),
                "error": result.as_ref().err().map(|error| report::safe_error(error)),
            }),
        );
        row.at = at;
        row.clients = client.clients;
        row.client = Some(client.id);
        row.scenario = client.scenario;
        row.elapsed = start.elapsed();
        row.bytes = result.as_ref().copied().unwrap_or_default();
        row.status = if result.is_ok() { "ok" } else { "failed" };
        client.report.record(row);
        result.with_context(|| {
            format!(
                "scenario {} step {} {}",
                client.scenario,
                step,
                event.name()
            )
        })?;
    }
    let deadline = token.child_timeout(std::time::Duration::from_secs(90));
    publish(client.fs, &deadline).await
}

async fn execute_event(
    event: &Events,
    client: &Client<'_>,
    step: usize,
    held: &mut HashMap<&'static str, FileHandleId>,
    token: &CancellationToken,
) -> Result<u64> {
    use Events::*;
    let fs = client.fs;
    let root = client.root;
    match event {
        UserCreateDirectory(path)
        | UserCreateFile(path)
        | UserDeleteFile(path)
        | UserDeleteDirectory(path) => {
            begin(fs, token).await?;
            let (parent, name) = parent(fs, root, path, token).await?;
            match event {
                UserCreateDirectory(_) => {
                    fs.create_directory(parent, name, 0o700, operation().0, token)
                        .await?;
                }
                UserCreateFile(_) => {
                    fs.create_file(parent, name, 0o600, operation().0, token)
                        .await?;
                }
                UserDeleteFile(_) => fs.unlink_file(parent, name, operation().0, token).await?,
                _ => {
                    fs.remove_directory(parent, name, operation().0, token)
                        .await?
                }
            }
        }
        UserCreateOpen(path) => {
            begin(fs, token).await?;
            let (parent, name) = parent(fs, root, path, token).await?;
            let opened = fs
                .create_open_file(parent, name, 0o600, Access::ReadWrite, operation().0, token)
                .await?;
            fs.close_file(opened.handle.0, token).await?;
        }
        UserAttributes(path) => {
            begin(fs, token).await?;
            let inode = node(fs, root, path, token).await?.inode;
            fs.set_attributes(
                inode.0,
                SetAttributes {
                    modified: defuse_elastic::types::node::SetTime::Now,
                    ..Default::default()
                },
                operation().0,
                token,
            )
            .await?;
        }
        UserDevice(path) => {
            begin(fs, token).await?;
            let h = handle(fs, root, path, Access::ReadWrite, token).await?;
            let size = fs.get_handle_attributes(h.0, token).await?.size;
            let request = || DeviceRange {
                offset: 0,
                length: 16,
                device_size: size,
                fua: false,
            };
            fs.trim_device(h, mutation(request()), token).await?;
            fs.write_zeroes_device(h, mutation(request()), token)
                .await?;
            let mut attempt = DeviceOperationAttempt::new(operation(), request());
            fs.write_zeroes_device_attempt(h, &mut attempt, token)
                .await?;
            fs.resize_handle(
                h,
                mutation(Resize {
                    size,
                    attributes: SetAttributes::default(),
                }),
                token,
            )
            .await?;
            fs.close_file(h.0, token).await?;
        }
        UserWrite {
            path,
            offset,
            bytes,
        } => {
            begin(fs, token).await?;
            let h = handle(fs, root, path, Access::ReadWrite, token).await?;
            let pattern = payload(
                client.seed
                    ^ ((client.id as u64) << 32)
                    ^ (step as u64).wrapping_mul(0x9e3779b97f4a7c15),
                *bytes,
            );
            write(fs, h, *offset, pattern, token).await?;
            fs.close_file(h.0, token).await?;
            return Ok(*bytes as u64);
        }
        UserRead {
            path,
            offset,
            bytes,
        } => {
            let h = handle(fs, root, path, Access::Read, token).await?;
            let data = fs
                .read(
                    h,
                    ByteRange {
                        offset: *offset,
                        length: *bytes as u64,
                    },
                    token,
                )
                .await?;
            fs.close_file(h.0, token).await?;
            ensure!(
                data.len() == *bytes,
                "scenario read returned {} of {bytes} requested bytes",
                data.len()
            );
            return Ok(data.len() as u64);
        }
        UserLookup(path) => {
            node(fs, root, path, token).await?;
        }
        UserList(path) => {
            let inode = if path.is_empty() {
                root
            } else {
                node(fs, root, path, token).await?.inode.0
            };
            fs.read_directory(inode, 0, 32, token).await?;
            let h = fs.open_directory(inode, Access::Read, token).await?.handle;
            fs.read_directory_handle(h.0, 0, 32, token).await?;
            fs.close_file(h.0, token).await?;
        }
        UserRename { from, to } => {
            begin(fs, token).await?;
            let (source, name) = parent(fs, root, from, token).await?;
            let (target, new_name) = parent(fs, root, to, token).await?;
            let expected = fs.lookup(source, name, token).await?.inode;
            fs.rename_if_source(
                (source, name),
                expected,
                (target, new_name),
                operation().0,
                token,
            )
            .await?;
        }
        UserResize { path, size } => {
            begin(fs, token).await?;
            let inode = node(fs, root, path, token).await?.inode;
            fs.resize_file(
                inode,
                mutation(Resize {
                    size: *size,
                    attributes: SetAttributes::default(),
                }),
                token,
            )
            .await?;
        }
        UserSymlink { path, target } => {
            begin(fs, token).await?;
            let (parent, name) = parent(fs, root, path, token).await?;
            fs.create_symlink(parent, name, target.as_bytes(), operation().0, token)
                .await?;
        }
        UserReadLink(path) => {
            let h = handle(fs, root, path, Access::Path, token).await?;
            let target = fs.read_link(h.0, token).await?;
            ensure!(&target[..] == b"content", "unexpected symlink target");
            fs.close_file(h.0, token).await?;
        }
        UserLink { from, to } => {
            begin(fs, token).await?;
            let h = handle(fs, root, from, Access::Path, token).await?;
            let (parent, name) = parent(fs, root, to, token).await?;
            fs.link_file(h.0, parent, name, operation().0, token)
                .await?;
            fs.close_file(h.0, token).await?;
        }
        UserFlush => {
            flush(fs, token).await?;
            if fs.active_draft().is_some() {
                fs.draft_status(token).await?;
            }
        }
        UserPublish => publish(fs, token).await?,
        UserAbort => {
            if fs.active_draft().is_some() {
                fs.abort_draft(token).await?;
            }
        }
        UserReconnect => fs.reconnect(token).await?,
        UserStat(path) => {
            let inode = node(fs, root, path, token).await?.inode.0;
            fs.get_attributes(inode, token).await?;
            let h = fs.open_file(inode, Access::Path, token).await?.handle;
            fs.get_handle_attributes(h.0, token).await?;
            fs.statfs(h.0, token).await?;
            fs.close_file(h.0, token).await?;
        }
        UserSync(path) => {
            let h = handle(fs, root, path, Access::ReadWrite, token).await?;
            fs.sync_all(h, token).await?;
            fs.sync_data(h, token).await?;
            fs.close_file(h.0, token).await?;
        }
        UserLock(path) => {
            let h = handle(fs, root, path, Access::ReadWrite, token).await?;
            let range = locks::LockRange {
                start: 0,
                length: 0,
            };
            fs.get_lock(
                h.0,
                request::FindLock {
                    kind: locks::LockKind::Write,
                    range,
                },
                token,
            )
            .await?;
            let result = fs
                .lock_file(
                    h.0,
                    request::SetLock {
                        kind: locks::LockKind::Write,
                        range,
                        conflict: locks::ConflictPolicy::Error,
                        owner: locks::LockOwner {
                            process: client.id as u32,
                            client: b"bench".to_vec().into(),
                        },
                    },
                    token,
                )
                .await?;
            ensure!(
                result == locks::LockResult::Granted,
                "fixture lock was not granted"
            );
            held.insert(path, h);
        }
        UserUnlock(path) => {
            let h = held
                .remove(path)
                .context("scenario unlock has no held lock")?;
            fs.unlock_file(
                h.0,
                locks::LockRange {
                    start: 0,
                    length: 0,
                },
                token,
            )
            .await?;
            fs.close_file(h.0, token).await?;
        }
        UserHeartbeat => fs.heartbeat(token).await?,
        UserZero {
            path,
            offset,
            bytes,
        }
        | UserPunch {
            path,
            offset,
            bytes,
        }
        | UserAllocate {
            path,
            offset,
            bytes,
        } => {
            begin(fs, token).await?;
            let h = handle(fs, root, path, Access::ReadWrite, token).await?;
            let range = ByteRange {
                offset: *offset,
                length: *bytes as u64,
            };
            let mode = match event {
                UserZero { .. } => FallocateMode::ZeroRange { keep_size: true },
                UserPunch { .. } => FallocateMode::PunchHole,
                _ => FallocateMode::Allocate,
            };
            fs.fallocate(h, mutation(Fallocate { range, mode }), token)
                .await?;
            fs.close_file(h.0, token).await?;
        }
    }
    Ok(0)
}

pub fn not_found(error: &Error) -> bool {
    matches!(
        error,
        Error::Rejected {
            code: defuse_elastic::types::ErrorCode::NotFound
        }
    )
}
