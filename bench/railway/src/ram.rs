use async_trait::async_trait;
use defuse_elastic::io::*;
use hero::cancellation::{CancellationToken, TaskErrors};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const PAGE: usize = 4096;

pub struct RamIo {
    budget: Arc<Semaphore>,
    files: Mutex<HashMap<String, Arc<RamFile>>>,
}

impl RamIo {
    pub fn new(budget: Arc<Semaphore>) -> Self {
        Self {
            budget,
            files: Mutex::default(),
        }
    }

    pub fn budget(bytes: usize) -> Arc<Semaphore> {
        Arc::new(Semaphore::new(bytes / PAGE))
    }
}

struct Page {
    bytes: Box<[u8; PAGE]>,
    _budget: OwnedSemaphorePermit,
}

#[derive(Default)]
struct Data {
    len: usize,
    pages: BTreeMap<usize, Page>,
}

struct RamFile {
    budget: Arc<Semaphore>,
    data: Mutex<Data>,
}

fn check(token: &CancellationToken) -> IoResult<()> {
    if token.is_cancelled() {
        Err(TaskErrors::Cancelled.into())
    } else {
        Ok(())
    }
}

struct Handle(Arc<RamFile>);

#[async_trait]
impl LocalFile for Handle {
    async fn read_at(
        &self,
        offset: u64,
        buffer: &mut [u8],
        token: &CancellationToken,
    ) -> IoResult<usize> {
        check(token)?;
        let data = self.0.data.lock().unwrap();
        let offset = usize::try_from(offset).map_err(|_| IoError::Capacity)?;
        let len = buffer.len().min(data.len.saturating_sub(offset));
        let mut cursor = 0;
        while cursor < len {
            let position = offset + cursor;
            let start = position % PAGE;
            let n = (PAGE - start).min(len - cursor);
            let destination = &mut buffer[cursor..cursor + n];
            if let Some(page) = data.pages.get(&(position / PAGE)) {
                destination.copy_from_slice(&page.bytes[start..start + n]);
            } else {
                destination.fill(0);
            }
            cursor += n;
        }
        Ok(len)
    }

    async fn write_at(
        &self,
        offset: u64,
        bytes: &[u8],
        token: &CancellationToken,
    ) -> IoResult<usize> {
        check(token)?;
        if bytes.is_empty() {
            return Ok(0);
        }
        let offset = usize::try_from(offset).map_err(|_| IoError::Capacity)?;
        let end = offset.checked_add(bytes.len()).ok_or(IoError::Capacity)?;
        let mut data = self.0.data.lock().unwrap();
        let missing: Vec<_> = (offset / PAGE..=(end - 1) / PAGE)
            .filter(|page| !data.pages.contains_key(page))
            .collect();
        if !missing.is_empty() {
            let mut reserved = self
                .0
                .budget
                .clone()
                .try_acquire_many_owned(
                    u32::try_from(missing.len()).map_err(|_| IoError::Capacity)?,
                )
                .map_err(|_| IoError::Capacity)?;
            for index in missing {
                data.pages.insert(
                    index,
                    Page {
                        bytes: Box::new([0; PAGE]),
                        _budget: reserved.split(1).unwrap(),
                    },
                );
            }
        }
        let mut cursor = 0;
        while cursor < bytes.len() {
            let position = offset + cursor;
            let start = position % PAGE;
            let n = (PAGE - start).min(bytes.len() - cursor);
            data.pages.get_mut(&(position / PAGE)).unwrap().bytes[start..start + n]
                .copy_from_slice(&bytes[cursor..cursor + n]);
            cursor += n;
        }
        data.len = data.len.max(end);
        Ok(bytes.len())
    }

    async fn len(&self, token: &CancellationToken) -> IoResult<u64> {
        check(token)?;
        Ok(self.0.data.lock().unwrap().len as u64)
    }

    async fn set_len(&self, len: u64, token: &CancellationToken) -> IoResult<()> {
        check(token)?;
        let len = usize::try_from(len).map_err(|_| IoError::Capacity)?;
        let mut data = self.0.data.lock().unwrap();
        data.pages.split_off(&len.div_ceil(PAGE));
        if !len.is_multiple_of(PAGE)
            && let Some(page) = data.pages.get_mut(&(len / PAGE))
        {
            page.bytes[len % PAGE..].fill(0);
        }
        data.len = len;
        Ok(())
    }

    async fn discard_range(
        &self,
        offset: u64,
        length: u64,
        token: &CancellationToken,
    ) -> IoResult<bool> {
        check(token)?;
        let offset = usize::try_from(offset).map_err(|_| IoError::Capacity)?;
        let length = usize::try_from(length).map_err(|_| IoError::Capacity)?;
        if !offset.is_multiple_of(PAGE) || !length.is_multiple_of(PAGE) {
            return Ok(false);
        }
        let end = offset.checked_add(length).ok_or(IoError::Capacity)?;
        let mut data = self.0.data.lock().unwrap();
        for index in offset / PAGE..end / PAGE {
            data.pages.remove(&index);
        }
        Ok(true)
    }

    async fn sync(&self, token: &CancellationToken) -> IoResult<()> {
        check(token)
    }
}

struct Entries(VecDeque<LocalEntry>);

#[async_trait]
impl LocalDirectory for Entries {
    async fn next(&mut self, token: &CancellationToken) -> IoResult<Option<LocalEntry>> {
        check(token)?;
        Ok(self.0.pop_front())
    }
}

#[async_trait]
impl LocalIo for RamIo {
    fn capabilities(&self) -> LocalCapabilities {
        LocalCapabilities {
            persistent: false,
            capacity_bytes: None,
        }
    }

    async fn sync_dir(&self, _: &str, token: &CancellationToken) -> IoResult<()> {
        check(token)
    }
    async fn create_dir(&self, _: &str, token: &CancellationToken) -> IoResult<()> {
        check(token)
    }

    async fn open(
        &self,
        path: &str,
        token: &CancellationToken,
    ) -> IoResult<Option<LocalFileHandle>> {
        check(token)?;
        Ok(self
            .files
            .lock()
            .unwrap()
            .get(path)
            .cloned()
            .map(|f| Box::new(Handle(f)) as LocalFileHandle))
    }

    async fn create_new(&self, path: &str, token: &CancellationToken) -> IoResult<LocalFileHandle> {
        check(token)?;
        let mut files = self.files.lock().unwrap();
        if files.contains_key(path) {
            return Err(IoError::Failed("RAM file already exists".into()));
        }
        let file = Arc::new(RamFile {
            budget: self.budget.clone(),
            data: Mutex::default(),
        });
        files.insert(path.to_owned(), file.clone());
        Ok(Box::new(Handle(file)))
    }

    async fn entries(
        &self,
        directory: &str,
        token: &CancellationToken,
    ) -> IoResult<LocalDirectoryHandle> {
        check(token)?;
        let prefix = format!("{directory}/");
        let entries = self
            .files
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(path, file)| {
                let name = path.strip_prefix(&prefix)?;
                (!name.contains('/')).then(|| LocalEntry {
                    name: name.into(),
                    len: file.data.lock().unwrap().len as u64,
                })
            })
            .collect();
        Ok(Box::new(Entries(entries)))
    }

    async fn rename(&self, from: &str, to: &str, token: &CancellationToken) -> IoResult<()> {
        check(token)?;
        let mut files = self.files.lock().unwrap();
        let file = files
            .remove(from)
            .ok_or(IoError::InvalidData("missing RAM file"))?;
        files.insert(to.to_owned(), file);
        Ok(())
    }

    async fn remove(&self, path: &str, token: &CancellationToken) -> IoResult<()> {
        check(token)?;
        self.files.lock().unwrap().remove(path);
        Ok(())
    }
}
