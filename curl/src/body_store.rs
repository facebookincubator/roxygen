/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::BufReader;
use std::io::Read;
use std::io::Seek;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use roxygen_runtime::worker::WorkerContext;
use tokio::sync::OwnedMutexGuard;

pub(crate) const IO_CHUNK: usize = 64 * 1024;
pub(crate) const DEFAULT_STORAGE_LIMIT: u64 = u32::MAX as u64;
const RETIRE_BATCH: usize = 32;

#[derive(Debug)]
struct Backing {
    path: PathBuf,
    bytes: u64,
    next: Option<Box<Backing>>,
}

#[derive(Debug, Default)]
struct Retirements(Option<Box<Backing>>);

impl Retirements {
    fn push(&mut self, mut backing: Box<Backing>) {
        backing.next = self.0.take();
        self.0 = Some(backing);
    }

    fn pop(&mut self) -> Option<Box<Backing>> {
        let mut backing = self.0.take()?;
        self.0 = backing.next.take();
        Some(backing)
    }
}

impl Drop for Retirements {
    fn drop(&mut self) {
        while self.pop().is_some() {}
    }
}

#[derive(Debug)]
struct StorageState {
    limit: u64,
    used: AtomicU64,
    directory: PathBuf,
    retired: Mutex<Retirements>,
    reclamation: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone, Debug)]
pub(crate) struct StorageBudget(Arc<StorageState>);

#[derive(Debug, thiserror::Error)]
enum AppendError {
    #[error("response storage exceeds --max-response-storage limit of {0} bytes")]
    Quota(u64),
    #[error(transparent)]
    Io(#[from] io::Error),
}

// The synchronous invocation owns this through worker join and final output.
pub(crate) struct StorageOwner {
    directory: Option<tempfile::TempDir>,
    budget: StorageBudget,
}

impl StorageOwner {
    pub fn create(limit: u64) -> io::Result<Self> {
        let mut builder = tempfile::Builder::new();
        builder.prefix("roxygen-response-");
        #[cfg(unix)]
        builder.permissions(fs::Permissions::from_mode(0o700));
        let directory = builder.tempdir()?;
        let budget = StorageBudget(Arc::new(StorageState {
            limit,
            used: AtomicU64::new(0),
            directory: directory.path().to_path_buf(),
            retired: Mutex::new(Retirements::default()),
            reclamation: Arc::new(tokio::sync::Mutex::new(())),
        }));
        Ok(Self {
            directory: Some(directory),
            budget,
        })
    }

    pub fn budget(&self) -> StorageBudget {
        self.budget.clone()
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.budget.drain_sync()?;
        if self.budget.0.used.load(Ordering::Relaxed) != 0 {
            return Err(io::Error::other("response storage still has live backing"));
        }
        if let Some(directory) = self.directory.take() {
            directory.close()?;
        }
        Ok(())
    }
}

impl Drop for StorageOwner {
    fn drop(&mut self) {
        let _ = self.budget.drain_sync();
        drop(self.directory.take());
    }
}

impl StorageBudget {
    fn reserve(&self, bytes: u64) -> Result<(), AppendError> {
        let mut used = self.0.used.load(Ordering::Relaxed);
        loop {
            let total = used
                .checked_add(bytes)
                .filter(|total| *total <= self.0.limit)
                .ok_or(AppendError::Quota(self.0.limit))?;
            match self.0.used.compare_exchange_weak(
                used,
                total,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => used = actual,
            }
        }
    }

    fn release(&self, bytes: u64) {
        self.0.used.fetch_sub(bytes, Ordering::Relaxed);
    }

    fn retire(&self, backing: Box<Backing>) {
        debug_assert!(backing.bytes != 0);
        self.0
            .retired
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(backing);
    }

    fn has_retired(&self) -> bool {
        self.0
            .retired
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .0
            .is_some()
    }

    fn drain_batch(&self) -> io::Result<bool> {
        self.drain_batch_with(|| {})
    }

    fn drain_batch_with(&self, before_unlink: impl FnOnce()) -> io::Result<bool> {
        let mut batch = Retirements::default();
        {
            let mut retired = self
                .0
                .retired
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            for _ in 0..RETIRE_BATCH {
                if let Some(backing) = retired.pop() {
                    batch.push(backing);
                } else {
                    break;
                }
            }
        }
        before_unlink();
        let mut failure = None;
        while let Some(backing) = batch.pop() {
            match fs::remove_file(&backing.path) {
                Ok(()) => self.release(backing.bytes),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.release(backing.bytes)
                }
                Err(error) => {
                    self.retire(backing);
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(self.has_retired())
    }

    fn drain_sync(&self) -> io::Result<()> {
        while self.drain_batch()? {}
        Ok(())
    }

    pub async fn drain(&self, context: &WorkerContext) -> io::Result<()> {
        while self.has_retired() {
            if context.is_cancelled() {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "response storage cleanup cancelled",
                ));
            }
            self.reclaim_batch(context, || {}).await?;
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    async fn reclaim_batch(
        &self,
        context: &WorkerContext,
        before_unlink: impl FnOnce() + Send + 'static,
    ) -> io::Result<bool> {
        let gate = Arc::clone(&self.0.reclamation).lock_owned().await;
        let budget = self.clone();
        run_io(context, move || {
            // Cancellation cannot expose a still-charged batch outside the list.
            let _gate = gate;
            budget.drain_batch_with(before_unlink)
        })
        .await
    }

    #[cfg(test)]
    pub fn used(&self) -> u64 {
        self.0.used.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Default)]
struct StoreFile {
    backing: Option<Box<Backing>>,
    length: u64,
}

#[derive(Debug)]
struct StoredBody {
    storage: Mutex<StoreFile>,
    budget: StorageBudget,
}

impl StoredBody {
    fn append(&self, bytes: &[u8]) -> Result<(), AppendError> {
        self.append_with(bytes, |file, bytes| file.write_all(bytes))
    }

    fn append_with(
        &self,
        bytes: &[u8],
        write: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
    ) -> Result<(), AppendError> {
        self.reserve(bytes.len() as u64)?;
        self.write_reserved(bytes, write)
    }

    fn reserve(&self, bytes: u64) -> Result<(), AppendError> {
        self.budget.reserve(bytes)?;
        // A partial write keeps its full reservation until the path is retired.
        self.storage
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .length += bytes;
        Ok(())
    }

    fn write_reserved(
        &self,
        bytes: &[u8],
        write: impl FnOnce(&mut File, &[u8]) -> io::Result<()>,
    ) -> Result<(), AppendError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut storage = self
            .storage
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut file = if let Some(backing) = &storage.backing {
            OpenOptions::new().append(true).open(&backing.path)?
        } else {
            let mut builder = tempfile::Builder::new();
            #[cfg(unix)]
            builder.permissions(fs::Permissions::from_mode(0o600));
            let file = builder.tempfile_in(&self.budget.0.directory)?;
            storage.backing = Some(Box::new(Backing {
                path: file.path().to_path_buf(),
                bytes: 0,
                next: None,
            }));
            file.keep().map_err(|error| error.error)?.0
        };
        write(&mut file, bytes)?;
        Ok(())
    }

    fn append_after_reclamation(
        &self,
        bytes: &[u8],
        gate: OwnedMutexGuard<()>,
    ) -> Result<AppendProgress, AppendError> {
        match self.reserve(bytes.len() as u64) {
            Ok(()) => {
                drop(gate);
                self.write_reserved(bytes, |file, bytes| file.write_all(bytes))?;
                Ok(AppendProgress::Complete)
            }
            Err(AppendError::Quota(_)) if self.budget.has_retired() => Ok(AppendProgress::Reclaim),
            Err(error) => Err(error),
        }
    }
}

impl Drop for StoredBody {
    fn drop(&mut self) {
        let storage = self
            .storage
            .get_mut()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(mut backing) = storage.backing.take() {
            backing.bytes = storage.length;
            self.budget.retire(backing);
        } else {
            self.budget.release(storage.length);
        }
    }
}

enum AppendProgress {
    Complete,
    Reclaim,
}

pub(crate) struct BodyWriter(Arc<StoredBody>);

impl BodyWriter {
    pub fn new(budget: &StorageBudget) -> Self {
        Self(Arc::new(StoredBody {
            storage: Mutex::new(StoreFile::default()),
            budget: budget.clone(),
        }))
    }

    pub async fn append(&mut self, context: &WorkerContext, bytes: Vec<u8>) -> io::Result<()> {
        let body = Arc::clone(&self.0);
        let (result, bytes) = run_io(context, move || Ok((body.append(&bytes), bytes))).await?;
        match result {
            Ok(()) => Ok(()),
            Err(AppendError::Quota(_)) => self.append_under_pressure(context, bytes).await,
            Err(AppendError::Io(error)) => Err(error),
        }
    }

    async fn append_under_pressure(
        &mut self,
        context: &WorkerContext,
        mut bytes: Vec<u8>,
    ) -> io::Result<()> {
        loop {
            let gate = Arc::clone(&self.0.budget.0.reclamation).lock_owned().await;
            let body = Arc::clone(&self.0);
            let (result, returned) = run_io(context, move || {
                Ok((body.append_after_reclamation(&bytes, gate), bytes))
            })
            .await?;
            bytes = returned;
            match result {
                Ok(AppendProgress::Complete) => return Ok(()),
                Ok(AppendProgress::Reclaim) => {
                    self.0.budget.reclaim_batch(context, || {}).await?;
                    tokio::task::yield_now().await;
                }
                Err(AppendError::Io(error)) => return Err(error),
                Err(error) => return Err(io::Error::other(error)),
            }
        }
    }

    pub fn finish(self) -> BodyStore {
        BodyStore(self.0)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BodyStore(Arc<StoredBody>);

impl BodyStore {
    pub fn len(&self) -> u64 {
        self.0
            .storage
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .length
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn read_chunk(&self, context: &WorkerContext, offset: u64) -> io::Result<Vec<u8>> {
        self.0.budget.drain(context).await?;
        let body = Arc::clone(&self.0);
        run_io(context, move || {
            let storage = body
                .storage
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(backing) = &storage.backing else {
                return Ok(Vec::new());
            };
            let mut file = File::open(&backing.path)?;
            file.seek(io::SeekFrom::Start(offset))?;
            let mut buffer = vec![0; IO_CHUNK];
            let length = file.read(&mut buffer)?;
            buffer.truncate(length);
            Ok(buffer)
        })
        .await
    }

    // Final output runs after the network worker has joined, in the synchronous CLI.
    pub fn copy_to(&self, output: &mut dyn Write) -> io::Result<()> {
        self.with_reader(|input| {
            let mut buffer = vec![0; IO_CHUNK];
            loop {
                let length = input.read(&mut buffer)?;
                if length == 0 {
                    return Ok(());
                }
                output.write_all(&buffer[..length])?;
            }
        })
    }

    pub fn with_reader<T>(
        &self,
        operation: impl FnOnce(&mut dyn Read) -> io::Result<T>,
    ) -> io::Result<T> {
        let storage = self
            .0
            .storage
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(backing) = &storage.backing {
            let file = File::open(&backing.path)?;
            operation(&mut BufReader::with_capacity(IO_CHUNK, file))
        } else {
            operation(&mut io::empty())
        }
    }

    #[cfg(test)]
    pub fn from_bytes(bytes: &[u8], budget: &StorageBudget) -> Self {
        budget.drain_sync().unwrap();
        let output = BodyWriter::new(budget);
        output.0.append(bytes).unwrap();
        output.finish()
    }
}

async fn run_io<T: Send + 'static>(
    context: &WorkerContext,
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let (sender, receiver) = futures::channel::oneshot::channel();
    // The worker retains this scope if its requesting transfer is cancelled.
    let io_context = context.clone();
    let scope = context
        .register_scope(async move {
            if sender.is_canceled() || io_context.is_cancelled() {
                return;
            }
            let result = match tokio::task::spawn_blocking(operation).await {
                Ok(result) => result,
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(error) => Err(io::Error::other(error)),
            };
            let _ = sender.send(result);
        })
        .map_err(|error| io::Error::other(error.to_string()))?;
    let task = scope
        .activate()
        .map_err(|error| io::Error::other(error.to_string()))?;
    let result = receiver.await.map_err(io::Error::other)?;
    task.await;
    result
}

#[cfg(test)]
pub(crate) fn on_test_worker<F>(
    limit: u64,
    operation: impl FnOnce(WorkerContext, StorageBudget) -> F + Send + 'static,
) where
    F: std::future::Future<Output = ()> + 'static,
{
    let owner = StorageOwner::create(limit).unwrap();
    let budget = owner.budget();
    let worker = roxygen_runtime::tokio_host::ManagedWorker::new(8).unwrap();
    let call = worker
        .handle()
        .call_local(move |context| operation(context, budget))
        .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(call)
        .unwrap();
    worker.shutdown().unwrap();
    owner.finish().unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_storage_quota_tracks_unique_backing() {
        let owner = StorageOwner::create(8).unwrap();
        let budget = owner.budget();
        let body = BodyStore::from_bytes(b"abcdef", &budget);
        let trace = body.clone();
        assert_eq!(budget.used(), 6);
        let decoded = BodyWriter::new(&budget);
        decoded.0.append(b"xy").unwrap();
        assert_eq!(budget.used(), 8);
        assert!(
            decoded
                .0
                .append(b"z")
                .unwrap_err()
                .to_string()
                .contains("8 bytes")
        );
        assert_eq!(budget.used(), 8);
        drop(decoded);
        assert_eq!(budget.used(), 8);
        budget.drain_sync().unwrap();
        assert_eq!(budget.used(), 6);
        for store in [&body, &trace, &body] {
            let mut copied = Vec::new();
            store.copy_to(&mut copied).unwrap();
            assert_eq!(copied, b"abcdef");
        }
        drop(body);
        assert_eq!(budget.used(), 6);
        drop(trace);
        assert_eq!(budget.used(), 6);
        budget.drain_sync().unwrap();
        assert_eq!(budget.used(), 0);
        let whole = BodyWriter::new(&budget);
        whole.0.append(b"12345678").unwrap();
        drop(whole);
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
    }
    #[test]
    fn cancelled_storage_io_remains_owned_until_worker_shutdown() {
        use std::sync::mpsc;
        use std::time::Duration;

        let owner = StorageOwner::create(4).unwrap();
        let budget = owner.budget();
        let body = BodyWriter::new(&budget).0;
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (exit_tx, exit_rx) = mpsc::channel();
        let (cancel_tx, cancel_rx) = futures::channel::oneshot::channel::<()>();
        let worker =
            roxygen_runtime::tokio_host::ManagedWorker::new_with_exit_callback(8, move || {
                exit_tx.send(()).unwrap();
            })
            .unwrap();
        let call = worker
            .handle()
            .call_local(move |context| async move {
                let operation = run_io(&context, move || {
                    body.append_with(b"data", |file, bytes| {
                        file.write_all(bytes)?;
                        started_tx.send(()).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(())
                    })
                    .map_err(io::Error::other)
                });
                let result = futures::future::select(Box::pin(operation), cancel_rx).await;
                assert!(matches!(result, futures::future::Either::Right(_)));
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(budget.used(), 4);
        cancel_tx.send(()).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(call)
            .unwrap();
        assert_eq!(budget.used(), 4);
        worker.handle().begin_shutdown();
        assert!(matches!(
            exit_rx.recv_timeout(Duration::from_millis(20)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert_eq!(budget.used(), 4);
        release_tx.send(()).unwrap();
        worker.shutdown().unwrap();
        exit_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(budget.used(), 4);
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn storage_io_is_not_launched_after_cleanup_admission_closes() {
        let launched = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&launched);
        on_test_worker(1, move |context, _budget| async move {
            context.handle().begin_shutdown();
            assert!(
                run_io(&context, move || {
                    launched.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
                .await
                .is_err()
            );
        });
        assert_eq!(observed.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn cancelled_storage_request_does_not_launch_before_cleanup_poll() {
        let launched = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&launched);
        on_test_worker(1, move |context, _budget| async move {
            let lifetime = Arc::new(());
            let retired = Arc::downgrade(&lifetime);
            let mut operation = Box::pin(run_io(&context, move || {
                drop(lifetime);
                launched.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }));
            assert!(futures::poll!(operation.as_mut()).is_pending());
            drop(operation);
            while retired.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
            assert!(!context.is_cancelled());
        });
        assert_eq!(observed.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn quota_pressure_waits_for_cancelled_reclaimer_without_blocking_small_writes() {
        use std::time::Duration;

        on_test_worker(9, |context, budget| async move {
            let mut old = BodyWriter::new(&budget);
            old.append(&context, vec![b'o'; 8]).await.unwrap();
            drop(old);
            let (extracted_tx, extracted_rx) = futures::channel::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let draining = budget.reclaim_batch(&context, move || {
                extracted_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            let draining = match futures::future::select(Box::pin(draining), extracted_rx).await {
                futures::future::Either::Right((Ok(()), draining)) => draining,
                _ => panic!("reclamation should wait after extracting the backing"),
            };
            assert!(!budget.has_retired());
            assert_eq!(budget.used(), 8);
            drop(draining);

            let mut large = BodyWriter::new(&budget);
            let body = Arc::clone(&large.0);
            assert!(matches!(
                run_io(&context, move || Ok(body.append(&[b'b'; 8])))
                    .await
                    .unwrap(),
                Err(AppendError::Quota(9))
            ));
            let mut waiting = Box::pin(large.append_under_pressure(&context, vec![b'b'; 8]));
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            assert!(budget.0.reclamation.try_lock().is_err());
            let mut small = BodyWriter::new(&budget);
            small.append(&context, vec![b'c']).await.unwrap();
            assert_eq!(budget.used(), 9);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
            release_tx.send(()).unwrap();
            waiting.await.unwrap();
            assert_eq!(budget.used(), 9);
            assert_eq!(
                large.finish().read_chunk(&context, 0).await.unwrap(),
                vec![b'b'; 8]
            );
            assert_eq!(small.finish().read_chunk(&context, 0).await.unwrap(), b"c");
        });
    }

    #[test]
    fn quota_retry_observes_reclamation_completed_after_first_failure() {
        on_test_worker(8, |context, budget| async move {
            let mut old = BodyWriter::new(&budget);
            old.append(&context, vec![b'o'; 8]).await.unwrap();
            drop(old);
            let mut replacement = BodyWriter::new(&budget);
            let body = Arc::clone(&replacement.0);
            assert!(matches!(
                run_io(&context, move || Ok(body.append(b"new body")))
                    .await
                    .unwrap(),
                Err(AppendError::Quota(8))
            ));
            budget.drain(&context).await.unwrap();
            assert!(!budget.has_retired());
            assert_eq!(budget.used(), 0);
            replacement
                .append_under_pressure(&context, b"new body".to_vec())
                .await
                .unwrap();
            assert_eq!(budget.used(), 8);
            assert_eq!(
                replacement.finish().read_chunk(&context, 0).await.unwrap(),
                b"new body"
            );
        });
    }

    fn backing_path(body: &BodyStore) -> PathBuf {
        body.0
            .storage
            .lock()
            .unwrap()
            .backing
            .as_ref()
            .unwrap()
            .path
            .clone()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retained_tiny_responses_do_not_retain_file_descriptors() {
        let owner = StorageOwner::create(256).unwrap();
        let budget = owner.budget();
        let directory = budget.0.directory.canonicalize().unwrap();
        let bodies: Vec<_> = (0..256)
            .map(|i| BodyStore::from_bytes(&[i as u8], &budget))
            .collect();
        let traces = bodies.clone();
        assert_eq!(budget.used(), 256);
        let retained = fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| {
                entry
                    .ok()
                    .and_then(|entry| fs::read_link(entry.path()).ok())
            })
            .filter(|path| path.starts_with(&directory))
            .count();
        assert_eq!(
            retained, 0,
            "completed body and trace backing should retain paths only"
        );
        for index in [0, 127, 255] {
            let mut copied = Vec::new();
            bodies[index].copy_to(&mut copied).unwrap();
            assert_eq!(copied, [index as u8]);
        }
        drop(bodies);
        assert!(!budget.has_retired());
        drop(traces);
        assert_eq!(budget.used(), 256);
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
        assert!(!directory.exists());
    }

    #[cfg(unix)]
    #[test]
    fn spool_paths_are_private_and_missing_replay_is_not_recreated() {
        let owner = StorageOwner::create(4).unwrap();
        let budget = owner.budget();
        let body = BodyStore::from_bytes(b"data", &budget);
        let path = backing_path(&body);
        assert_eq!(
            fs::metadata(&budget.0.directory)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::remove_file(&path).unwrap();
        assert_eq!(
            body.copy_to(&mut Vec::new()).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!path.exists());
        drop(body);
        assert_eq!(budget.used(), 4);
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn failed_write_keeps_charge_until_retired_and_empty_stores_do_not_queue() {
        let owner = StorageOwner::create(8).unwrap();
        let budget = owner.budget();
        for _ in 0..256 {
            drop(BodyWriter::new(&budget).finish());
            let writer = BodyWriter::new(&budget);
            assert!(matches!(
                writer.0.append(b"too large"),
                Err(AppendError::Quota(8))
            ));
        }
        assert_eq!(budget.used(), 0);
        assert!(!budget.has_retired());
        let writer = BodyWriter::new(&budget);
        assert!(
            writer
                .0
                .append_with(b"12345678", |file, bytes| {
                    file.write_all(&bytes[..1])?;
                    Err(io::Error::other("injected partial write"))
                })
                .is_err()
        );
        let body = writer.finish();
        let path = backing_path(&body);
        assert_eq!(fs::metadata(&path).unwrap().len(), 1);
        assert_eq!(budget.used(), 8);
        drop(body);
        assert_eq!(budget.used(), 8);
        assert!(path.exists());
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
        assert!(!path.exists());
    }

    #[test]
    fn failed_retirement_preserves_path_and_reservation() {
        let owner = StorageOwner::create(4).unwrap();
        let budget = owner.budget();
        let body = BodyStore::from_bytes(b"data", &budget);
        let path = backing_path(&body);
        let displaced = path.with_extension("displaced");
        drop(body);
        // A directory at the retired path forces unlink to fail on every supported OS.
        fs::rename(&path, &displaced).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(budget.drain_batch().is_err());
        assert!(budget.has_retired());
        assert_eq!(budget.used(), 4);
        assert!(matches!(budget.reserve(1), Err(AppendError::Quota(4))));
        fs::remove_dir(&path).unwrap();
        fs::rename(&displaced, &path).unwrap();
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
        assert!(!path.exists());
    }

    #[test]
    fn retirement_batches_reclaim_enough_before_quota_admission() {
        let count = RETIRE_BATCH * 3;
        on_test_worker(count as u64, move |context, budget| async move {
            let mut bodies = Vec::new();
            for _ in 0..count {
                let mut writer = BodyWriter::new(&budget);
                writer.append(&context, vec![b'x']).await.unwrap();
                bodies.push(writer.finish());
            }
            drop(bodies);
            assert_eq!(budget.used(), count as u64);
            let draining = budget.clone();
            assert!(
                run_io(&context, move || draining.drain_batch())
                    .await
                    .unwrap()
            );
            assert_eq!(budget.used(), (count - RETIRE_BATCH) as u64);
            let mut writer = BodyWriter::new(&budget);
            writer.append(&context, vec![b'y'; count]).await.unwrap();
            assert_eq!(budget.used(), count as u64);
            let body = writer.finish();
            assert_eq!(
                body.read_chunk(&context, 0).await.unwrap(),
                vec![b'y'; count]
            );
        });
    }

    #[test]
    fn completed_body_survives_worker_join_and_retires_after_emission() {
        let owner = StorageOwner::create(4).unwrap();
        let budget = owner.budget();
        let worker = roxygen_runtime::tokio_host::ManagedWorker::new(8).unwrap();
        let writable = budget.clone();
        let call = worker
            .handle()
            .call_local(move |context| async move {
                let mut writer = BodyWriter::new(&writable);
                writer.append(&context, b"data".to_vec()).await.unwrap();
                writer.finish()
            })
            .unwrap();
        let body = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(call)
            .unwrap();
        worker.shutdown().unwrap();
        let path = backing_path(&body);
        let mut output = Vec::new();
        body.copy_to(&mut output).unwrap();
        assert_eq!(output, b"data");
        drop(body);
        assert!(path.exists());
        assert_eq!(budget.used(), 4);
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
        assert!(!path.exists());
    }

    #[test]
    fn blocking_io_panic_fails_worker_and_skips_dependent_continuation() {
        let owner = StorageOwner::create(5).unwrap();
        let budget = owner.budget();
        let body = BodyWriter::new(&budget).0;
        let continued = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&continued);
        let worker = roxygen_runtime::tokio_host::ManagedWorker::new(8).unwrap();
        let call = worker
            .handle()
            .call_local(move |context| async move {
                let _ = run_io::<()>(&context, move || {
                    body.append(b"panic").unwrap();
                    panic!("injected blocking operation panic");
                })
                .await;
                continued.store(1, Ordering::Relaxed);
            })
            .unwrap();
        let result = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(call);
        assert!(result.is_err());
        assert!(worker.shutdown().is_err());
        assert_eq!(observed.load(Ordering::Relaxed), 0);
        assert_eq!(budget.used(), 5);
        owner.finish().unwrap();
        assert_eq!(budget.used(), 0);
    }
}
