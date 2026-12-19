use crate::{
    Error, Result, RunError, SourceFailure,
    config::{AppConfig, SourceEntry},
    engine::checkpoint::{State, StateLock, read_checkpoint, resolve_state_path},
    engine::processor::Processor,
    protocol::mysql::version::VersionRegistry,
    sink::TransactionSink,
    source::{SourceRegistry, SourceSession},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Default)]
pub struct Runtime {
    pub sources: SourceRegistry,
    pub versions: VersionRegistry,
}
struct Prepared {
    entry: SourceEntry,
    session: Box<dyn SourceSession>,
    state: State,
    history: Vec<State>,
    _lock: StateLock,
}
impl Runtime {
    fn connect_all(
        &self,
        config: &AppConfig,
    ) -> std::result::Result<Vec<Box<dyn SourceSession>>, RunError> {
        config.validate()?;
        let mut identities = HashSet::new();
        let mut sessions = Vec::with_capacity(config.sources.len());
        for entry in &config.sources {
            let session = self
                .sources
                .resolve(&entry.config.source.plugin)?
                .connect(&entry.config, &self.versions)
                .map_err(|error| {
                    RunError::Sources(vec![SourceFailure {
                        source_id: entry.id.clone(),
                        error,
                    }])
                })?;
            let info = session.info();
            if info.uuid.is_empty()
                || !identities.insert((info.uuid.clone(), entry.config.replication.server_id))
            {
                return Err(Error::Schema(
                    "same upstream UUID requires distinct replication server_id values".into(),
                )
                .into());
            }
            eprintln!(
                "source {}: {} / {} / UUID {}",
                entry.id, info.version.raw, info.adapter, info.uuid
            );
            sessions.push(session);
        }
        Ok(sessions)
    }
    pub fn check(&self, config: &AppConfig) -> Result<()> {
        for (entry, mut session) in config.sources.iter().zip(self.connect_all(config)?) {
            let tables = session.load_tables(&entry.config)?;
            eprintln!(
                "source {}: validated {} whitelist tables",
                entry.id,
                tables.len()
            );
        }
        Ok(())
    }
    fn prepare(
        &self,
        mut config: AppConfig,
        initialize_only: bool,
    ) -> std::result::Result<Vec<Prepared>, RunError> {
        // Pin the target before duplicate detection, locking and any reconnects.
        for entry in &mut config.sources {
            entry.config.state_file = resolve_state_path(&entry.config.state_file)?;
        }
        let sessions = self.connect_all(&config)?;
        // Acquire all locks and inspect existing checkpoints before initializing.
        let locks: Vec<_> = config
            .sources
            .iter()
            .map(|s| StateLock::acquire(&s.config.state_file))
            .collect::<Result<_>>()?;
        let mut saved = Vec::new();
        for (entry, session) in config.sources.iter().zip(&sessions) {
            let state = if entry.config.state_file.try_exists().map_err(Error::from)? {
                if initialize_only {
                    return Err(Error::Schema(format!(
                        "{}: state file exists; initialize with a new state_file",
                        entry.id
                    ))
                    .into());
                }
                let (state, history) = read_checkpoint(&entry.config.state_file)?;
                state.verify_whitelist(&entry.config)?;
                if state.source_uuid != session.info().uuid
                    || state.source_id != entry.id
                    || state.source_plugin != entry.config.source.plugin
                {
                    return Err(Error::Schema(format!(
                        "{}: checkpoint source UUID/id/plugin mismatch",
                        entry.id
                    ))
                    .into());
                }
                Some((state, history))
            } else {
                None
            };
            saved.push(state);
        }
        let mut ready = Vec::new();
        for (((entry, mut session), lock), saved) in config
            .sources
            .into_iter()
            .zip(sessions)
            .zip(locks)
            .zip(saved)
        {
            let initialize = saved.is_none();
            let (state, history) = match saved {
                Some(saved) => saved,
                None => (session.initialize(&entry.id, &entry.config)?, Vec::new()),
            };
            state.validate()?;
            state.verify_whitelist(&entry.config)?;
            if state.source_uuid != session.info().uuid
                || state.source_id != entry.id
                || state.source_plugin != entry.config.source.plugin
            {
                return Err(Error::Schema(format!(
                    "{}: initialized checkpoint UUID/id/plugin differs from configured source",
                    entry.id
                ))
                .into());
            }
            if initialize {
                state.save(&entry.config.state_file)?;
            }
            ready.push(Prepared {
                entry,
                session,
                state,
                history,
                _lock: lock,
            });
        }
        Ok(ready)
    }
    pub fn initialize(&self, config: AppConfig) -> Result<()> {
        self.prepare(config, true)?;
        Ok(())
    }
    /// Fail fast as a process: on a worker failure, peers stop between events.
    /// Blocking socket reads are bounded by the source plugin's read timeout.
    pub fn run(&self, config: AppConfig, once: bool, sink: Arc<dyn TransactionSink>) -> Result<()> {
        self.run_detailed(config, once, sink).map_err(Error::from)
    }

    /// Returns all worker failures with their source IDs and original errors.
    pub fn run_detailed(
        &self,
        config: AppConfig,
        once: bool,
        sink: Arc<dyn TransactionSink>,
    ) -> std::result::Result<(), RunError> {
        self.run_with_reconnect(config, once, &HashMap::new(), &HashSet::new(), sink)
    }

    pub(super) fn run_with_reconnect(
        &self,
        config: AppConfig,
        once: bool,
        reconnect: &HashMap<String, u32>,
        tracked_sources: &HashSet<String>,
        sink: Arc<dyn TransactionSink>,
    ) -> std::result::Result<(), RunError> {
        let prepared = self.prepare(config, false)?;
        let cancelled = Arc::new(AtomicBool::new(false));
        std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for prepared in prepared {
                let sink = Arc::clone(&sink);
                let cancelled = Arc::clone(&cancelled);
                let attempts = if once {
                    0
                } else {
                    reconnect.get(&prepared.entry.id).copied().unwrap_or(0)
                };
                let source_id = prepared.entry.id.clone();
                let worker_id = source_id.clone();
                let track_ddl = tracked_sources.contains(&source_id);
                let worker = scope.spawn(move || {
                    let _panic_guard = CancelOnPanic(&cancelled);
                    let result = self.consume(
                        prepared,
                        once,
                        attempts,
                        track_ddl,
                        sink.as_ref(),
                        &cancelled,
                    );
                    if let Err(error) = &result {
                        cancelled.store(true, Ordering::Release);
                        eprintln!("source {} stopped: {error}", worker_id);
                    }
                    result
                });
                workers.push((source_id, worker));
            }
            let mut failures = Vec::new();
            for (source_id, worker) in workers {
                match worker.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => failures.push(SourceFailure { source_id, error }),
                    Err(_) => {
                        cancelled.store(true, Ordering::Release);
                        failures.push(SourceFailure {
                            source_id,
                            error: Error::Sources("source worker panicked".into()),
                        });
                    }
                }
            }
            if failures.is_empty() {
                Ok(())
            } else {
                Err(RunError::Sources(failures))
            }
        })
    }
    fn consume(
        &self,
        prepared: Prepared,
        once: bool,
        limit: u32,
        track_ddl: bool,
        sink: &dyn TransactionSink,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        use super::reconnect::{retryable_transport, wait_for_retry};
        let Prepared {
            entry,
            session,
            mut state,
            mut history,
            _lock,
        } = prepared;
        let config = &entry.config;
        let plugin = self.sources.resolve(&config.source.plugin)?;
        let mut initial = Some(session);
        let mut attempts = 0;
        while !cancelled.load(Ordering::Acquire) {
            let boundary = (state.file.clone(), state.position);
            let uuid = state.source_uuid.clone();
            let mut processor = Processor::from_loaded(
                state,
                Some(config.state_file.clone()),
                history,
                config.max_transaction_bytes,
                self.versions.clone(),
                config.source.adapter.clone(),
                config.replication.row_image,
            );
            if track_ddl {
                processor = processor.with_ddl_tracking();
            }
            let session = initial
                .take()
                .map_or_else(|| plugin.connect(config, &self.versions), Ok);
            let stream = session.and_then(|session| {
                if session.info().uuid != uuid {
                    return Err(Error::Schema(format!(
                        "reconnected source UUID differs from checkpoint for {}",
                        entry.id
                    )));
                }
                session.start(config, processor.state(), once)
            });
            let error = match stream {
                Ok(mut stream) => loop {
                    if cancelled.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    match stream.next_event() {
                        Ok(Some(event)) => {
                            if cancelled.load(Ordering::Acquire) {
                                return Ok(());
                            }
                            processor.process(event, sink)?;
                        }
                        Ok(None) => return processor.finish(),
                        Err(error) => break error,
                    }
                },
                Err(error) => error,
            };
            if limit == 0 || !retryable_transport(&error) {
                return Err(error);
            }
            drop(processor);
            (state, history) = read_checkpoint(&config.state_file)?;
            state.verify_whitelist(config)?;
            if state.source_uuid != uuid
                || state.source_id != entry.id
                || state.source_plugin != config.source.plugin
            {
                return Err(Error::Schema(
                    "reconnect checkpoint identity mismatch".into(),
                ));
            }
            if state.file != boundary.0 || state.position != boundary.1 {
                attempts = 0;
            }
            if attempts == limit {
                return Err(error);
            }
            attempts += 1;
            eprintln!(
                "source {} reconnect {attempts}/{limit} from {}:{} after {error}",
                entry.id, state.file, state.position
            );
            wait_for_retry(attempts, cancelled);
        }
        Ok(())
    }
}

struct CancelOnPanic<'a>(&'a AtomicBool);
impl Drop for CancelOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Release);
        }
    }
}
