use super::{
    broca_run_events, event_cursor, event_readers, handoff, health, module_reader, reader_recovery,
    AbortOnDrop, BusClient, ManagerRuntime, CORE_MODULE_ID,
};
use cortexkit_bus_naming::{federation_consumer_specs, ConsumerSpec};
use futures_util::FutureExt;
use prefrontal_base::{bus::subject_filter::SubjectFilter, flow_templates::TemplateTracker};
use prefrontal_core_store::{bus_reader_position::ReaderStream, AlfonsoCoreStore};
use std::{
    panic::AssertUnwindSafe,
    sync::{atomic::AtomicBool, Arc},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{self, Instant},
};

struct Socket {
    bus: BusClient,
    tracker: Arc<TemplateTracker>,
    handoff: Vec<ConsumerSpec>,
    received: Option<Arc<AtomicBool>>,
    event_subjects: SubjectFilter,
}

/// The three module readers follow the connection without making it wait for recovery.
pub(super) struct Readers {
    socket: watch::Sender<Option<Arc<Socket>>>,
    _tasks: Vec<AbortOnDrop<()>>,
}

impl Readers {
    pub(super) fn start(
        store: Arc<AlfonsoCoreStore>,
        manager: Arc<ManagerRuntime>,
        health: health::SharedHealth,
        rewind: impl reader_recovery::RewindRoute + Send + 'static,
    ) -> Self {
        let (socket, receiver) = watch::channel(None);
        let deadline = Instant::now() + reader_recovery::START_LIMIT;
        let rewind = Arc::new(rewind);
        let tasks = ReaderStream::ALL
            .into_iter()
            .map(|stream| {
                let (store, manager, health) = (store.clone(), manager.clone(), health.clone());
                let (receiver, rewind) = (receiver.clone(), rewind.clone());
                AbortOnDrop(tokio::spawn(async move {
                    reader_recovery::supervise(
                        &store,
                        &*rewind,
                        stream,
                        deadline,
                        || follow(receiver.clone(), stream, &store, &manager, &health),
                        || {
                            if stream == ReaderStream::Event {
                                super::run_events(&manager)
                                    .detached("rewinding the bus event reader");
                            }
                        },
                    )
                    .await;
                }))
            })
            .collect();
        Self {
            socket,
            _tasks: tasks,
        }
    }

    pub(super) fn connected(
        &self,
        bus: &BusClient,
        tracker: Arc<TemplateTracker>,
        handoff: Option<&handoff::PassSchedule>,
    ) -> Result<(), String> {
        let specs = if handoff.is_some() {
            federation_consumer_specs(&bus.account, CORE_MODULE_ID)
                .map_err(|error| error.to_string())?
                .into_iter()
                .map(|spec| spec.consumer)
                .collect()
        } else {
            Vec::new()
        };
        self.socket.send_replace(Some(Arc::new(Socket {
            bus: bus.clone(),
            tracker,
            handoff: specs,
            received: handoff.map(handoff::PassSchedule::received_signal),
            event_subjects: event_cursor::core_event_filter(&bus.account)?,
        })));
        Ok(())
    }

    pub(super) fn disconnected(&self) {
        self.socket.send_replace(None);
    }
}

async fn follow(
    mut socket: watch::Receiver<Option<Arc<Socket>>>,
    stream: ReaderStream,
    store: &Arc<AlfonsoCoreStore>,
    manager: &Arc<ManagerRuntime>,
    health: &health::SharedHealth,
) {
    loop {
        let current = socket.borrow_and_update().clone();
        let closed = if let Some(current) = current {
            tokio::select! {
                biased;
                changed = socket.changed() => changed.is_err(),
                () = read(&current, stream, store, manager, health) => unreachable!("module reader exited"),
            }
        } else {
            socket.changed().await.is_err()
        };
        if closed {
            return;
        }
    }
}

async fn read(
    socket: &Socket,
    stream: ReaderStream,
    store: &Arc<AlfonsoCoreStore>,
    manager: &Arc<ManagerRuntime>,
    health: &health::SharedHealth,
) {
    let names = socket.bus.account.streams();
    let handoff_stream = match stream {
        ReaderStream::Peer => &names.peer,
        ReaderStream::Wake => &names.wake,
        ReaderStream::Event => return read_events(socket, manager, health).await,
    };
    if let Some((spec, received)) = socket
        .handoff
        .iter()
        .find(|spec| &spec.stream == handoff_stream)
        .zip(socket.received.as_ref())
    {
        handoff::read_loop(
            async_nats::jetstream::new(socket.bus.connection.client()),
            store.clone(),
            socket.bus.account.account().to_owned(),
            spec.clone(),
            received.clone(),
        )
        .await;
    }
    // Accounts without federation have no module PEER or WAKE reader.
    std::future::pending().await
}

async fn read_events(
    socket: &Socket,
    manager: &Arc<ManagerRuntime>,
    health: &health::SharedHealth,
) {
    let bus = &socket.bus;
    let event_stream = &bus.account.streams().event;
    let context = async_nats::jetstream::new(bus.connection.client());
    let run_events = super::run_events(manager);
    loop {
        let next_bind = Instant::now() + Duration::from_secs(10);
        match event_cursor::NatsEventCursor::bind(
            context.clone(),
            event_stream,
            socket.event_subjects.clone(),
        )
        .await
        {
            Ok(cursor) => {
                health.lock().unwrap().event_feed.clear();
                run_events.attached();
                let _delivery = cursor
                    .supports_flow_version_changes(&bus.account)
                    .then(|| manager.flows.attach_revocation_delivery());
                let run = broca_run_events::run(
                    cursor,
                    run_events.clone(),
                    socket.tracker.clone(),
                    event_readers::Readers {
                        handler: manager.clone(),
                        cadence: manager.event_cadence.clone(),
                    },
                    bus.account.clone(),
                );
                let lag = async {
                    let mut tick = time::interval(Duration::from_secs(10));
                    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
                    loop {
                        tick.tick().await;
                        match module_reader(bus, event_stream).await {
                            Ok(consumer) => {
                                let info = consumer.cached_info();
                                run_events.set_lag(info.num_pending, info.num_ack_pending);
                            }
                            Err(error) => {
                                tracing::debug!(%error, "bus.broca_run_events.lag_unavailable")
                            }
                        }
                    }
                };
                let result = tokio::select! {
                    result = AssertUnwindSafe(run).catch_unwind() => result,
                    _ = lag => unreachable!("lag polling exited"),
                };
                match result {
                    Ok(reason) => {
                        health
                            .lock()
                            .unwrap()
                            .event_feed
                            .failed(std::time::Instant::now());
                        run_events.detached(reason);
                    }
                    Err(_) => run_events.detached("run event reader panicked"),
                }
            }
            Err(error) => {
                health
                    .lock()
                    .unwrap()
                    .event_feed
                    .failed(std::time::Instant::now());
                run_events.detached(format!("run event durable bind refused: {error}"));
            }
        }
        time::sleep_until(next_bind).await;
    }
}
