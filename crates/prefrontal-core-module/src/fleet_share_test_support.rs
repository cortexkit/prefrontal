use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use prefrontal_core_module::{
    fleet_share_client::{Client, HolderTarget, Peer, Route, Unavailable, BOARD_ITEM},
    BoxFuture,
};

use crate::{fleet_share, json, SharedStore, Value};

pub(crate) const BOX_ID: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FINGERPRINT: &str = "dddddddddddddddddddddddddddddddd";
const UNREACHABLE: &str = "cccccccccccccccccccccccccccccccc";

pub(crate) struct TestFleet {
    store: Option<SharedStore>,
    pub(crate) offline: AtomicBool,
    pub(crate) hang_board_items: AtomicBool,
    pub(crate) board_item_calls: AtomicUsize,
    pub(crate) board_item_started: tokio::sync::Notify,
    /// Runs once, while the next query is under way.
    pub(crate) during_query: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl TestFleet {
    pub(crate) fn new(store: Option<SharedStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            offline: AtomicBool::new(false),
            hang_board_items: AtomicBool::new(false),
            board_item_calls: AtomicUsize::new(0),
            board_item_started: tokio::sync::Notify::new(),
            during_query: Default::default(),
        })
    }

    pub(crate) fn client(self: &Arc<Self>) -> Arc<Client> {
        Arc::new(Client::with_ports(self.clone(), self.clone()))
    }
}

impl HolderTarget for TestFleet {
    fn paired(&self) -> BoxFuture<'_, Result<Vec<Peer>, Unavailable>> {
        Box::pin(async {
            Ok(if self.store.is_none() {
                Vec::new()
            } else {
                vec![
                    Peer {
                        fingerprint: FINGERPRINT.into(),
                        box_id: Some(BOX_ID.into()),
                        name: "Home".into(),
                    },
                    Peer {
                        fingerprint: UNREACHABLE.into(),
                        box_id: None,
                        name: "Other".into(),
                    },
                ]
            })
        })
    }
}

impl Route for TestFleet {
    fn query<'a>(
        &'a self,
        fingerprint: &'a str,
        method: &'static str,
        params: Value,
    ) -> BoxFuture<'a, Result<Value, Unavailable>> {
        Box::pin(async move {
            let change = self.during_query.lock().unwrap().take();
            if let Some(change) = change {
                change();
            }
            if self.offline.load(Ordering::Relaxed) || fingerprint == UNREACHABLE {
                return Err(Unavailable::Offline);
            }
            assert_eq!(
                fingerprint, FINGERPRINT,
                "route by paired fingerprint, not holder box or display name"
            );
            if method == BOARD_ITEM {
                self.board_item_calls.fetch_add(1, Ordering::Relaxed);
                self.board_item_started.notify_one();
                if self.hang_board_items.load(Ordering::Relaxed) {
                    std::future::pending::<()>().await;
                }
            }
            let store = self
                .store
                .as_ref()
                .expect("only listed peers may be queried");
            fleet_share::read(store, method, params).map_err(|error| panic!("{}", json!(error)))
        })
    }
}
