//! The parts that seal and send phone alerts, and the care of the keys they
//! are sealed with.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use cortexkit_claustrum_client::ClaustrumCredentialResolver;
use prefrontal_core_store::AlfonsoCoreStore;

use crate::callosum_consumer::LazyCallosumPushDeviceConsumer;
use crate::catalog_follower::CatalogSlot;
use crate::manager_runtime::ManagerRuntime;
use crate::push_auth::announced::CatalogAnnouncements;
use crate::push_auth::{PushAuth, ResolverSenderKeyVault};
use crate::push_sender::{PushSender, SharedPushTransport};

pub(crate) type PhonePushSender = PushSender<SharedPushTransport>;

/// The sealing authority and the sender for the daemon behind
/// `connection_file`. `catalog` is the catalog the whole process follows.
pub(crate) fn connect(
    connection_file: &Path,
    store: &Arc<AlfonsoCoreStore>,
    catalog: CatalogSlot,
) -> (Arc<PushAuth>, Arc<PhonePushSender>) {
    let connection_file = connection_file.to_path_buf();
    let devices = Arc::new(LazyCallosumPushDeviceConsumer::new(
        connection_file.clone(),
        Arc::clone(store),
    ));
    // Sender keys are read and used under core's own launch-nonce consumer
    // identity, which holds exact read and seal grants on them.
    let vault =
        ClaustrumCredentialResolver::new(connection_file.clone(), prefrontal_core::MODULE_ID);
    let auth = PushAuth::new(
        Arc::clone(store),
        Arc::new(ResolverSenderKeyVault(Arc::new(vault))),
    )
    .with_announcements(Arc::new(CatalogAnnouncements::new(
        connection_file,
        catalog,
    )));
    let auth = Arc::new(auth);
    let sender = PushSender::with_authority(
        SharedPushTransport::new(devices.clone()),
        devices,
        auth.clone(),
    );
    (auth, Arc::new(sender))
}

impl ManagerRuntime {
    /// Look after the sender keys on a task of their own: it can wait for the
    /// vault and for the list of paired phones.
    pub(crate) fn spawn_sender_key_care(self: &Arc<Self>, now: i64) {
        if self.sender_key_care_in_flight.swap(true, Ordering::SeqCst) {
            return;
        }
        let runtime = Arc::clone(self);
        tokio::spawn(async move {
            runtime
                .push_auth
                .tend_sender_keys(runtime.push_sender.targets_lookup(), now)
                .await;
            runtime
                .sender_key_care_in_flight
                .store(false, Ordering::SeqCst);
        });
    }
}
