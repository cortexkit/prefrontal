use super::{module_reader, BusClient, CredentialRoute, CORE_MODULE_ID};
use prefrontal_core_store::bus_reader_position::ReaderStream;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

const REWIND_CAPABILITY: &str = "module-reader-rewind/v1";

pub(crate) async fn confirmed_positions(bus: &BusClient) -> Vec<(ReaderStream, u64)> {
    futures_util::future::join_all(ReaderStream::ALL.map(|stream| async move {
        let names = bus.account.streams();
        let name = match stream {
            ReaderStream::Peer => &names.peer,
            ReaderStream::Wake => &names.wake,
            ReaderStream::Event => &names.event,
        };
        let consumer = module_reader(bus, name).await.ok()?;
        Some((stream, consumer.cached_info().ack_floor.stream_sequence))
    }))
    .await
    .into_iter()
    .flatten()
    .collect()
}

#[derive(Deserialize)]
pub(crate) struct RewindReply {
    pub outcome: String,
    pub previous_ack_floor: Option<u64>,
    pub from_seq: Option<u64>,
    #[serde(default)]
    pub lost: bool,
}

pub(crate) trait RewindRoute: Sync {
    fn declared(&self) -> impl std::future::Future<Output = Result<bool, String>> + Send;

    fn rewind(
        &self,
        stream: ReaderStream,
        after_seq: u64,
    ) -> impl std::future::Future<Output = Result<RewindReply, String>> + Send;
}

pub(crate) struct DaemonRewind(pub PathBuf);

fn rewind_declared(modules: &[Value]) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == "ckbus"
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|cap| cap == REWIND_CAPABILITY))
    })
}

impl RewindRoute for DaemonRewind {
    async fn declared(&self) -> Result<bool, String> {
        let reply = prefrontal_base::catalog_follower::read_daemon_catalog_reply(&self.0)
            .await
            .map_err(|error| error.message)?;
        Ok(rewind_declared(&reply.modules))
    }

    async fn rewind(&self, stream: ReaderStream, after_seq: u64) -> Result<RewindReply, String> {
        let durable = super::AccountNames::module_consumer_name(CORE_MODULE_ID)
            .map_err(|error| error.to_string())?;
        let route = CredentialRoute::connect(self.0.clone()).await?;
        let reply = route
            .call(
                "ckbus.module_reader_rewind",
                json!({"stream": stream.as_str(), "durable": durable, "after_seq": after_seq}),
            )
            .await?;
        serde_json::from_value(reply).map_err(|error| error.to_string())
    }
}
