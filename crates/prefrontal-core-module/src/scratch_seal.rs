use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cortexkit_claustrum_client::{
    decode_fleet_epoch_open_reply, FleetEpochOpenRequest, FleetEpochOpenResult, FleetEpochSeal,
    FleetEpochSealRequest, Secret,
};
use prefrontal_base::bus::room_hub::RoomHubSeal;
use prefrontal_core_store::room_hub::{HubRoomClear, HubRoomRecord};
use rand_core::{OsRng, RngCore};

const EPOCH: u32 = 1;
const KEY: [u8; 32] = [42; 32];
const TAG_BYTES: usize = 16;

/// A sizing double, not a fleet cipher or a vault client. The production codec
/// still builds the envelope, with a 24-byte nonce and 16 bytes of seal overhead.
pub struct ScratchSeal;

#[derive(serde::Deserialize)]
struct Envelope {
    clear: HubRoomClear,
    nonce: String,
    ciphertext: String,
}

impl ScratchSeal {
    /// Decode the stored wire envelope rather than trusting the publisher's record.
    pub fn inspect(
        &self,
        wire: &[u8],
    ) -> Result<(HubRoomClear, HubRoomRecord), Box<dyn std::error::Error + Send + Sync>> {
        let Envelope {
            clear,
            nonce,
            ciphertext,
        } = serde_json::from_slice(wire)?;
        let nonce = URL_SAFE_NO_PAD.decode(nonce)?;
        let ciphertext = URL_SAFE_NO_PAD.decode(ciphertext)?;
        let plaintext = open(FleetEpochOpenRequest {
            epoch: clear.epoch,
            nonce: &nonce,
            ciphertext: &ciphertext,
            aad: &serde_json::to_vec(&clear)?,
        })
        .ok_or("scratch envelope authentication failed")?;
        let record: HubRoomRecord =
            serde_json::from_slice(&plaintext).map_err(|_| "invalid scratch room record")?;
        if !record.matches_clear(&clear) {
            return Err("scratch room record disagrees with its envelope".into());
        }
        Ok((clear, record))
    }
}

fn xor_mask(bytes: &[u8], nonce: &[u8]) -> Vec<u8> {
    let mut bytes_out = vec![0; bytes.len()];
    blake3::Hasher::new_keyed(&KEY)
        .update(b"room rehearsal mask")
        .update(nonce)
        .finalize_xof()
        .fill(&mut bytes_out);
    for (dst, src) in bytes_out.iter_mut().zip(bytes) {
        *dst ^= src;
    }
    bytes_out
}

fn tag(nonce: &[u8], aad: &[u8], ciphertext: &[u8]) -> blake3::Hash {
    blake3::Hasher::new_keyed(&KEY)
        .update(b"room rehearsal tag")
        .update(nonce)
        .update(&(aad.len() as u64).to_le_bytes())
        .update(aad)
        .update(ciphertext)
        .finalize()
}

fn open(request: FleetEpochOpenRequest<'_>) -> Option<Vec<u8>> {
    if request.epoch != EPOCH || request.nonce.len() != 24 {
        return None;
    }
    let (ciphertext, stored) = request
        .ciphertext
        .split_at_checked(request.ciphertext.len().checked_sub(TAG_BYTES)?)?;
    let expected = tag(request.nonce, request.aad, ciphertext);
    (stored == &expected.as_bytes()[..TAG_BYTES]).then(|| xor_mask(ciphertext, request.nonce))
}

#[async_trait]
impl RoomHubSeal for ScratchSeal {
    async fn seal(
        &self,
        request: FleetEpochSealRequest<'_>,
    ) -> std::result::Result<FleetEpochSeal, String> {
        let mut nonce = [0; 24];
        OsRng
            .try_fill_bytes(&mut nonce)
            .map_err(|error| error.to_string())?;
        let mut ciphertext = xor_mask(request.plaintext.expose(), &nonce);
        let auth = tag(&nonce, request.aad, &ciphertext);
        ciphertext.extend_from_slice(&auth.as_bytes()[..TAG_BYTES]);
        Ok(FleetEpochSeal {
            epoch: EPOCH,
            nonce,
            ciphertext,
        })
    }

    async fn open(&self, request: FleetEpochOpenRequest<'_>) -> FleetEpochOpenResult {
        open(request).map(Secret::new).map_or_else(
            || decode_fleet_epoch_open_reply(br#"{"result":{"error":{"code":"fleet_epoch_open_failed","class":"permanent"}}}"#),
            Ok,
        )
    }
}
