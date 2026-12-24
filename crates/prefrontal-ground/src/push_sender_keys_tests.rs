use crate::push_auth::lower_hex_bytes;

pub const MAC_SENDER_SK: &str = "1111111111111111111111111111111111111111111111111111111111111111";

pub const MAC_SENDER_PK: &str = "7b4e909bbe7ffe44c465a220037d608ee35897d31ef972f07f74892cb0f73f13";

pub fn bytes(hex_text: &str) -> Vec<u8> {
    lower_hex_bytes(hex_text).unwrap()
}
