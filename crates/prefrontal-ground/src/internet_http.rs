//! TLS settings shared by the clients that make public internet requests.

use std::sync::Arc;

pub(crate) fn client_builder() -> Result<reqwest::ClientBuilder, rustls::Error> {
    // Choose AWS-LC explicitly because the ring provider is also linked.
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut tls = cortexkit_tls::client_config(Arc::new(provider))?;
    // Preconfigured TLS bypasses reqwest's ALPN setup. This build enables only HTTP/1.1.
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(reqwest::Client::builder().use_preconfigured_tls(tls))
}

#[cfg(test)]
mod tests;
