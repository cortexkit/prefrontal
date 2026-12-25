//! What the clients that make public internet requests share: whose certificates
//! they accept, and the proxy that is set on the computer.

use std::sync::Arc;

use cortexkit_tls::proxy::{for_target, Proxy, ProxyError};

pub(crate) fn client_builder() -> Result<reqwest::ClientBuilder, rustls::Error> {
    // Choose AWS-LC explicitly because the ring provider is also linked.
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut tls = cortexkit_tls::client_config(Arc::new(provider))?;
    // Preconfigured TLS bypasses reqwest's ALPN setup. This build enables only HTTP/1.1.
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let proxy = reqwest::Proxy::custom(|url| Some(proxy_for(url)?.url()));
    Ok(reqwest::Client::builder()
        .use_preconfigured_tls(tls)
        .proxy(proxy))
}

fn proxy_for(url: &reqwest::Url) -> Option<Proxy> {
    for_target(url.scheme(), url.host_str()?, url.port_or_known_default()?)
}

/// What went wrong at the proxy between this computer and `error`'s address.
/// `None` when the proxy wasn't the reason. The error of a request says only
/// that it failed.
pub(crate) fn proxy_error(error: &reqwest::Error) -> Option<ProxyError> {
    let proxy = proxy_for(error.url()?)?;
    ProxyError::from_fault(&proxy, cortexkit_tls::fault(error))
}

#[cfg(test)]
mod tests;
