//! Core's connection to the vault (Claustrum).
//!
//! The vault serves core its keys by the module that opened the connection. The
//! SDK proves that through the module's registration. The vault client can also
//! open a connection by itself, with `ClaustrumCredentialResolver::new`, but
//! that one shows the launch nonce instead. With Settings protection on there is
//! no nonce, so every call would be refused, and a process that has shown its
//! nonce is restarted when a person turns the protection on.

use std::path::PathBuf;
use std::sync::Arc;

use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialPublicKey, CredentialResolver, CredentialResolverError,
    CredentialResolverFuture, CredentialSeal, NextPushSenderKey, PushSenderKey, ResolvedCredential,
    SealRequest, SenderKeyRetirement,
};
use subc_client_rs::{ConsumerOptions, SubcConsumer};
use tokio::sync::OnceCell;

/// One connection, shared by everything that asks the vault for a key.
pub fn resolver(connection_file: PathBuf) -> Arc<dyn CredentialResolver> {
    Arc::new(VaultConnection::new(connection_file))
}

/// Connects at the first call, because core builds its parts before it has
/// registered. A failed attempt is made again at the next call; after that the
/// SDK reconnects by itself.
///
/// It passes on only the calls that core makes. The others keep the trait's
/// answer, which is that the vault is unavailable.
pub struct VaultConnection {
    connection_file: PathBuf,
    resolver: OnceCell<ClaustrumCredentialResolver>,
}

impl VaultConnection {
    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            connection_file,
            resolver: OnceCell::new(),
        }
    }

    async fn resolver(&self) -> Result<&ClaustrumCredentialResolver, CredentialResolverError> {
        self.resolver
            .get_or_try_init(|| async {
                SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                    .await
                    .map(|consumer| ClaustrumCredentialResolver::with_consumer(Arc::new(consumer)))
                    .map_err(|error| CredentialResolverError::transport(error.to_string()))
            })
            .await
    }
}

impl CredentialResolver for VaultConnection {
    fn resolve<'a>(
        &'a self,
        raw_handle: &'a str,
        min_ttl_ms: Option<u64>,
        force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            self.resolver()
                .await?
                .resolve(raw_handle, min_ttl_ms, force_refresh)
                .await
        })
    }

    fn get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move { self.resolver().await?.get_scoped(credential_id).await })
    }

    fn public_key<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<CredentialPublicKey, CredentialResolverError>> {
        Box::pin(async move { self.resolver().await?.public_key(credential_id).await })
    }

    fn seal<'a>(
        &'a self,
        request: SealRequest<'a>,
    ) -> CredentialResolverFuture<'a, Result<CredentialSeal, CredentialResolverError>> {
        Box::pin(async move { self.resolver().await?.seal(request).await })
    }

    fn push_sender_keys(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Vec<PushSenderKey>, CredentialResolverError>> {
        Box::pin(async move { self.resolver().await?.push_sender_keys().await })
    }

    fn push_sender_key_next(
        &self,
    ) -> CredentialResolverFuture<'_, Result<NextPushSenderKey, CredentialResolverError>> {
        Box::pin(async move { self.resolver().await?.push_sender_key_next().await })
    }

    fn push_sender_key_retire<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<SenderKeyRetirement, CredentialResolverError>> {
        Box::pin(async move {
            self.resolver()
                .await?
                .push_sender_key_retire(credential_id)
                .await
        })
    }
}
