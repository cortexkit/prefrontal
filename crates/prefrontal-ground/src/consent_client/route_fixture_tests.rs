//! Capture calls at the SDK boundary while keeping the card provider fixture reusable.
use super::*;

pub struct SdkCall {
    pub scope: Option<ScopeStamp>,
    pub options: CallOptions,
    pub body: Value,
}

struct CardConsumer {
    provider: Arc<dyn ConsentTransport>,
    scopes: Mutex<Vec<ScopeStamp>>,
    calls: Arc<Mutex<Vec<SdkCall>>>,
}

impl CardConsumer {
    async fn dispatch(
        &self,
        scope: Option<ScopeStamp>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(SdkCall {
            scope: scope.clone(),
            options: options.clone(),
            body: body.clone(),
        });
        assert!(options.consumer_identity.is_none());
        let response = self
            .provider
            .call("cingulate", scope.as_ref(), body)
            .await
            .map_err(CallError::Module)?;
        Ok(serde_json::to_vec(&response).unwrap())
    }
}

#[async_trait]
impl ConsentConsumer for CardConsumer {
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
        self.provider.catalog().await
    }

    async fn open_scoped(
        &self,
        open: &ScopedOpen,
        provider: &str,
        attributes: &ScopeAttributes,
        options: CallOptions,
    ) -> Result<RouteHandle, crate::route_open::RouteOpenFailure> {
        assert!(
            matches!(open.target(), RouteTarget::ManagementSurface { module_id } if module_id == "cingulate")
        );
        assert_eq!(provider, "cingulate");
        assert_eq!(open.identity().harness, CORE);
        assert!(options.consumer_identity.is_none());
        let selector = open.selector();
        let stamp = serde_json::from_value(json!({"owner":selector.owner,"ref":selector.scope_ref,
            "scope_epoch":selector.scope_epoch,"kind":"head","attributes":attributes,"owner_authorized":true})).unwrap();
        let mut scopes = self.scopes.lock().unwrap();
        scopes.push(stamp);
        Ok(RouteHandle::detached(
            u16::try_from(scopes.len()).unwrap(),
            1,
        ))
    }

    async fn request(
        &self,
        handle: &RouteHandle,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let scope = self.scopes.lock().unwrap()[handle.channel as usize - 1].clone();
        self.dispatch(Some(scope), body, options).await
    }

    async fn call(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        assert!(
            matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == "cingulate")
        );
        assert_eq!(identity.harness, CORE);
        self.dispatch(None, body, options).await
    }

    async fn close(&self, _handle: &RouteHandle) {}
}

pub fn production_transport(
    provider: Arc<dyn ConsentTransport>,
) -> (Arc<dyn ConsentTransport>, Arc<Mutex<Vec<SdkCall>>>) {
    let calls = Arc::new(Mutex::new(vec![]));
    let mut transport = SubcConsentTransport::new(PathBuf::from("unused-card-fixture"));
    let consumer: Arc<dyn ConsentConsumer> = Arc::new(CardConsumer {
        provider,
        scopes: Mutex::new(vec![]),
        calls: calls.clone(),
    });
    transport.connector = Some(Box::new(move || Ok(Arc::clone(&consumer))));
    (Arc::new(transport), calls)
}
