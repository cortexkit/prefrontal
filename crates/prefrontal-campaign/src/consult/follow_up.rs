use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use serde_json::Value;

use prefrontal_base::aft_direct::AftDirectError;

pub trait AftFollowUpClient {
    fn call<'a>(
        &'a self,
        root: &'a Path,
        session: &'a str,
        tool: &'a str,
        arguments: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, AftDirectError>> + Send + 'a>>;
}
