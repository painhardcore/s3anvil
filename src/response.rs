use aws_sdk_s3::Client;
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::BeforeDeserializationInterceptorContextRef},
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::config_bag::ConfigBag;
use serde::Serialize;
use std::cell::RefCell;
tokio::task_local! {
    static RESPONSE: RefCell<Response>;
}

#[derive(Default, Debug, Serialize)]
pub struct Response {
    request_id: Option<String>,
    pub http_status: Option<u16>,
}

#[derive(Debug)]
struct Capture;

impl Intercept for Capture {
    fn name(&self) -> &'static str {
        "S3Response"
    }
    fn read_after_transmit(
        &self,
        ctx: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let response = ctx.response();
        let _ = RESPONSE.try_with(|slot| {
            slot.replace(Response {
                request_id: response
                    .headers()
                    .get("x-amz-request-id")
                    .map(|id| crate::diagnostic::clean(id.to_owned())),
                http_status: Some(response.status().as_u16()),
            });
        });
        Ok(())
    }
}

pub fn client(client: Client) -> Client {
    Client::from_conf(client.config().to_builder().interceptor(Capture).build())
}

pub async fn capture<T>(request: impl Future<Output = T>) -> (T, Response) {
    RESPONSE
        .scope(RefCell::default(), async {
            let result = request.await;
            (result, RESPONSE.with(RefCell::take))
        })
        .await
}
