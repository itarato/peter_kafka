use log::debug;
use tokio::net::TcpStream;

use crate::{
    common::{ERR_CODE_UNSUPPORTED_VERSION, Error},
    network::{RequestV2, ResponseBody, ResponseV0},
};

pub(crate) struct Engine {}

impl Engine {
    pub(crate) fn new() -> Self {
        Self {}
    }

    pub(crate) async fn execute(
        &self,
        req: RequestV2,
        stream: &mut TcpStream,
    ) -> Result<(), Error> {
        debug!("Executing request: {:?}", req);

        match req.api_key {
            18 => self.execute_api_version(req, stream).await,
            other => Err(format!("Unsupported API KEY: {}", other).into()),
        }
    }

    async fn execute_api_version(
        &self,
        req: RequestV2,
        stream: &mut TcpStream,
    ) -> Result<(), Error> {
        let error_code = if (0..=4).contains(&req.api_version) {
            0
        } else {
            ERR_CODE_UNSUPPORTED_VERSION
        };

        let respone = ResponseV0::new(req.correlation_id, ResponseBody::ApiVersionV4(error_code));
        respone.write_to_stream(stream).await
    }
}
