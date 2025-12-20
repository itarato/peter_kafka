use log::debug;
use tokio::net::TcpStream;

use crate::{
    common::{ERR_CODE_UNSUPPORTED_VERSION, Error},
    network::{RequestBody, RequestV2, Response, ResponseBody},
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

        let response = match req.body {
            RequestBody::ApiVersionsV4 => self.execute_api_version_v4(req).await?,
            RequestBody::ApiVersionsUnknownVersion => {
                self.execute_api_version_unknown_version(req).await?
            }
            RequestBody::DescribeTopicPartitionsV0(_) => {
                self.execute_describe_topic_partitions(req).await?
            }
        };

        response.write_to_stream(stream).await
    }

    async fn execute_api_version_v4(&self, req: RequestV2) -> Result<Response, Error> {
        Ok(Response::new(
            crate::network::ResponseHeader::V0(req.correlation_id),
            ResponseBody::ApiVersionsV4(0),
        ))
    }

    async fn execute_api_version_unknown_version(&self, req: RequestV2) -> Result<Response, Error> {
        Ok(Response::new(
            crate::network::ResponseHeader::V0(req.correlation_id),
            ResponseBody::ApiVersionsV4(ERR_CODE_UNSUPPORTED_VERSION),
        ))
    }

    async fn execute_describe_topic_partitions(&self, req: RequestV2) -> Result<Response, Error> {
        let RequestBody::DescribeTopicPartitionsV0(topics) = req.body else {
            unreachable!();
        };

        Ok(Response::new(
            crate::network::ResponseHeader::V1(req.correlation_id),
            ResponseBody::DescribeTopicPartitionsV0(topics),
        ))
    }
}
