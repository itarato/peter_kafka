use std::collections::{BTreeMap, HashMap};

use log::debug;
use tokio::net::TcpStream;

use crate::{
    cluster_metadata::ClusterMetadata,
    common::{ERR_CODE_UNSUPPORTED_VERSION, Error},
    network::{RequestBody, RequestV2, Response, ResponseBody},
};

pub(crate) struct Engine {
    cluster_metadata: Option<ClusterMetadata>,
}

impl Engine {
    pub(crate) fn new(cluster_metadata: Option<ClusterMetadata>) -> Self {
        Self { cluster_metadata }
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
            RequestBody::FetchV16(_) => self.execute_fetch_v16(req).await?,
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

        let mut topic_data = BTreeMap::new();
        for topic in topics {
            topic_data.insert(topic.clone(), None);
        }

        if let Some(cm) = &self.cluster_metadata {
            let topics_info = cm.topic_info();
            for (_topic_uuid, topic_info) in topics_info {
                if !topic_data.contains_key(&topic_info.topic_record.name) {
                    continue;
                }

                let key = topic_info.topic_record.name.clone();
                *topic_data.get_mut(&key).unwrap() = Some(topic_info);
            }
        }

        Ok(Response::new(
            crate::network::ResponseHeader::V1(req.correlation_id),
            ResponseBody::DescribeTopicPartitionsV0 { topics: topic_data },
        ))
    }

    async fn execute_fetch_v16(&self, req: RequestV2) -> Result<Response, Error> {
        let RequestBody::FetchV16(fetch) = req.body else {
            unreachable!()
        };

        let existing_topics = if let Some(cm) = &self.cluster_metadata {
            let topics_info = cm.topic_info();
            topics_info.keys().cloned().collect()
        } else {
            vec![]
        };

        Ok(Response::new(
            crate::network::ResponseHeader::V1(req.correlation_id),
            ResponseBody::FetchV16(fetch, existing_topics),
        ))
    }
}
