use std::{
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
};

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
            RequestBody::ProduceV11(_) => self.execute_produce_v11(req).await?,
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

        let mut existing_topics = vec![];
        let mut log_bytes: HashMap<[u8; 16], HashMap<i32, Vec<u8>>> = HashMap::new();

        if let Some(cm) = &self.cluster_metadata {
            let topics_info = cm.topic_info();
            existing_topics = topics_info.keys().cloned().collect();

            for topic in &fetch.topics {
                if let Some(topic_info) = cm.topic_info().get(&topic.topic_id) {
                    let mut partition_bytes = HashMap::new();

                    for partition in &topic.partitions {
                        let log_filename = format!(
                            "/tmp/kraft-combined-logs/{}-{}/00000000000000000000.log",
                            topic_info.topic_record.name, partition,
                        );
                        let mut log_file = std::fs::File::open(log_filename).unwrap();
                        let mut bytes = vec![];
                        log_file.read_to_end(&mut bytes).unwrap();

                        partition_bytes.insert(*partition, bytes);
                    }

                    log_bytes.insert(topic.topic_id.clone(), partition_bytes);
                }
            }
        }

        Ok(Response::new(
            crate::network::ResponseHeader::V1(req.correlation_id),
            ResponseBody::FetchV16(fetch, existing_topics, log_bytes),
        ))
    }

    async fn execute_produce_v11(&self, req: RequestV2) -> Result<Response, Error> {
        let RequestBody::ProduceV11(topic_partitions) = req.body else {
            unreachable!()
        };

        let mut existing_topics_info = HashMap::new();
        if let Some(cm) = &self.cluster_metadata {
            existing_topics_info = cm.topic_info_by_topic_names();

            for (topic_name, topic_data) in &topic_partitions.topics {
                let existing_partitions =
                    if let Some(existing_topic_info) = existing_topics_info.get(topic_name) {
                        existing_topic_info
                            .partition_records
                            .iter()
                            .map(|partition_record| partition_record.id)
                            .collect::<Vec<_>>()
                    } else {
                        continue;
                    };

                for (partition_index, record) in &topic_data.partition_data {
                    if !existing_partitions.contains(partition_index) {
                        continue;
                    }

                    let log_filename = format!(
                        "/tmp/kraft-combined-logs/{}-{}/00000000000000000000.log",
                        topic_name, partition_index,
                    );
                    let mut log_file = std::fs::File::create(log_filename).unwrap();
                    log_file.write_all(record).unwrap();
                }
            }
        }

        Ok(Response::new(
            crate::network::ResponseHeader::V1(req.correlation_id),
            ResponseBody::ProduceV11(topic_partitions, existing_topics_info),
        ))
    }
}
