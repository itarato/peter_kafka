use std::collections::{BTreeMap, HashMap};

use anyhow::Context;
use log::error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{
    cluster_metadata::TopicInfo,
    common::{
        API_KEY_API_VERSIONS, API_KEY_DESCRIBE_TOPIC_PARTITIONS, API_KEY_FETCH, API_KEY_PRODUCE,
        ByteReader, ERR_CODE_UNKNOWN_TOPIC_ID, ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION, Error,
        Primitive,
    },
};

#[derive(Debug)]
pub(crate) struct ReqFetchTopic {
    pub(crate) topic_id: [u8; 16],
    pub(crate) partitions: Vec<i32>,
}

#[derive(Debug)]
pub(crate) struct ReqFetch {
    pub(crate) topics: Vec<ReqFetchTopic>,
}

#[derive(Debug)]
pub(crate) struct ReqProduceTopicData {
    pub(crate) partition_data: HashMap<i32, Vec<u8>>,
}

#[derive(Debug)]
pub(crate) struct ReqProduce {
    pub(crate) topics: HashMap<String, ReqProduceTopicData>,
}

#[derive(Debug)]
pub(crate) enum RequestBody {
    ApiVersionsV4,
    ApiVersionsUnknownVersion,
    DescribeTopicPartitionsV0(Vec<String> /* Topic names */),
    FetchV16(ReqFetch),
    ProduceV11(ReqProduce),
}

#[derive(Debug)]
pub(crate) struct RequestV2 {
    _api_key: i16,
    _api_version: i16,
    pub(crate) correlation_id: i32,
    _client_id: Option<String>,
    pub(crate) body: RequestBody,
}

impl RequestV2 {
    fn new(
        _api_key: i16,
        _api_version: i16,
        correlation_id: i32,
        _client_id: Option<String>,
        body: RequestBody,
    ) -> Self {
        Self {
            _api_key,
            _api_version,
            correlation_id,
            _client_id,
            body,
        }
    }
}

pub(crate) enum ResponseHeader {
    V0(i32 /* Correlation ID */),
    V1(i32 /* Correlation ID */),
}

impl ResponseHeader {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::V0(correlation_id) => correlation_id.to_be_bytes().to_vec(),
            Self::V1(correlation_id) => {
                let mut bytes = correlation_id.to_be_bytes().to_vec();
                bytes.push(0); // Tag buffer (empty).
                bytes
            }
        }
    }
}

pub(crate) enum ResponseBody {
    ApiVersionsV4(i16 /* Error code */),
    DescribeTopicPartitionsV0 {
        topics: BTreeMap<String, Option<TopicInfo>>,
    },
    FetchV16(
        ReqFetch,
        Vec<[u8; 16]>,                            /* Existing topics */
        HashMap<[u8; 16], HashMap<i32, Vec<u8>>>, /* Raw record bytes (???) */
    ),
    ProduceV11(
        ReqProduce,
        HashMap<String, TopicInfo>, /* existing topics data */
    ),
}

impl ResponseBody {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::ApiVersionsV4(error_code) => {
                // ApiVersions Response (Version: 4) => error_code [api_keys] throttle_time_ms _tagged_fields
                //   error_code => INT16
                //   api_keys => api_key min_version max_version _tagged_fields
                //     api_key => INT16
                //     min_version => INT16
                //     max_version => INT16
                //   throttle_time_ms => INT32
                Primitive::Sequence(vec![
                    Primitive::Int16(*error_code), // error_code
                    Primitive::Array(vec![
                        Primitive::Sequence(vec![
                            Primitive::Int16(API_KEY_API_VERSIONS), // api_key
                            Primitive::Int16(0),                    // min_version
                            Primitive::Int16(4),                    // max_version
                            Primitive::NullArray,                   // _tagged_fields
                        ]),
                        Primitive::Sequence(vec![
                            Primitive::Int16(API_KEY_DESCRIBE_TOPIC_PARTITIONS), // api_key
                            Primitive::Int16(0),                                 // min_version
                            Primitive::Int16(1),                                 // max_version
                            Primitive::NullArray,                                // _tagged_fields
                        ]),
                        Primitive::Sequence(vec![
                            Primitive::Int16(API_KEY_FETCH), // api_key
                            Primitive::Int16(16),            // min_version
                            Primitive::Int16(16),            // max_version
                            Primitive::NullArray,            // _tagged_fields
                        ]),
                        Primitive::Sequence(vec![
                            Primitive::Int16(API_KEY_PRODUCE), // api_key
                            Primitive::Int16(11),              // min_version
                            Primitive::Int16(11),              // max_version
                            Primitive::NullArray,              // _tagged_fields
                        ]),
                    ]),
                    Primitive::Int32(0),  // throttle_time_ms
                    Primitive::NullArray, // _tagged_fields
                ])
                .to_be_bytes()
            }
            Self::DescribeTopicPartitionsV0 { topics } => {
                // DescribeTopicPartitions Response (Version: 0) => throttle_time_ms [topics] next_cursor _tagged_fields
                //   throttle_time_ms => INT32
                //   topics => error_code name topic_id is_internal [partitions] topic_authorized_operations _tagged_fields
                //     error_code => INT16
                //     name => COMPACT_NULLABLE_STRING
                //     topic_id => UUID
                //     is_internal => BOOLEAN
                //     partitions => error_code partition_index leader_id leader_epoch [replica_nodes] [isr_nodes] [eligible_leader_replicas] [last_known_elr] [offline_replicas] _tagged_fields
                //       error_code => INT16
                //       partition_index => INT32
                //       leader_id => INT32
                //       leader_epoch => INT32
                //       replica_nodes => INT32
                //       isr_nodes => INT32
                //       eligible_leader_replicas => INT32
                //       last_known_elr => INT32
                //       offline_replicas => INT32
                //     topic_authorized_operations => INT32
                //   next_cursor => topic_name partition_index _tagged_fields
                //     topic_name => COMPACT_STRING
                //     partition_index => INT32
                let mut output_topics = vec![];

                for (topic_name, topic_info) in topics {
                    match topic_info {
                        Some(info) => {
                            let partitions = info
                                .partition_records
                                .iter()
                                .map(|partition_record| {
                                    Primitive::Sequence(vec![
                                        Primitive::Int16(0),                             //       error_code => INT16
                                        Primitive::Int32(partition_record.id), //       partition_index => INT32
                                        Primitive::Int32(partition_record.leader_id), //       leader_id => INT32
                                        Primitive::Int32(partition_record.leader_epoch), //       leader_epoch => INT32
                                        Primitive::Array(
                                            partition_record
                                                .replica_nodes
                                                .iter()
                                                .map(|replica| Primitive::Int32(*replica))
                                                .collect(),
                                        ), //       replica_nodes => INT32
                                        Primitive::Array(
                                            partition_record
                                                .in_sync_replica_nodes
                                                .iter()
                                                .map(|replica| Primitive::Int32(*replica))
                                                .collect(),
                                        ), //       isr_nodes => INT32
                                        Primitive::Array(vec![]), //       eligible_leader_replicas => INT32
                                        Primitive::Array(vec![]), //       last_known_elr => INT32
                                        Primitive::Array(vec![]), //       offline_replicas => INT32
                                        Primitive::NullArray,     // _tagged_fields
                                    ])
                                })
                                .collect();

                            output_topics.push(Primitive::Sequence(vec![
                                Primitive::Int16(0),                                        // error_code
                                Primitive::CompactNullableString(Some(topic_name.clone())), // name
                                Primitive::Uuid(info.topic_record.uuid), // topic_id
                                Primitive::Boolean(false),               // is_internal
                                Primitive::Array(partitions),            // partitions
                                Primitive::Int32(0), // topic_authorized_operations
                                Primitive::NullArray, // _tagged_fields
                            ]));
                        }
                        None => output_topics.push(Primitive::Sequence(vec![
                            Primitive::Int16(ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION), // error_code
                            Primitive::CompactNullableString(Some(topic_name.clone())), // name
                            Primitive::Uuid([0; 16]),                              // topic_id
                            Primitive::Boolean(false),                             // is_internal
                            Primitive::Array(vec![]),                              // partitions
                            Primitive::Int32(0),  // topic_authorized_operations
                            Primitive::NullArray, // _tagged_fields
                        ])),
                    }
                }

                Primitive::Sequence(vec![
                    Primitive::Int32(0),             // throttle_time_ms
                    Primitive::Array(output_topics), // topics
                    Primitive::Null,                 // next_cursor
                    Primitive::NullArray,            // _tagged_fields
                ])
                .to_be_bytes()
            }
            Self::FetchV16(fetch, existing_topics, log_bytes) => {
                // Fetch Response (Version: 16) => throttle_time_ms error_code session_id [responses] _tagged_fields
                //   throttle_time_ms => INT32
                //   error_code => INT16
                //   session_id => INT32
                //   responses => topic_id [partitions] _tagged_fields
                //     topic_id => UUID
                //     partitions => partition_index error_code high_watermark last_stable_offset log_start_offset [aborted_transactions] preferred_read_replica records _tagged_fields
                //       partition_index => INT32
                //       error_code => INT16
                //       high_watermark => INT64
                //       last_stable_offset => INT64
                //       log_start_offset => INT64
                //       aborted_transactions => producer_id first_offset _tagged_fields
                //         producer_id => INT64
                //         first_offset => INT64
                //       preferred_read_replica => INT32
                //       records => COMPACT_RECORDS
                let responses = fetch
                    .topics
                    .iter()
                    .map(|topic| {
                        let empty_topic_log_bytes = HashMap::new();
                        let topic_log_bytes = log_bytes
                            .get(&topic.topic_id)
                            .unwrap_or(&empty_topic_log_bytes);

                        let partitions = topic
                            .partitions
                            .iter()
                            .map(|partition| {
                                let empty_partition_bytes = vec![];
                                let partition_bytes = topic_log_bytes
                                    .get(partition)
                                    .unwrap_or(&empty_partition_bytes);

                                let error_code = if existing_topics.contains(&topic.topic_id) {
                                    0
                                } else {
                                    ERR_CODE_UNKNOWN_TOPIC_ID
                                };

                                Primitive::Sequence(vec![
                                    Primitive::Int32(*partition),                         // partition_index
                                    Primitive::Int16(error_code), // error_code
                                    Primitive::Int64(0),          // high_watermark
                                    Primitive::Int64(0),          // last_stable_offset
                                    Primitive::Int64(0),          // log_start_offset
                                    Primitive::Array(vec![]),     // aborted_transactions
                                    Primitive::Int32(0),          // preferred_read_replica
                                    Primitive::UVarint(partition_bytes.len() as u64 + 1), // records length
                                    Primitive::RawBytes(partition_bytes.clone()),         // records
                                    Primitive::NullArray, // _tagged_fields
                                ])
                            })
                            .collect();

                        Primitive::Sequence(vec![
                            Primitive::Uuid(topic.topic_id), // topic_id
                            Primitive::Array(partitions),    // partitions
                            Primitive::NullArray,            // _tagged_fields
                        ])
                    })
                    .collect();

                Primitive::Sequence(vec![
                    Primitive::Int32(0),         // throttle_time_ms
                    Primitive::Int16(0),         // error_code
                    Primitive::Int32(0),         // session_id
                    Primitive::Array(responses), // responses
                    Primitive::NullArray,        // _tagged_fields
                ])
                .to_be_bytes()
            }
            Self::ProduceV11(topic_partitions, existing_topics_data) => {
                // Produce Response (Version: 11) => [responses] throttle_time_ms _tagged_fields
                //   responses => name [partition_responses] _tagged_fields
                //     name => COMPACT_STRING
                //     partition_responses => index error_code base_offset log_append_time_ms log_start_offset [record_errors] error_message _tagged_fields
                //       index => INT32
                //       error_code => INT16
                //       base_offset => INT64
                //       log_append_time_ms => INT64
                //       log_start_offset => INT64
                //       record_errors => batch_index batch_index_error_message _tagged_fields
                //         batch_index => INT32
                //         batch_index_error_message => COMPACT_NULLABLE_STRING
                //       error_message => COMPACT_NULLABLE_STRING
                //   throttle_time_ms => INT32

                let responses = topic_partitions
                    .topics
                    .iter()
                    .map(|(topic_name, partitions)| {
                        let recognized_partitions = existing_topics_data
                            .get(topic_name)
                            .map(|topic_info| {
                                topic_info
                                    .partition_records
                                    .iter()
                                    .map(|partition_record| partition_record.id)
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or(vec![]);

                        let partition_data_list = partitions
                            .partition_data
                            .keys()
                            .map(|id| {
                                if recognized_partitions.contains(id) {
                                    Primitive::Sequence(vec![
                                        Primitive::Int32(*id),                  // index
                                        Primitive::Int16(0),                    // error_code
                                        Primitive::Int64(0),                    // base_offset
                                        Primitive::Int64(-1), // log_append_time_ms
                                        Primitive::Int64(0),  // log_start_offset
                                        Primitive::Array(vec![]), // record_erorrs
                                        Primitive::CompactNullableString(None), // error_message
                                        Primitive::NullArray, // _tagged_fields
                                    ])
                                } else {
                                    Primitive::Sequence(vec![
                                        Primitive::Int32(*id),                                 // index
                                        Primitive::Int16(ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION), // error_code
                                        Primitive::Int64(-1),     // base_offset
                                        Primitive::Int64(-1),     // log_append_time_ms
                                        Primitive::Int64(-1),     // log_start_offset
                                        Primitive::Array(vec![]), // record_erorrs
                                        Primitive::CompactNullableString(None), // error_message
                                        Primitive::NullArray,     // _tagged_fields
                                    ])
                                }
                            })
                            .collect();

                        Primitive::Sequence(vec![
                            Primitive::CompactString(topic_name.clone()), // name
                            Primitive::Array(partition_data_list),        // partitions
                            Primitive::NullArray,                         // _tagged_fields
                        ])
                    })
                    .collect();

                Primitive::Sequence(vec![
                    Primitive::Array(responses), //   responses => name [partition_responses] _tagged_fields
                    Primitive::Int32(0),         //   throttle_time_ms => INT32
                    Primitive::NullArray,        // _tagged_fields
                ])
                .to_be_bytes()
            }
        }
    }
}

pub(crate) struct Response {
    header: ResponseHeader,
    body: ResponseBody,
}

impl Response {
    pub(crate) fn new(header: ResponseHeader, body: ResponseBody) -> Self {
        Self { header, body }
    }

    pub(crate) async fn write_to_stream(&self, stream: &mut TcpStream) -> Result<(), Error> {
        let header_bytes = self.header.to_bytes();
        let body_bytes = self.body.to_bytes();
        let content_size = (header_bytes.len() + body_bytes.len()) as i32;

        stream.write_all(&content_size.to_be_bytes()).await?;
        stream.write_all(&header_bytes).await?;
        stream.write_all(&body_bytes).await?;

        Ok(())
    }
}

pub(crate) async fn read_request_v2(stream: &mut TcpStream) -> Result<Option<RequestV2>, Error> {
    // Request Header v2 => request_api_key request_api_version correlation_id client_id _tagged_fields
    //   request_api_key => INT16
    //   request_api_version => INT16
    //   correlation_id => INT32
    //   client_id => NULLABLE_STRING

    let mut buf_size = vec![0u8; 4];
    match stream.read_exact(&mut buf_size).await {
        Ok(_) => {}
        Err(err) => match err.kind() {
            std::io::ErrorKind::UnexpectedEof => return Ok(None),
            _ => {
                error!("Network read error: {:?}", err);
                return Err(err.into());
            }
        },
    }

    let mut size_reader = ByteReader::new(&buf_size[..]);
    let content_size = size_reader.pop_i32();
    assert!(content_size >= 0);

    let mut buf = vec![0u8; content_size as usize];
    stream.read_exact(&mut buf).await.context("read-content")?;

    let mut reader = ByteReader::new(&buf[..]);

    let api_key = reader.pop_i16();
    let api_version = reader.pop_i16();
    let correlation_id = reader.pop_i32();

    // client_id => NULLABLE_STRING
    // Represents a sequence of characters or null. For non-null strings, first the length N is given as an INT16. Then N bytes follow which are the UTF-8 encoding of the character sequence. A null value is encoded with length of -1 and there are no following bytes.
    let client_id = reader.pop_nullable_str();

    assert_eq!(0, reader.pop_u8()); // _tagged_fields

    let body = match (api_key, api_version) {
        (API_KEY_API_VERSIONS, 4) => RequestBody::ApiVersionsV4,
        (API_KEY_API_VERSIONS, _) => RequestBody::ApiVersionsUnknownVersion,
        (API_KEY_DESCRIBE_TOPIC_PARTITIONS, 0) => {
            read_request_v2_body_describe_topic_partitions_v0(&mut reader)?
        }
        (API_KEY_FETCH, 16) => read_request_v2_body_fetch_v16(&mut reader)?,
        (API_KEY_PRODUCE, 11) => read_request_v2_body_produce(&mut reader)?,
        other => panic!("Unrecognized api key + version: {:?}", other),
    };

    Ok(Some(RequestV2::new(
        api_key,
        api_version,
        correlation_id,
        client_id,
        body,
    )))
}

fn read_request_v2_body_describe_topic_partitions_v0(
    reader: &mut ByteReader,
) -> Result<RequestBody, Error> {
    // DescribeTopicPartitions Request (Version: 0) => [topics] response_partition_limit cursor _tagged_fields
    //   topics => name _tagged_fields
    //     name => COMPACT_STRING
    //   response_partition_limit => INT32
    //   cursor => topic_name partition_index _tagged_fields
    //     topic_name => COMPACT_STRING
    //     partition_index => INT32

    let topics_len_plus1 = reader.pop_unsigned_varint();
    let topics_len = topics_len_plus1 - 1;

    let mut topics = vec![];
    for _ in 0..topics_len {
        let topic = reader.pop_compact_str();
        topics.push(topic);

        let _tagged_fields = reader.pop_u8();
        assert!(_tagged_fields == 0);
    }

    Ok(RequestBody::DescribeTopicPartitionsV0(topics))
}

fn read_request_v2_body_fetch_v16(reader: &mut ByteReader) -> Result<RequestBody, Error> {
    // Fetch Request (Version: 16) => max_wait_ms min_bytes max_bytes isolation_level session_id session_epoch [topics] [forgotten_topics_data] rack_id _tagged_fields
    //   max_wait_ms => INT32
    //   min_bytes => INT32
    //   max_bytes => INT32
    //   isolation_level => INT8
    //   session_id => INT32
    //   session_epoch => INT32
    //   topics => topic_id [partitions] _tagged_fields
    //     topic_id => UUID
    //     partitions => partition current_leader_epoch fetch_offset last_fetched_epoch log_start_offset partition_max_bytes _tagged_fields
    //       partition => INT32
    //       current_leader_epoch => INT32
    //       fetch_offset => INT64
    //       last_fetched_epoch => INT32
    //       log_start_offset => INT64
    //       partition_max_bytes => INT32
    //   forgotten_topics_data => topic_id [partitions] _tagged_fields
    //     topic_id => UUID
    //     partitions => INT32
    //   rack_id => COMPACT_STRING

    reader.pop_i32(); //   max_wait_ms => INT32
    reader.pop_i32(); //   min_bytes => INT32
    reader.pop_i32(); //   max_bytes => INT32
    reader.pop_i8(); //   isolation_level => INT8
    reader.pop_i32(); //   session_id => INT32
    reader.pop_i32(); //   session_epoch => INT32

    let mut topics = vec![];

    let topics_len_plus1 = reader.pop_unsigned_varint();
    //   topics => topic_id [partitions] _tagged_fields
    for _ in 0..topics_len_plus1 - 1 {
        let topic_id = reader.pop_uuid(); //     topic_id => UUID

        let mut topic = ReqFetchTopic {
            topic_id: topic_id.try_into().unwrap(),
            partitions: vec![],
        };
        let partitions_len_plus1 = reader.pop_unsigned_varint();
        //     partitions => partition current_leader_epoch fetch_offset last_fetched_epoch log_start_offset partition_max_bytes _tagged_fields
        for _ in 0..partitions_len_plus1 - 1 {
            let partition_id = reader.pop_i32(); //       partition => INT32
            reader.pop_i32(); //       current_leader_epoch => INT32
            reader.pop_i64(); //       fetch_offset => INT64
            reader.pop_i32(); //       last_fetched_epoch => INT32
            reader.pop_i64(); //       log_start_offset => INT64
            reader.pop_i32(); //       partition_max_bytes => INT32
            assert_eq!(0, reader.pop_u8()); // _tagged_fields

            topic.partitions.push(partition_id);
        }

        assert_eq!(0, reader.pop_u8()); // _tagged_fields

        topics.push(topic);
    }

    let forgotten_topics_data_len_plus1 = reader.pop_unsigned_varint();
    //   forgotten_topics_data => topic_id [partitions] _tagged_fields
    for _ in 0..forgotten_topics_data_len_plus1 - 1 {
        reader.pop_uuid(); //     topic_id => UUID
        reader.pop_i32(); //     partitions => INT32
        assert_eq!(0, reader.pop_u8()); // _tagged_fields
    }
    reader.pop_compact_str(); //   rack_id => COMPACT_STRING

    assert_eq!(0, reader.pop_u8()); // _tagged_fields

    Ok(RequestBody::FetchV16(ReqFetch { topics }))
}

fn read_request_v2_body_produce(reader: &mut ByteReader) -> Result<RequestBody, Error> {
    // Produce Request (Version: 11) => transactional_id acks timeout_ms [topic_data] _tagged_fields
    //   transactional_id => COMPACT_NULLABLE_STRING
    //   acks => INT16
    //   timeout_ms => INT32
    //   topic_data => name [partition_data] _tagged_fields
    //     name => COMPACT_STRING
    //     partition_data => index records _tagged_fields
    //       index => INT32
    //       records => COMPACT_RECORDS

    let mut topics = HashMap::new();

    let _transactional_id = reader.pop_compact_nullable_str(); //   transactional_id => COMPACT_NULLABLE_STRING
    let _acks = reader.pop_i16(); //   acks => INT16
    let _timeout_ms = reader.pop_i32(); //   timeout_ms => INT32

    let topic_data_len_plus1 = reader.pop_unsigned_varint();
    //   topic_data => name [partition_data] _tagged_fields
    for _ in 0..topic_data_len_plus1 - 1 {
        let name = reader.pop_compact_str(); //     name => COMPACT_STRING

        let mut partition_data = HashMap::new();

        let partition_data_len_plus1 = reader.pop_unsigned_varint();
        //     partition_data => index records _tagged_fields
        for _ in 0..partition_data_len_plus1 - 1 {
            let index = reader.pop_i32(); //       index => INT32
            let records_len_plus1 = reader.pop_unsigned_varint();
            let records = reader.pop(records_len_plus1 as usize - 1); //       records => COMPACT_RECORDS

            partition_data.insert(index, records.to_vec());

            assert_eq!(0, reader.pop_u8()); // _tagged_fields
        }

        topics.insert(name, ReqProduceTopicData { partition_data });

        assert_eq!(0, reader.pop_u8()); // _tagged_fields
    }

    assert_eq!(0, reader.pop_u8()); // _tagged_fields

    Ok(RequestBody::ProduceV11(ReqProduce { topics }))
}
