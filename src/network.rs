use anyhow::Context;
use log::error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::common::{
    API_KEY_API_VERSIONS, API_KEY_DESCRIBE_TOPIC_PARTITIONS, ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION,
    Error, Primitive,
};

#[derive(Debug)]
pub(crate) enum RequestBody {
    ApiVersionsV4,
    ApiVersionsUnknownVersion,
    DescribeTopicPartitionsV0(Vec<String> /* Topic names */),
}

#[derive(Debug)]
pub(crate) struct RequestV2 {
    pub(crate) api_key: i16,
    pub(crate) api_version: i16,
    pub(crate) correlation_id: i32,
    _client_id: Option<String>,
    pub(crate) body: RequestBody,
}

impl RequestV2 {
    fn new(
        api_key: i16,
        api_version: i16,
        correlation_id: i32,
        _client_id: Option<String>,
        body: RequestBody,
    ) -> Self {
        Self {
            api_key,
            api_version,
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
    DescribeTopicPartitionsV0(Vec<String> /* Topics */),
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
                    ]),
                    Primitive::Int32(0),  // throttle_time_ms
                    Primitive::NullArray, // _tagged_fields
                ])
                .to_be_bytes()
            }
            Self::DescribeTopicPartitionsV0(topics) => {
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

                for topic in topics {
                    output_topics.push(Primitive::Sequence(vec![
                        Primitive::Int16(ERR_CODE_UNKNOWN_TOPIC_OR_PARTITION), // error_code
                        Primitive::CompactNullableString(topic.clone()),       // name
                        Primitive::Uuid([0; 16]),                              // topic_id
                        Primitive::Boolean(false),                             // is_internal
                        Primitive::Array(vec![]),                              // partitions
                        Primitive::Int32(0),  // topic_authorized_operations
                        Primitive::NullArray, // _tagged_fields
                    ]));
                }

                Primitive::Sequence(vec![
                    Primitive::Int32(0),             // throttle_time_ms
                    Primitive::Array(output_topics), // topics
                    Primitive::Null,                 // next_cursor
                    Primitive::NullArray,            // _tagged_fields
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

    let content_size = i32::from_be_bytes(
        buf_size[..4]
            .try_into()
            .context("Convert req size to 4 bytes")?,
    );
    assert!(content_size >= 0);

    let mut buf = vec![0u8; content_size as usize];
    stream.read_exact(&mut buf).await.context("read-content")?;

    let mut bytes = &buf[..];

    let api_key = i16::from_be_bytes(bytes[0..2].try_into().expect("convert-to-2-bytes"));
    let api_version = i16::from_be_bytes(bytes[2..4].try_into().expect("convert-to-2-bytes"));
    let correlation_id = i32::from_be_bytes(bytes[4..8].try_into().expect("convert-to-4-bytes"));

    // client_id => NULLABLE_STRING
    // Represents a sequence of characters or null. For non-null strings, first the length N is given as an INT16. Then N bytes follow which are the UTF-8 encoding of the character sequence. A null value is encoded with length of -1 and there are no following bytes.
    let client_id_len = i16::from_be_bytes(bytes[8..10].try_into().expect("convert-to-2-bytes"));
    let client_id = if client_id_len != -1 {
        Some(String::from_utf8(
            bytes[10..10 + client_id_len as usize].to_vec(),
        )?)
    } else {
        None
    };

    bytes = &bytes[10 + client_id_len as usize..];

    assert_eq!(0, bytes[0]); // _tagged_fields.
    bytes = &bytes[1..];

    let body = match (api_key, api_version) {
        (API_KEY_API_VERSIONS, 4) => RequestBody::ApiVersionsV4,
        (API_KEY_API_VERSIONS, _) => RequestBody::ApiVersionsUnknownVersion,
        (API_KEY_DESCRIBE_TOPIC_PARTITIONS, 0) => {
            read_request_v2_body_describe_topic_partitions_v0(bytes)?
        }
        other => return Err(format!("Unrecognized api key + version: {:?}", other).into()),
    };

    Ok(Some(RequestV2::new(
        api_key,
        api_version,
        correlation_id,
        client_id,
        body,
    )))
}

fn read_request_v2_body_describe_topic_partitions_v0(buf: &[u8]) -> Result<RequestBody, Error> {
    // DescribeTopicPartitions Request (Version: 0) => [topics] response_partition_limit cursor _tagged_fields
    //   topics => name _tagged_fields
    //     name => COMPACT_STRING
    //   response_partition_limit => INT32
    //   cursor => topic_name partition_index _tagged_fields
    //     topic_name => COMPACT_STRING
    //     partition_index => INT32

    let (topics_len_plus1, bytes_used) = read_unsigned_varint(buf)?;
    let topics_len = topics_len_plus1 - 1;
    let mut buf = &buf[bytes_used..];

    let mut topics = vec![];
    for _ in 0..topics_len {
        let (topic_len_plus1, bytes_used) = read_unsigned_varint(buf)?;
        let topic_len = topic_len_plus1 - 1;

        buf = &buf[bytes_used..];

        let topic = String::from_utf8(buf[..topic_len as usize].to_vec())?;
        buf = &buf[topic_len as usize..];

        topics.push(topic);

        assert!(buf[0] == 0); // _tagged_fields.
        buf = &buf[1..];
    }

    Ok(RequestBody::DescribeTopicPartitionsV0(topics))
}

pub(crate) fn read_unsigned_varint(
    buf: &[u8],
) -> Result<(u64 /* Number */, usize /* Bytes used */), Error> {
    let mut n = 0u64;
    let mut i = 0;

    loop {
        if i >= 5 {
            return Err("unsigned varint over 5 bytes".into());
        }

        if buf.len() <= i {
            return Err("Invalid unsigned varint.".into());
        }

        n += ((buf[i] & 0b0111_1111) as u64) << (i * 7);

        if buf[i] & 0b1000_0000 == 0 {
            break;
        }

        i += 1;
    }

    Ok((n, i + 1))
}

#[cfg(test)]
mod test {
    use crate::network::read_unsigned_varint;

    #[test]
    fn test_read_unsigned_varint() {
        let bytes = vec![0b1000_1010, 0b0000_0001];
        assert_eq!((0b1000_1010, 2), read_unsigned_varint(&bytes[..]).unwrap());
    }
}
