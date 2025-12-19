use anyhow::Context;
use log::error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::common::{
    API_KEY_API_VERSIONS, API_KEY_DESCRIBE_TOPIC_PARTITIONS, Error, encode_unsigned_varint,
};

#[derive(Debug)]
pub(crate) struct RequestV2 {
    pub(crate) api_key: i16,
    pub(crate) api_version: i16,
    pub(crate) correlation_id: i32,
}

impl RequestV2 {
    fn new(api_key: i16, api_version: i16, correlation_id: i32) -> Self {
        Self {
            api_key,
            api_version,
            correlation_id,
        }
    }
}

pub(crate) enum ResponseBody {
    // ApiVersions Response (Version: 2) => error_code [api_keys] throttle_time_ms
    //   error_code => INT16
    //   api_keys => api_key min_version max_version
    //     api_key => INT16
    //     min_version => INT16
    //     max_version => INT16
    //   throttle_time_ms => INT32
    ApiVersionV4(i16 /* Error code */),
}

impl ResponseBody {
    fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::ApiVersionV4(error_code) => {
                let mut bytes = vec![];

                let error_code_bytes = error_code.to_be_bytes();
                bytes.extend_from_slice(&error_code_bytes);

                // -- Array start.
                let mut array_len_bytes = encode_unsigned_varint(3); // Len 2 (+1).
                bytes.append(&mut array_len_bytes);

                // Hardcoded 1st elem: ApiVersion.
                bytes.extend_from_slice(&API_KEY_API_VERSIONS.to_be_bytes());
                bytes.extend_from_slice(&0i16.to_be_bytes()); // Min version.
                bytes.extend_from_slice(&4i16.to_be_bytes()); // Max version.
                bytes.push(0); // Tag buffer.

                // Hardcoded 2nd elem: DescribeTopicPartitions.
                bytes.extend_from_slice(&API_KEY_DESCRIBE_TOPIC_PARTITIONS.to_be_bytes());
                bytes.extend_from_slice(&0i16.to_be_bytes()); // Min version.
                bytes.extend_from_slice(&0i16.to_be_bytes()); // Max version.
                bytes.push(0); // Tag buffer.
                // -- Array end.

                bytes.extend_from_slice(&0i32.to_be_bytes()); // Throttle time ms.
                bytes.push(0); // Tag buffer.

                bytes
            }
        }
    }
}

pub(crate) struct ResponseV0 {
    // Response Header v0 => correlation_id
    //   correlation_id => INT32
    correlation_id: i32,
    body: ResponseBody,
}

impl ResponseV0 {
    pub(crate) fn new(correlation_id: i32, body: ResponseBody) -> Self {
        Self {
            correlation_id,
            body,
        }
    }

    pub(crate) async fn write_to_stream(&self, stream: &mut TcpStream) -> Result<(), Error> {
        let header_bytes = self.correlation_id.to_be_bytes();
        let body_bytes = self.body.to_bytes();
        let content_size = (header_bytes.len() + body_bytes.len()) as i32;

        stream.write_all(&content_size.to_be_bytes()).await?;
        stream.write_all(&header_bytes).await?;
        stream.write_all(&body_bytes).await?;

        Ok(())
    }
}

pub(crate) async fn read_request_v2(stream: &mut TcpStream) -> Result<Option<RequestV2>, Error> {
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

    let mut content_buf = vec![0u8; content_size as usize];
    stream
        .read_exact(&mut content_buf)
        .await
        .context("read-content")?;

    let api_key = i16::from_be_bytes(content_buf[0..2].try_into().expect("convert-to-2-bytes"));
    let api_version = i16::from_be_bytes(content_buf[2..4].try_into().expect("convert-to-2-bytes"));
    let correlation_id =
        i32::from_be_bytes(content_buf[4..8].try_into().expect("convert-to-4-bytes"));

    // TODO parse rest of the header
    // TODO parse the body

    Ok(Some(RequestV2::new(api_key, api_version, correlation_id)))
}
