use anyhow::Context;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::common::Error;

pub(crate) struct RequestV2 {
    pub(crate) correlation_id: i32,
}

impl RequestV2 {
    fn new(correlation_id: i32) -> Self {
        Self { correlation_id }
    }
}

pub(crate) struct ResponseV2 {
    correlation_id: i32,
}

impl ResponseV2 {
    pub(crate) fn new(correlation_id: i32) -> Self {
        Self { correlation_id }
    }

    pub(crate) async fn write_to_stream(&self, stream: &mut TcpStream) -> Result<(), Error> {
        stream.write_all(&4i32.to_be_bytes()).await?; // Message size.
        stream.write_all(&self.correlation_id.to_be_bytes()).await?;

        Ok(())
    }
}

pub(crate) async fn read_request_v2(stream: &mut TcpStream) -> Result<RequestV2, Error> {
    let mut buf_size = vec![0u8; 4];
    stream
        .read_exact(&mut buf_size)
        .await
        .context("read-size")?;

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

    let correlation_id =
        i32::from_be_bytes(content_buf[4..8].try_into().expect("convert-to-4-bytes"));

    Ok(RequestV2::new(correlation_id))
}
