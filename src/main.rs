use anyhow::Context;
use log::debug;
use tokio::{io::AsyncWriteExt, net::TcpListener};

use crate::common::Error;

mod common;
mod engine;

#[tokio::main]
async fn main() -> Result<(), Error> {
    // unsafe { std::env::set_var("RUST_LOG", "debug") };

    pretty_env_logger::init();

    let listener = TcpListener::bind("127.0.0.1:9092")
        .await
        .context("tcp-bind")?;

    loop {
        let (mut stream, address) = listener.accept().await.context("tcp-listener-accept")?;

        tokio::spawn({
            async move {
                debug!("Connection accepted from {:?}", address);

                stream
                    .write_all(&[0, 0, 0, 4, 0, 0, 0, 7])
                    .await
                    .expect("write-response");
            }
        });
    }
}
