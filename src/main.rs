use anyhow::Context;
use log::debug;
use tokio::{io::AsyncWriteExt, net::TcpListener};

use crate::{
    common::Error,
    network::{ResponseV2, read_request_v2},
};

mod common;
mod engine;
mod network;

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

                match read_request_v2(&mut stream).await {
                    Ok(req) => {
                        let respone = ResponseV2::new(req.correlation_id);
                        match respone.write_to_stream(&mut stream).await {
                            Ok(_) => {}
                            Err(err) => debug!("Error at sending response: {:#?}", err),
                        }
                    }
                    Err(err) => debug!("Error at reading request: {:#?}", err),
                }
            }
        });
    }
}
