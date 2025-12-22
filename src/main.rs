use crate::{common::Error, engine::Engine, network::read_request_v2};
use anyhow::Context;
use log::debug;
use std::sync::Arc;
use tokio::net::TcpListener;

mod cluster_metadata;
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

    let engine = Arc::new(Engine::new());

    loop {
        let (mut stream, address) = listener.accept().await.context("tcp-listener-accept")?;

        tokio::spawn({
            let engine = engine.clone();

            async move {
                debug!("Connection accepted from {:?}", address);

                loop {
                    match read_request_v2(&mut stream).await {
                        Ok(maybe_req) => match maybe_req {
                            Some(req) => match engine.execute(req, &mut stream).await {
                                Ok(_) => {}
                                Err(err) => debug!("Error at executing request: {:#?}", err),
                            },
                            None => {
                                debug!("No more input. Closing connection.");
                                break;
                            }
                        },
                        Err(err) => debug!("Error at reading request: {:#?}", err),
                    }
                }
            }
        });
    }
}
