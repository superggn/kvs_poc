use anyhow::Result;
use kvs_poc::{CommandRequest, ProstClientStream, TlsClientConnector, spawn_yamux_driver};
use tokio::net::TcpStream;
use tokio_util::compat::FuturesAsyncReadCompatExt;
use tracing::info;
use yamux::{Config, Mode};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let addr = "127.0.0.1:9527";
    let ca_cert = include_str!("../fixtures/ca.cert");

    let connector = TlsClientConnector::new("kvserver.acme.inc", None, Some(ca_cert))?;
    let encrypted_stream = TcpStream::connect(addr).await?;
    let stream = connector.connect(encrypted_stream).await?;
    let yamux_handle = spawn_yamux_driver(stream, Mode::Client, Config::default());
    let yamux_stream = yamux_handle.open_outbound().await.unwrap();
    let mut client_stream = ProstClientStream::new(yamux_stream.compat());
    let cmd = CommandRequest::new_hset("t1", "hello", "world!!!".to_string().into());
    let data = client_stream.execute_unary(&cmd).await?;
    info!("got resp: {:?}", data);
    Ok(())
}
