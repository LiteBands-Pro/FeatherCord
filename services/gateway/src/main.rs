use relay_common::config::GatewayConfig;
use relay_gateway::Gateway;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = GatewayConfig::from_env()?;
    relay_common::init_tracing();
    let bind = config.bind;
    let shutdown = CancellationToken::new();
    let gateway = Gateway::connect(config, shutdown.clone()).await?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "gateway listening");
    tokio::spawn(async move {
        wait_for_signal().await;
        shutdown.cancel();
    });
    gateway.serve(listener).await
}

async fn wait_for_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let term = async {
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = term => {}
    }
}
