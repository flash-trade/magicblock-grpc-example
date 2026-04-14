use std::collections::HashMap;
use std::time::Duration;

use futures::SinkExt;
use tokio_stream::StreamExt;
use tracing::{error, info, warn};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::subscribe_update::UpdateOneof;
use yellowstone_grpc_proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeRequestPing,
};

/// MagicBlock devnet Ephemeral Rollup endpoint. The same URL is used for
/// both JSON-RPC and gRPC (MagicBlock multiplexes them on the same host).
const DEFAULT_ENDPOINT: &str = "https://devnet-as.magicblock.app";

/// Magic Trade devnet program ID.
const DEFAULT_PROGRAM_ID: &str = "FMTgsEDaPPfJi1PKD67McLTC5n833T4irbBP53LLxtvj";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("failed to install rustls crypto provider");

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let endpoint =
        std::env::var("MB_GRPC_ENDPOINT").unwrap_or_else(|_| DEFAULT_ENDPOINT.to_string());
    let program_id =
        std::env::var("MB_PROGRAM_ID").unwrap_or_else(|_| DEFAULT_PROGRAM_ID.to_string());

    info!("endpoint:   {endpoint}");
    info!("program_id: {program_id}");
    info!("");
    info!("Subscribing to account updates owned by program_id...");
    info!("Expected behavior: after the stream is established, every update to an");
    info!("account owned by the Magic Trade program should be logged below.");
    info!("Observed behavior: the stream is established but no updates arrive.");
    info!("");

    loop {
        info!("connecting to {endpoint}...");
        match subscribe_once(&endpoint, &program_id).await {
            Ok(()) => warn!("stream ended gracefully, reconnecting in 5s..."),
            Err(e) => error!("stream error: {e:#}, reconnecting in 5s..."),
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

async fn subscribe_once(endpoint: &str, program_id: &str) -> anyhow::Result<()> {
    // MagicBlock ER gRPC has no auth token — plain TLS only.
    let mut client = GeyserGrpcClient::build_from_shared(endpoint.to_string())?
        .tls_config(ClientTlsConfig::new().with_native_roots())?
        .connect_timeout(Duration::from_secs(10))
        .tcp_nodelay(true)
        .max_decoding_message_size(256 * 1024 * 1024) // 256 MB
        .connect()
        .await?;

    info!("connected — sending subscribe request");

    let mut accounts_filter = HashMap::new();
    accounts_filter.insert(
        "magicblock".to_string(),
        SubscribeRequestFilterAccounts {
            account: vec![],
            owner: vec![program_id.to_string()],
            filters: vec![],
            nonempty_txn_signature: None,
        },
    );

    let request = SubscribeRequest {
        accounts: accounts_filter,
        commitment: Some(CommitmentLevel::Processed as i32),
        ..Default::default()
    };

    let (mut sink, mut stream) = client.subscribe_with_request(Some(request)).await?;

    info!("subscription established — waiting for updates");

    let mut updates = 0u64;
    let mut pings = 0u64;

    while let Some(msg) = stream.next().await {
        let msg = msg?;

        match msg.update_oneof {
            Some(UpdateOneof::Account(account_update)) => {
                updates += 1;
                let slot = account_update.slot;
                if let Some(account_info) = account_update.account {
                    let pubkey = bs58::encode(&account_info.pubkey).into_string();
                    let owner = bs58::encode(&account_info.owner).into_string();
                    info!(
                        "update #{updates} slot={slot} pubkey={pubkey} owner={owner} \
                         lamports={} data_len={}",
                        account_info.lamports,
                        account_info.data.len()
                    );
                } else {
                    warn!("update #{updates} slot={slot} (no account payload)");
                }
            }
            Some(UpdateOneof::Ping(_)) => {
                pings += 1;
                info!("ping #{pings} received — responding");
                sink.send(SubscribeRequest {
                    ping: Some(SubscribeRequestPing { id: 1 }),
                    ..Default::default()
                })
                .await?;
            }
            Some(UpdateOneof::Pong(_)) => {
                info!("pong received");
            }
            other => {
                info!("other update: {other:?}");
            }
        }
    }

    warn!("stream ended — total updates={updates} pings={pings}");
    Ok(())
}
