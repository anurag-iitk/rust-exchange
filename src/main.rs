// src/main.rs
mod book;
mod wal;
mod engine;
mod api;

use crate::engine::{Engine, EngineMsg};
use crate::wal::WAL;
use tokio::sync::mpsc;
use tracing_subscriber::FmtSubscriber;
use std::path::Path;

#[tokio::main(flavor="multi_thread", worker_threads=4)]
async fn main() -> anyhow::Result<()> {
    // tracing
    let subscriber = FmtSubscriber::builder().with_max_level(tracing::Level::INFO).finish();
    tracing::subscriber::set_global_default(subscriber)?;

    // open WAL
    let wal = WAL::open(Path::new("exchange.wal"))?;

    // engine channel
    let (tx, rx) = mpsc::channel::<EngineMsg>(4096);
    let engine = Engine::new(rx, wal.clone());
    let trade_rx = engine.trade_tx.subscribe();

    // start API
    api::start_api(tx.clone(), trade_rx);

    // start engine run loop
    let eng_handle = tokio::spawn(async move {
        if let Err(e) = engine.run().await {
            tracing::error!("engine exit error: {:?}", e);
        }
    });

    tracing::info!("Engine & API started. Listening on :8080");

    // wait until ctrl-c
    tokio::signal::ctrl_c().await?;
    tracing::info!("Shutting down...");
    // send shutdown
    tx.send(EngineMsg::Shutdown).await.ok();

    eng_handle.await?;
    Ok(())
}
