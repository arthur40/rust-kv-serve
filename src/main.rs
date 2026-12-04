//! Starts the server and waits for a clean shutdown.

mod backend;
mod config;
mod engine;
mod error;
mod kv_cache;
mod request;
mod scheduler;
mod server;

use clap::Parser;
use config::Config;
use scheduler::Scheduler;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[tokio::main]
/// Reads the configuration, starts the engine, and serves HTTP requests.
async fn main() -> Result<(), String> {
    let config = Config::parse();

    let listener = TcpListener::bind(config.bind)
        .await
        .map_err(|error| error.to_string())?;

    let address = listener.local_addr().map_err(|error| error.to_string())?;

    let scheduler = Scheduler::new(config.max_active.get(), config.cache_capacity.get());

    let (command_tx, command_rx) = mpsc::channel(16);

    let engine_task = tokio::spawn(engine::run(scheduler, command_rx));

    println!("Listening on http://{address}");
    println!(
        "Active request limit: {}, cache capacity: {} token slots",
        config.max_active, config.cache_capacity
    );

    let server_result = axum::serve(listener, server::router(command_tx))
        .with_graceful_shutdown(shutdown_signal())
        .await;

    let engine_result = engine_task.await.map_err(|error| error.to_string())?;

    server_result.map_err(|error| error.to_string())?;
    engine_result?;

    println!("Server stopped cleanly.");

    Ok(())
}

/// Waits for Ctrl+C so the server can finish existing requests before exiting.
async fn shutdown_signal() {
    match tokio::signal::ctrl_c().await {
        Ok(()) => {
            println!("Shutting down; waiting for existing requests...");
        }
        Err(error) => {
            eprintln!("Could not listen for Ctrl+C: {error}");
        }
    }
}
