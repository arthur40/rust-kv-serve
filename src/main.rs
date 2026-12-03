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
async fn main() -> Result<(), String> {
    let config = Config::parse();

    let listener = TcpListener::bind(config.bind)
        .await
        .map_err(|error| error.to_string())?;

    let address = listener.local_addr().map_err(|error| error.to_string())?;

    let scheduler = Scheduler::new(config.max_active.get(), config.cache_capacity.get());

    let (command_tx, command_rx) = mpsc::channel(16);

    tokio::spawn(async move {
        if let Err(error) = engine::run(scheduler, command_rx).await {
            eprintln!("Engine failed: {error}");
        }
    });

    println!("Listening on http://{address}");
    println!(
        "Active request limit: {}, cache capacity: {} token slots",
        config.max_active, config.cache_capacity
    );

    axum::serve(listener, server::router(command_tx))
        .await
        .map_err(|error| error.to_string())
}
