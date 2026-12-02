mod backend;
mod engine;
mod error;
mod kv_cache;
mod request;
mod scheduler;
mod server;

use scheduler::Scheduler;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), String> {
    let listener = TcpListener::bind("127.0.0.1:3000")
        .await
        .map_err(|error| error.to_string())?;

    let scheduler = Scheduler::new(2, 100);
    let (command_tx, command_rx) = mpsc::channel(16);

    tokio::spawn(async move {
        if let Err(error) = engine::run(scheduler, command_rx).await {
            eprintln!("Engine failed: {error}");
        }
    });

    println!("Listening on http://127.0.0.1:3000");

    axum::serve(listener, server::router(command_tx))
        .await
        .map_err(|error| error.to_string())
}
