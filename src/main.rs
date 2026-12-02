mod backend;
mod engine;
mod kv_cache;
mod request;
mod scheduler;

use std::time::Duration;

use engine::EngineCommand;
use request::Request;
use scheduler::{Scheduler, SchedulerEvent};
use tokio::sync::{mpsc, oneshot};
use tokio::time;

#[tokio::main]
async fn main() -> Result<(), String> {
    let scheduler = Scheduler::new(2, 10);
    let (command_tx, command_rx) = mpsc::channel(16);

    let engine_task = tokio::spawn(engine::run(scheduler, command_rx));

    let mut clients = Vec::new();

    for (id, max_tokens) in [(1, 5), (2, 4), (3, 3)] {
        let (event_tx, mut event_rx) = mpsc::channel(32);
        let (reply_tx, reply_rx) = oneshot::channel();

        command_tx
            .send(EngineCommand::Submit {
                request: Request::new(id, max_tokens),
                events: event_tx,
                reply: reply_tx,
            })
            .await
            .map_err(|error| error.to_string())?;

        reply_rx.await.map_err(|error| error.to_string())??;

        clients.push(tokio::spawn(async move {
            while let Some(event) = event_rx.recv().await {
                match event {
                    SchedulerEvent::TokenGenerated { id, count, token } => {
                        println!("Client {id}: token {count} = {token}");
                    }
                    SchedulerEvent::Finished { id } => {
                        println!("Client {id}: finished");
                    }
                }
            }
        }));

        time::sleep(Duration::from_millis(300)).await;
    }

    drop(command_tx);

    for client in clients {
        client.await.map_err(|error| error.to_string())?;
    }

    engine_task.await.map_err(|error| error.to_string())??;

    Ok(())
}
