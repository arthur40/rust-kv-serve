//! Runs the scheduler and routes events to each client.

use std::collections::HashMap;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{self, MissedTickBehavior};

use crate::error::AdmissionError;
use crate::request::Request;
use crate::scheduler::{Scheduler, SchedulerEvent, SchedulerStats};

/// A message sent to the task that owns the scheduler.
pub enum EngineCommand {
    /// Adds a request and supplies its output and reply channels.
    Submit {
        /// The request to accept.
        request: Request,
        /// Sends events to this request's client.
        events: mpsc::Sender<SchedulerEvent>,
        /// Reports whether the request was accepted.
        reply: oneshot::Sender<Result<(), AdmissionError>>,
    },
    /// Cancels a request and replies with whether it was found.
    Cancel {
        /// The request ID.
        id: u64,
        /// Reports whether a request was cancelled.
        reply: oneshot::Sender<bool>,
    },
    /// Asks for the current scheduler statistics.
    Stats {
        /// Returns the requested statistics.
        reply: oneshot::Sender<SchedulerStats>,
    },
}

/// Handles commands and advances generation every 200 milliseconds.
///
/// Each request has its own output channel. If that channel is closed or full,
/// the request is cancelled. When all command senders are dropped, the engine
/// finishes its remaining work before returning.
pub async fn run(
    mut scheduler: Scheduler,
    mut commands: mpsc::Receiver<EngineCommand>,
) -> Result<(), String> {
    let mut outputs: HashMap<u64, mpsc::Sender<SchedulerEvent>> = HashMap::new();

    let mut ticker = time::interval(Duration::from_millis(200));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    let mut receiving = true;

    while receiving || scheduler.has_work() {
        tokio::select! {
                            command = commands.recv(), if receiving => {
                                match command {
                                    Some(EngineCommand::Submit {
                                        request,
                                        events,
                                        reply,
                                    }) => {
                                        let id = request.id;

                                        if outputs.contains_key(&id) {
                    let _ = reply.send(Err(
                        AdmissionError::DuplicateRequest { id }
                    ));
                    continue;
                }

                                        if request.is_finished() {
                                            let _ = events.try_send(
                                                SchedulerEvent::Finished { id }
                                            );
                                            let _ = reply.send(Ok(()));
                                            continue;
                                        }

                                        match scheduler.add_request(request) {
                                            Ok(()) => {
                                                outputs.insert(id, events);
                                                let _ = reply.send(Ok(()));
                                            }
                                            Err(error) => {
                                                let _ = reply.send(Err(error));
                                            }
                                        }
                                    }
                                    Some(EngineCommand::Cancel { id, reply }) => {
                                        let cancelled = scheduler.cancel(id);
                                        outputs.remove(&id);
                                        let _ = reply.send(cancelled);
                                    }
                                    Some(EngineCommand::Stats { reply }) => {
            let _ = reply.send(scheduler.stats());
        }
                                    None => receiving = false,
                                }
                            }
                            _ = ticker.tick(), if scheduler.has_work() => {
                                outputs.retain(|id, sender| {
                                    if sender.is_closed() {
                                        scheduler.cancel(*id);
                                        false
                                    } else {
                                        true
                                    }
                                });

                                for event in scheduler.step() {
                                    let (id, finished) = match &event {
                                        SchedulerEvent::TokenGenerated { id, .. } => (*id, false),
                                        SchedulerEvent::Finished { id } => (*id, true),
                                    };

                                    let Some(sender) = outputs.get(&id) else {
                                        continue;
                                    };

                                    if sender.try_send(event).is_err() {
                                        scheduler.cancel(id);
                                        outputs.remove(&id);
                                    } else if finished {
                                        outputs.remove(&id);
                                    }
                                }
                            }
                        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{EngineCommand, run};
    use crate::request::Request;
    use crate::scheduler::{Scheduler, SchedulerEvent};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn cancellation_frees_capacity_for_another_request() {
        timeout(Duration::from_secs(3), async {
            let scheduler = Scheduler::new(1, 100);
            let (command_tx, command_rx) = mpsc::channel(16);

            let task = tokio::spawn(run(scheduler, command_rx));

            let (event_tx, mut event_rx) = mpsc::channel(32);
            let (reply_tx, reply_rx) = oneshot::channel();

            command_tx
                .send(EngineCommand::Submit {
                    request: Request::new(1, 100),
                    events: event_tx,
                    reply: reply_tx,
                })
                .await
                .unwrap();

            reply_rx.await.unwrap().unwrap();

            assert!(matches!(
                event_rx.recv().await,
                Some(SchedulerEvent::TokenGenerated { id: 1, .. })
            ));

            let (reply_tx, reply_rx) = oneshot::channel();

            command_tx
                .send(EngineCommand::Cancel {
                    id: 1,
                    reply: reply_tx,
                })
                .await
                .unwrap();

            assert!(reply_rx.await.unwrap());

            while let Some(event) = event_rx.recv().await {
                assert!(!matches!(event, SchedulerEvent::Finished { id: 1 }));
            }

            let (event_tx, mut event_rx) = mpsc::channel(32);
            let (reply_tx, reply_rx) = oneshot::channel();

            command_tx
                .send(EngineCommand::Submit {
                    request: Request::new(2, 100),
                    events: event_tx,
                    reply: reply_tx,
                })
                .await
                .unwrap();

            reply_rx.await.unwrap().unwrap();

            assert_eq!(
                event_rx.recv().await,
                Some(SchedulerEvent::TokenGenerated {
                    id: 2,
                    count: 1,
                    token: "token_1".to_string(),
                })
            );

            drop(event_rx);
            drop(command_tx);

            task.await.unwrap().unwrap();
        })
        .await
        .expect("Engine did not finish");
    }

    async fn submit(
        commands: &mpsc::Sender<EngineCommand>,
        id: u64,
        max_tokens: usize,
        buffer_size: usize,
    ) -> mpsc::Receiver<SchedulerEvent> {
        let (event_tx, event_rx) = mpsc::channel(buffer_size);
        let (reply_tx, reply_rx) = oneshot::channel();

        commands
            .send(EngineCommand::Submit {
                request: Request::new(id, max_tokens),
                events: event_tx,
                reply: reply_tx,
            })
            .await
            .unwrap();

        reply_rx.await.unwrap().unwrap();

        event_rx
    }

    async fn collect(mut events: mpsc::Receiver<SchedulerEvent>) -> Vec<SchedulerEvent> {
        let mut received = Vec::new();

        while let Some(event) = events.recv().await {
            received.push(event);
        }

        received
    }

    #[tokio::test]
    async fn requests_receive_only_their_own_events() {
        timeout(Duration::from_secs(3), async {
            let (command_tx, command_rx) = mpsc::channel(16);
            let task = tokio::spawn(run(Scheduler::new(2, 10), command_rx));

            let first = submit(&command_tx, 1, 2, 16).await;
            let second = submit(&command_tx, 2, 1, 16).await;

            drop(command_tx);

            let (first, second) = tokio::join!(collect(first), collect(second),);

            assert_eq!(
                first,
                vec![
                    SchedulerEvent::TokenGenerated {
                        id: 1,
                        count: 1,
                        token: "token_1".to_string(),
                    },
                    SchedulerEvent::TokenGenerated {
                        id: 1,
                        count: 2,
                        token: "token_2".to_string(),
                    },
                    SchedulerEvent::Finished { id: 1 },
                ]
            );

            assert_eq!(
                second,
                vec![
                    SchedulerEvent::TokenGenerated {
                        id: 2,
                        count: 1,
                        token: "token_1".to_string(),
                    },
                    SchedulerEvent::Finished { id: 2 },
                ]
            );

            task.await.unwrap().unwrap();
        })
        .await
        .expect("Engine did not finish");
    }

    #[tokio::test]
    async fn full_output_buffer_releases_cache_for_waiting_request() {
        timeout(Duration::from_secs(3), async {
            let (command_tx, command_rx) = mpsc::channel(16);
            let task = tokio::spawn(run(Scheduler::new(2, 10), command_rx));

            let slow = submit(&command_tx, 1, 10, 1).await;
            let healthy = submit(&command_tx, 2, 1, 16).await;

            drop(command_tx);

            let healthy_events = collect(healthy).await;

            assert_eq!(
                healthy_events,
                vec![
                    SchedulerEvent::TokenGenerated {
                        id: 2,
                        count: 1,
                        token: "token_1".to_string(),
                    },
                    SchedulerEvent::Finished { id: 2 },
                ]
            );

            task.await.unwrap().unwrap();

            assert_eq!(
                collect(slow).await,
                vec![SchedulerEvent::TokenGenerated {
                    id: 1,
                    count: 1,
                    token: "token_1".to_string(),
                }]
            );
        })
        .await
        .expect("Slow client blocked the engine");
    }
}
