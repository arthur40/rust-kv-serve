use std::collections::HashMap;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{self, MissedTickBehavior};

use crate::request::Request;
use crate::scheduler::{Scheduler, SchedulerEvent};

pub enum EngineCommand {
    Submit {
        request: Request,
        events: mpsc::Sender<SchedulerEvent>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Cancel {
        id: u64,
        reply: oneshot::Sender<bool>,
    },
}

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
                                format!("Request {id} already exists")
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
}
