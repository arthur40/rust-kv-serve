use std::collections::VecDeque;

use crate::backend::{Backend, SimulatedBackend};
use crate::error::AdmissionError;
use crate::kv_cache::KvCache;
use crate::request::Request;

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SchedulerEvent {
    TokenGenerated {
        id: u64,
        count: usize,
        token: String,
    },
    Finished {
        id: u64,
    },
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct SchedulerStats {
    pub active_requests: usize,
    pub waiting_requests: usize,
    pub cache_used: usize,
    pub cache_reserved: usize,
    pub cache_capacity: usize,
}

pub struct Scheduler {
    active: Vec<Request>,
    waiting: VecDeque<Request>,
    max_active: usize,
    cache: KvCache,
    backend: SimulatedBackend,
}

impl Scheduler {
    pub fn new(max_active: usize, cache_capacity: usize) -> Self {
        assert!(max_active > 0);

        Self {
            active: Vec::new(),
            waiting: VecDeque::new(),
            max_active,
            cache: KvCache::new(cache_capacity),
            backend: SimulatedBackend,
        }
    }

    pub fn add_request(&mut self, request: Request) -> Result<(), AdmissionError> {
        if request.max_tokens() > self.cache.capacity() {
            return Err(AdmissionError::CacheCapacityExceeded {
                id: request.id,
                required: request.max_tokens(),
                capacity: self.cache.capacity(),
            });
        }

        if !request.is_finished() {
            self.waiting.push_back(request);
        }

        Ok(())
    }

    pub fn has_work(&self) -> bool {
        !self.active.is_empty() || !self.waiting.is_empty()
    }

    pub fn step(&mut self) -> Vec<SchedulerEvent> {
        let mut events = Vec::new();

        while self.active.len() < self.max_active {
            let Some(request) = self.waiting.front() else {
                break;
            };

            if !self.cache.try_reserve(request.max_tokens()) {
                break;
            }

            let request = self.waiting.pop_front().unwrap();
            self.active.push(request);
        }

        if !self.active.is_empty() {
            let tokens = self.backend.generate_batch(&self.active);

            assert_eq!(tokens.len(), self.active.len());

            for (request, token) in self.active.iter_mut().zip(tokens) {
                request.step();

                events.push(SchedulerEvent::TokenGenerated {
                    id: request.id,
                    count: request.generated_tokens(),
                    token,
                });

                if request.is_finished() {
                    self.cache.release(request.max_tokens());

                    events.push(SchedulerEvent::Finished { id: request.id });
                }
            }
        }

        self.active.retain(|request| !request.is_finished());

        events
    }

    pub fn cancel(&mut self, id: u64) -> bool {
        if let Some(index) = self.active.iter().position(|request| request.id == id) {
            let request = self.active.remove(index);
            self.cache.release(request.max_tokens());
            return true;
        }

        if let Some(index) = self.waiting.iter().position(|request| request.id == id) {
            self.waiting.remove(index);
            return true;
        }

        false
    }

    pub fn stats(&self) -> SchedulerStats {
        SchedulerStats {
            active_requests: self.active.len(),
            waiting_requests: self.waiting.len(),
            cache_used: self
                .active
                .iter()
                .map(|request| request.generated_tokens())
                .sum(),
            cache_reserved: self.cache.capacity() - self.cache.available(),
            cache_capacity: self.cache.capacity(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Scheduler;
    use crate::request::Request;

    #[test]
    fn waiting_request_starts_after_slot_opens() {
        let mut scheduler = Scheduler::new(1, 100);

        scheduler.add_request(Request::new(1, 2)).unwrap();
        scheduler.add_request(Request::new(2, 3)).unwrap();

        scheduler.step();

        assert_eq!(scheduler.active.len(), 1);
        assert_eq!(scheduler.active[0].id, 1);
        assert_eq!(scheduler.active[0].generated_tokens(), 1);
        assert_eq!(scheduler.waiting.len(), 1);
        assert_eq!(scheduler.waiting[0].id, 2);
        assert_eq!(scheduler.waiting[0].generated_tokens(), 0);

        scheduler.step();

        assert!(scheduler.active.is_empty());
        assert_eq!(scheduler.waiting.len(), 1);

        scheduler.step();

        assert_eq!(scheduler.active[0].id, 2);
        assert_eq!(scheduler.active[0].generated_tokens(), 1);
        assert!(scheduler.waiting.is_empty());

        scheduler.step();
        scheduler.step();

        assert!(!scheduler.has_work());
    }

    #[test]
    fn active_requests_stay_within_limit() {
        let mut scheduler = Scheduler::new(2, 100);

        for id in 1..=5 {
            scheduler.add_request(Request::new(id, 3)).unwrap();
        }

        scheduler.step();

        assert_eq!(scheduler.active.len(), 2);
        assert_eq!(scheduler.waiting.len(), 3);

        while scheduler.has_work() {
            scheduler.step();
            assert!(scheduler.active.len() <= 2);
        }
    }

    #[test]
    fn finished_requests_are_not_queued() {
        let mut scheduler = Scheduler::new(1, 100);

        scheduler.add_request(Request::new(1, 0)).unwrap();

        assert!(!scheduler.has_work());
    }

    #[test]
    #[should_panic]
    fn zero_active_limit_is_rejected() {
        Scheduler::new(0, 100);
    }

    #[test]
    fn cache_budget_blocks_admission_until_request_finishes() {
        let mut scheduler = Scheduler::new(2, 5);

        scheduler.add_request(Request::new(1, 2)).unwrap();
        scheduler.add_request(Request::new(2, 4)).unwrap();

        scheduler.step();

        assert_eq!(scheduler.active.len(), 1);
        assert_eq!(scheduler.active[0].id, 1);
        assert_eq!(scheduler.waiting.len(), 1);
        assert_eq!(scheduler.cache.available(), 3);

        scheduler.step();

        assert!(scheduler.active.is_empty());
        assert_eq!(scheduler.cache.available(), 5);

        scheduler.step();

        assert_eq!(scheduler.active.len(), 1);
        assert_eq!(scheduler.active[0].id, 2);
        assert!(scheduler.waiting.is_empty());
        assert_eq!(scheduler.cache.available(), 1);

        for _ in 0..3 {
            scheduler.step();
        }

        assert!(!scheduler.has_work());
        assert_eq!(scheduler.cache.available(), 5);
    }

    #[test]
    fn oversized_request_is_rejected_without_being_queued() {
        let mut scheduler = Scheduler::new(2, 5);

        let result = scheduler.add_request(Request::new(1, 6));

        assert!(result.is_err());
        assert!(!scheduler.has_work());
        assert_eq!(scheduler.cache.available(), 5);
    }

    #[test]
    fn requests_can_reserve_the_exact_cache_capacity() {
        let mut scheduler = Scheduler::new(2, 5);

        scheduler.add_request(Request::new(1, 2)).unwrap();
        scheduler.add_request(Request::new(2, 3)).unwrap();

        scheduler.step();

        assert_eq!(scheduler.active.len(), 2);
        assert!(scheduler.waiting.is_empty());
        assert_eq!(scheduler.cache.available(), 0);

        scheduler.step();

        assert_eq!(scheduler.active.len(), 1);
        assert_eq!(scheduler.cache.available(), 2);

        scheduler.step();

        assert!(!scheduler.has_work());
        assert_eq!(scheduler.cache.available(), 5);
    }

    #[test]
    fn cancelling_active_request_frees_cache_for_waiting_request() {
        let mut scheduler = Scheduler::new(2, 5);

        scheduler.add_request(Request::new(1, 4)).unwrap();
        scheduler.add_request(Request::new(2, 3)).unwrap();

        scheduler.step();

        assert_eq!(scheduler.cache.available(), 1);
        assert_eq!(scheduler.waiting.len(), 1);

        assert!(scheduler.cancel(1));

        assert!(scheduler.active.is_empty());
        assert_eq!(scheduler.cache.available(), 5);

        scheduler.step();

        assert_eq!(scheduler.active[0].id, 2);
        assert!(scheduler.waiting.is_empty());
        assert_eq!(scheduler.cache.available(), 2);
    }

    #[test]
    fn cancelling_waiting_request_preserves_cache_and_queue_order() {
        let mut scheduler = Scheduler::new(1, 10);

        scheduler.add_request(Request::new(1, 4)).unwrap();
        scheduler.add_request(Request::new(2, 2)).unwrap();
        scheduler.add_request(Request::new(3, 2)).unwrap();

        scheduler.step();

        let available = scheduler.cache.available();

        assert!(scheduler.cancel(2));

        assert_eq!(scheduler.cache.available(), available);
        assert_eq!(scheduler.waiting.len(), 1);
        assert_eq!(scheduler.waiting[0].id, 3);
    }

    #[test]
    fn cancelling_twice_does_not_release_cache_twice() {
        let mut scheduler = Scheduler::new(1, 5);

        scheduler.add_request(Request::new(1, 4)).unwrap();
        scheduler.step();

        assert!(scheduler.cancel(1));
        assert!(!scheduler.cancel(1));
        assert!(!scheduler.cancel(99));

        assert!(!scheduler.has_work());
        assert_eq!(scheduler.cache.available(), 5);
    }

    #[test]
    fn final_token_event_precedes_finished_event() {
        let mut scheduler = Scheduler::new(1, 5);

        scheduler.add_request(Request::new(1, 1)).unwrap();

        assert_eq!(
            scheduler.step(),
            vec![
                super::SchedulerEvent::TokenGenerated {
                    id: 1,
                    count: 1,
                    token: "token_1".to_string(),
                },
                super::SchedulerEvent::Finished { id: 1 },
            ]
        );

        assert!(scheduler.step().is_empty());
        assert_eq!(scheduler.cache.available(), 5);
    }

    #[test]
    fn tokens_stay_with_the_correct_request_when_batch_changes() {
        use super::SchedulerEvent::{Finished, TokenGenerated};

        let mut scheduler = Scheduler::new(2, 10);

        scheduler.add_request(Request::new(1, 1)).unwrap();
        scheduler.add_request(Request::new(2, 3)).unwrap();
        scheduler.add_request(Request::new(3, 2)).unwrap();

        assert_eq!(
            scheduler.step(),
            vec![
                TokenGenerated {
                    id: 1,
                    count: 1,
                    token: "token_1".to_string(),
                },
                Finished { id: 1 },
                TokenGenerated {
                    id: 2,
                    count: 1,
                    token: "token_1".to_string(),
                },
            ]
        );

        assert_eq!(
            scheduler.step(),
            vec![
                TokenGenerated {
                    id: 2,
                    count: 2,
                    token: "token_2".to_string(),
                },
                TokenGenerated {
                    id: 3,
                    count: 1,
                    token: "token_1".to_string(),
                },
            ]
        );

        assert_eq!(
            scheduler.step(),
            vec![
                TokenGenerated {
                    id: 2,
                    count: 3,
                    token: "token_3".to_string(),
                },
                Finished { id: 2 },
                TokenGenerated {
                    id: 3,
                    count: 2,
                    token: "token_2".to_string(),
                },
                Finished { id: 3 },
            ]
        );

        assert!(!scheduler.has_work());
        assert_eq!(scheduler.cache.available(), 10);
    }

    #[test]
    fn oversized_request_reports_required_and_available_capacity() {
        let mut scheduler = Scheduler::new(2, 5);

        assert_eq!(
            scheduler.add_request(Request::new(7, 6)),
            Err(crate::error::AdmissionError::CacheCapacityExceeded {
                id: 7,
                required: 6,
                capacity: 5,
            })
        );

        assert!(!scheduler.has_work());
    }

    #[test]
    fn stats_track_admission_cancellation_and_completion() {
        use super::SchedulerStats;

        let mut scheduler = Scheduler::new(2, 5);

        scheduler.add_request(Request::new(1, 4)).unwrap();
        scheduler.add_request(Request::new(2, 2)).unwrap();

        assert_eq!(
            scheduler.stats(),
            SchedulerStats {
                active_requests: 0,
                waiting_requests: 2,
                cache_used: 0,
                cache_reserved: 0,
                cache_capacity: 5,
            }
        );

        scheduler.step();

        assert_eq!(
            scheduler.stats(),
            SchedulerStats {
                active_requests: 1,
                waiting_requests: 1,
                cache_used: 1,
                cache_reserved: 4,
                cache_capacity: 5,
            }
        );

        assert!(scheduler.cancel(1));
        scheduler.step();

        assert_eq!(
            scheduler.stats(),
            SchedulerStats {
                active_requests: 1,
                waiting_requests: 0,
                cache_used: 1,
                cache_reserved: 2,
                cache_capacity: 5,
            }
        );

        scheduler.step();

        assert_eq!(
            scheduler.stats(),
            SchedulerStats {
                active_requests: 0,
                waiting_requests: 0,
                cache_used: 0,
                cache_reserved: 0,
                cache_capacity: 5,
            }
        );
    }

    #[test]
    fn cache_usage_grows_with_generation_and_is_reclaimed() {
        let mut scheduler = Scheduler::new(1, 10);

        scheduler.add_request(Request::new(1, 4)).unwrap();

        assert_eq!(scheduler.stats().cache_used, 0);
        assert_eq!(scheduler.stats().cache_reserved, 0);

        scheduler.step();

        assert_eq!(scheduler.stats().cache_used, 1);
        assert_eq!(scheduler.stats().cache_reserved, 4);

        scheduler.step();

        assert_eq!(scheduler.stats().cache_used, 2);
        assert_eq!(scheduler.stats().cache_reserved, 4);

        assert!(scheduler.cancel(1));

        assert_eq!(scheduler.stats().cache_used, 0);
        assert_eq!(scheduler.stats().cache_reserved, 0);

        scheduler.add_request(Request::new(2, 2)).unwrap();

        scheduler.step();

        assert_eq!(scheduler.stats().cache_used, 1);
        assert_eq!(scheduler.stats().cache_reserved, 2);

        scheduler.step();

        assert_eq!(scheduler.stats().cache_used, 0);
        assert_eq!(scheduler.stats().cache_reserved, 0);
    }
}
