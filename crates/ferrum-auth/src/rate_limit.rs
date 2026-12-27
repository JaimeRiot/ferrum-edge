use std::time::Instant;

use dashmap::DashMap;

/// Decision returned by the GCRA rate limiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub limit: u32,
    pub remaining: u32,
    pub reset_after_secs: u64,
    pub retry_after_secs: u64,
}

/// Lock-free, constant-memory GCRA (Generic Cell Rate Algorithm) rate limiter.
pub struct GcraRateLimiter {
    epoch: Instant,
    state: DashMap<String, u64>,
    max_entries: usize,
}

impl GcraRateLimiter {
    pub fn new(max_entries: usize) -> Self {
        Self {
            epoch: Instant::now(),
            state: DashMap::new(),
            max_entries: max_entries.max(1024),
        }
    }

    /// Checks and updates quota for `key` given sustained `rps` and `burst`.
    pub fn check(&self, key: &str, rps: u32, burst: u32) -> RateLimitDecision {
        let rps = rps.max(1);
        let burst = burst.max(1);

        let now_ns = self.epoch.elapsed().as_nanos() as u64;
        let emission_interval_ns = 1_000_000_000u64 / u64::from(rps);
        let delay_tolerance_ns = emission_interval_ns * u64::from(burst.saturating_sub(1));

        if self.state.len() >= self.max_entries && !self.state.contains_key(key) {
            self.prune_expired(now_ns);
            if self.state.len() >= self.max_entries {
                // Hard cap against high-cardinality flood attacks: gather keys in a block so
                // DashMap's read guard drops before removing (avoiding shard write-lock deadlock).
                let evict_batch: Vec<String> = {
                    self.state
                        .iter()
                        .take(64)
                        .map(|e| e.key().clone())
                        .collect()
                };
                for k in evict_batch {
                    self.state.remove(&k);
                }
            }
        }

        let mut entry = self.state.entry(key.to_string()).or_insert(now_ns);
        let tat = (*entry).max(now_ns);
        let allow_at = tat.saturating_sub(delay_tolerance_ns);

        if now_ns < allow_at {
            let wait_ns = allow_at - now_ns;
            let retry_after_secs = (wait_ns / 1_000_000_000).max(1);
            let reset_after_secs = (tat.saturating_sub(now_ns) / 1_000_000_000).max(1);
            return RateLimitDecision {
                allowed: false,
                limit: burst,
                remaining: 0,
                reset_after_secs,
                retry_after_secs,
            };
        }

        let new_tat = tat + emission_interval_ns;
        *entry = new_tat;

        let used_burst_ns = new_tat.saturating_sub(now_ns);
        let used_tokens = (used_burst_ns / emission_interval_ns) as u32;
        let remaining = burst.saturating_sub(used_tokens);
        let reset_after_secs = used_burst_ns.div_ceil(1_000_000_000);

        RateLimitDecision {
            allowed: true,
            limit: burst,
            remaining,
            reset_after_secs,
            retry_after_secs: 0,
        }
    }

    fn prune_expired(&self, now_ns: u64) {
        self.state.retain(|_, tat| *tat > now_ns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_burst_and_allows_distinct_keys() {
        let limiter = GcraRateLimiter::new(4096);
        for _ in 0..5 {
            assert!(limiter.check("ip:1.2.3.4", 1, 5).allowed);
        }
        let blocked = limiter.check("ip:1.2.3.4", 1, 5);
        assert!(!blocked.allowed);
        assert_eq!(blocked.remaining, 0);
        assert!(blocked.retry_after_secs >= 1);

        // Separate key keeps independent quota
        assert!(limiter.check("ip:5.6.7.8", 1, 5).allowed);
    }

    #[test]
    fn enforces_hard_cap_under_cardinality_flood() {
        let limiter = GcraRateLimiter::new(1024);
        for i in 0..3000 {
            limiter.check(&format!("flood-ip-{i}"), 10, 10);
        }
        assert!(
            limiter.state.len() <= 1024,
            "rate limiter exceeded hard cap: {}",
            limiter.state.len()
        );
    }
}
