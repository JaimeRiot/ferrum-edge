use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use sha2::{Digest, Sha256};

/// Tracks Read-Your-Own-Writes (RYOW) bypass windows per authenticated subject
/// and verifies HMAC-SHA256 signed RYOW tokens (`X-Ferrum-RYOW`).
pub struct RyowTracker {
    window: Duration,
    secret: [u8; 64],
    recent_writers: DashMap<String, Instant>,
}

impl RyowTracker {
    pub fn new(window_ms: u64, raw_secret: &str) -> Self {
        let effective = if raw_secret.is_empty() {
            // Ephemeral per-process fallback key
            format!("ferrum-ryow-{:?}-{}", std::process::id(), now_millis())
        } else {
            raw_secret.to_string()
        };
        let mut key_block = [0u8; 64];
        let bytes = effective.as_bytes();
        if bytes.len() > 64 {
            let digest = Sha256::digest(bytes);
            key_block[..32].copy_from_slice(&digest);
        } else {
            key_block[..bytes.len()].copy_from_slice(bytes);
        }
        Self {
            window: Duration::from_millis(window_ms),
            secret: key_block,
            recent_writers: DashMap::new(),
        }
    }

    pub fn record_write(&self, subject_or_client: &str) {
        if self.window.is_zero() || subject_or_client.is_empty() {
            return;
        }
        if self.recent_writers.len() >= 50_000
            && !self.recent_writers.contains_key(subject_or_client)
        {
            let now = Instant::now();
            self.recent_writers
                .retain(|_, expires_at| *expires_at > now);
            if self.recent_writers.len() >= 50_000 {
                // Gather keys in a block so DashMap's read guard drops before removal.
                let evict_batch: Vec<String> = {
                    self.recent_writers
                        .iter()
                        .take(64)
                        .map(|e| e.key().clone())
                        .collect()
                };
                for k in evict_batch {
                    self.recent_writers.remove(&k);
                }
            }
        }
        self.recent_writers
            .insert(subject_or_client.to_string(), Instant::now() + self.window);
    }

    pub fn should_bypass(
        &self,
        subject_or_client: Option<&str>,
        ryow_header: Option<&str>,
    ) -> bool {
        if let Some(id) = subject_or_client {
            if let Some(exp) = self.recent_writers.get(id) {
                if *exp > Instant::now() {
                    return true;
                }
            }
        }
        if let (Some(token), Some(expected_subj)) = (ryow_header, subject_or_client) {
            return self.verify_token(token, expected_subj);
        }
        false
    }

    pub fn mint_token(&self, subject: &str) -> String {
        let exp_ms = now_millis().saturating_add(self.window.as_millis() as u64);
        let payload = format!("{subject}:{exp_ms}");
        let sig = self.hmac_hex(payload.as_bytes());
        format!("{payload}:{sig}")
    }

    pub fn verify_token(&self, token: &str, expected_subject: &str) -> bool {
        let parts: Vec<&str> = token.rsplitn(2, ':').collect();
        if parts.len() != 2 {
            return false;
        }
        let sig = parts[0];
        let payload = parts[1];
        let expected = self.hmac_hex(payload.as_bytes());
        if !constant_time_eq(sig.as_bytes(), expected.as_bytes()) {
            return false;
        }
        let Some((subj, exp_str)) = payload.rsplit_once(':') else {
            return false;
        };
        if !constant_time_eq(subj.as_bytes(), expected_subject.as_bytes()) {
            return false;
        }
        let Ok(exp_ms) = exp_str.parse::<u64>() else {
            return false;
        };
        now_millis() <= exp_ms
    }

    fn hmac_hex(&self, data: &[u8]) -> String {
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= self.secret[i];
            opad[i] ^= self.secret[i];
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        inner.update(data);
        let inner_hash = inner.finalize();

        let mut outer = Sha256::new();
        outer.update(opad);
        outer.update(inner_hash);
        hex::encode(outer.finalize())
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ryow_record_and_token_roundtrip() {
        let tracker = RyowTracker::new(2000, "test-secret");
        tracker.record_write("user-1");
        assert!(tracker.should_bypass(Some("user-1"), None));
        assert!(!tracker.should_bypass(Some("user-2"), None));

        let token = tracker.mint_token("user-2");
        assert!(tracker.should_bypass(Some("user-2"), Some(&token)));
        // Bound to subject: user-3 cannot spoof user-2's RYOW token
        assert!(!tracker.should_bypass(Some("user-3"), Some(&token)));
        assert!(!tracker.should_bypass(Some("user-2"), Some("user-2:9999999999999:bad")));
    }
}
