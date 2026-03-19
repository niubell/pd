//! Timestamp generation logic compatible with the Go TSO oracle.

use std::time::Duration;

use anyhow::{bail, Result};

use crate::proto::pdpb::Timestamp;

pub const PHYSICAL_SHIFT_BITS: u64 = 18;
pub const LOGICAL_MASK: u64 = (1 << PHYSICAL_SHIFT_BITS) - 1;
pub const MAX_LOGICAL: i64 = 1 << 18;
const UPDATE_TIMESTAMP_GUARD_MS: i64 = 1;

/// In-memory timestamp window for one TSO allocator.
#[derive(Clone, Debug, Default)]
pub struct OracleState {
    physical_ms: i64,
    logical: i64,
    last_saved_ms: i64,
    initialized: bool,
}

impl OracleState {
    /// Returns whether the in-memory timestamp is initialized.
    pub fn is_initialized(&self) -> bool {
        self.initialized
    }

    /// Returns the currently visible physical and logical parts.
    pub fn current(&self) -> Option<Timestamp> {
        self.initialized.then_some(Timestamp {
            physical: self.physical_ms,
            logical: self.logical,
            suffix_bits: 0,
        })
    }

    /// Synchronizes the in-memory window with persisted state and returns the new persisted deadline in milliseconds.
    pub fn sync_timestamp(
        &mut self,
        now_ms: i64,
        persisted_ns: Option<u64>,
        save_interval: Duration,
    ) -> Result<u64> {
        let persisted_ms = persisted_ns
            .map(|value| (value / 1_000_000) as i64)
            .unwrap_or_default();
        let next_ms = if now_ms - persisted_ms < UPDATE_TIMESTAMP_GUARD_MS {
            persisted_ms + UPDATE_TIMESTAMP_GUARD_MS
        } else {
            now_ms
        };
        let save_ms = next_ms + save_interval.as_millis() as i64;
        self.physical_ms = next_ms;
        self.logical = 0;
        self.last_saved_ms = save_ms;
        self.initialized = true;
        Ok((save_ms as u64) * 1_000_000)
    }

    /// Advances the in-memory window if needed and returns a new persisted deadline in nanoseconds when persistence is required.
    pub fn update_timestamp(
        &mut self,
        now_ms: i64,
        update_interval: Duration,
        save_interval: Duration,
    ) -> Result<Option<u64>> {
        if !self.initialized {
            bail!("timestamp in memory has not been initialized");
        }
        let mut next_ms = None;
        if now_ms - self.physical_ms > UPDATE_TIMESTAMP_GUARD_MS {
            next_ms = Some(now_ms);
        } else if self.logical > MAX_LOGICAL / 2 {
            next_ms = Some(self.physical_ms + 1);
        }
        let Some(next_ms) = next_ms else {
            return Ok(None);
        };
        if self.last_saved_ms - next_ms <= UPDATE_TIMESTAMP_GUARD_MS {
            let save_ms = next_ms + save_interval.as_millis() as i64;
            self.last_saved_ms = save_ms;
            self.physical_ms = next_ms;
            self.logical = 0;
            return Ok(Some((save_ms as u64) * 1_000_000));
        }
        self.physical_ms = next_ms;
        self.logical = 0;
        let _ = update_interval;
        Ok(None)
    }

    /// Generates a timestamp for the requested count.
    pub fn generate(&mut self, count: u32) -> Result<Timestamp> {
        if count == 0 {
            bail!("tso count should be positive");
        }
        if !self.initialized {
            bail!("timestamp in memory has not been initialized");
        }
        self.logical += i64::from(count);
        if self.logical >= MAX_LOGICAL {
            bail!("logical part overflow");
        }
        Ok(Timestamp {
            physical: self.physical_ms,
            logical: self.logical,
            suffix_bits: 0,
        })
    }

    /// Resets the TSO state and returns a new persisted deadline when persistence is required.
    pub fn reset(
        &mut self,
        tso: u64,
        ignore_smaller: bool,
        skip_upper_bound_check: bool,
        save_interval: Duration,
        max_reset_ts_gap: Duration,
    ) -> Result<Option<u64>> {
        if !self.initialized {
            bail!("timestamp in memory has not been initialized");
        }
        let next_physical_ms = (tso >> PHYSICAL_SHIFT_BITS) as i64;
        let next_logical = (tso & LOGICAL_MASK) as i64;
        let physical_diff = next_physical_ms - self.physical_ms;
        let logical_diff = next_logical - self.logical;
        if physical_diff < 0 {
            if ignore_smaller {
                return Ok(None);
            }
            bail!("the specified ts is smaller than now");
        }
        if physical_diff == 0 && logical_diff <= 0 {
            if ignore_smaller {
                return Ok(None);
            }
            bail!("the specified counter is smaller than now");
        }
        if !skip_upper_bound_check && physical_diff >= max_reset_ts_gap.as_millis() as i64 {
            bail!("the specified ts is too larger than now");
        }
        let persist = if self.last_saved_ms - next_physical_ms <= UPDATE_TIMESTAMP_GUARD_MS {
            let save_ms = next_physical_ms + save_interval.as_millis() as i64;
            self.last_saved_ms = save_ms;
            Some((save_ms as u64) * 1_000_000)
        } else {
            None
        };
        self.physical_ms = next_physical_ms;
        self.logical = next_logical;
        Ok(persist)
    }

    /// Clears the in-memory timestamp.
    pub fn clear(&mut self) {
        self.physical_ms = 0;
        self.logical = 0;
        self.last_saved_ms = 0;
        self.initialized = false;
    }
}

/// Composes a TSO from physical milliseconds and logical counter.
pub fn compose_tso(physical_ms: i64, logical: i64) -> u64 {
    ((physical_ms as u64) << PHYSICAL_SHIFT_BITS) | ((logical as u64) & LOGICAL_MASK)
}

/// Parses a TSO into its physical milliseconds and logical counter.
pub fn parse_tso(tso: u64) -> (i64, i64) {
    (
        (tso >> PHYSICAL_SHIFT_BITS) as i64,
        (tso & LOGICAL_MASK) as i64,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compose_tso() {
        assert_eq!(compose_tso(1_704_164_645_678, 42), 446_736_536_876_613_674);
        assert_eq!(parse_tso(446_736_536_876_613_674), (1_704_164_645_678, 42));
    }

    #[test]
    fn test_sync_and_generate() {
        let mut state = OracleState::default();
        let save_ns = state
            .sync_timestamp(1_000, Some(999_000_000), Duration::from_secs(3))
            .unwrap();
        assert_eq!(save_ns, 4_000_000_000);
        let ts = state.generate(1).unwrap();
        assert_eq!(ts.physical, 1_000);
        assert_eq!(ts.logical, 1);
    }

    #[test]
    fn test_reset() {
        let mut state = OracleState::default();
        state
            .sync_timestamp(1_000, None, Duration::from_secs(3))
            .unwrap();
        let persist = state
            .reset(
                compose_tso(1_010, 10),
                false,
                false,
                Duration::from_secs(3),
                Duration::from_secs(24 * 60 * 60),
            )
            .unwrap();
        assert_eq!(persist, None);
        let ts = state.generate(1).unwrap();
        assert_eq!(ts.physical, 1_010);
        assert_eq!(ts.logical, 11);
    }

    #[test]
    fn test_parse_tso() {
        let tso = compose_tso(1_234, 56);
        assert_eq!(parse_tso(tso), (1_234, 56));
    }

    #[test]
    fn test_clear_and_current_state() {
        let mut state = OracleState::default();
        assert!(!state.is_initialized());
        assert_eq!(state.current(), None);

        state
            .sync_timestamp(10, Some(9_000_000), Duration::from_secs(1))
            .unwrap();
        assert!(state.is_initialized());
        assert_eq!(state.current().unwrap().physical, 10);

        state.clear();
        assert!(!state.is_initialized());
        assert_eq!(state.current(), None);
    }

    #[test]
    fn test_update_timestamp_requires_initialization() {
        let error = OracleState::default()
            .update_timestamp(1_000, Duration::from_millis(50), Duration::from_secs(1))
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("timestamp in memory has not been initialized"));
    }

    #[test]
    fn test_update_timestamp_advances_and_persists_when_window_expires() {
        let mut state = OracleState::default();
        state
            .sync_timestamp(1_000, Some(999_000_000), Duration::from_secs(3))
            .unwrap();

        let persisted = state
            .update_timestamp(4_000, Duration::from_millis(50), Duration::from_secs(3))
            .unwrap();
        assert_eq!(persisted, Some(7_000_000_000));
        assert_eq!(state.current().unwrap().physical, 4_000);
        assert_eq!(state.current().unwrap().logical, 0);
    }

    #[test]
    fn test_update_timestamp_advances_without_persist_when_save_window_is_large() {
        let mut state = OracleState::default();
        state
            .sync_timestamp(1_000, Some(999_000_000), Duration::from_secs(30))
            .unwrap();

        let persisted = state
            .update_timestamp(1_010, Duration::from_millis(50), Duration::from_secs(30))
            .unwrap();
        assert_eq!(persisted, None);
        assert_eq!(state.current().unwrap().physical, 1_010);
    }

    #[test]
    fn test_generate_rejects_invalid_requests() {
        let mut state = OracleState::default();
        assert!(state
            .generate(1)
            .unwrap_err()
            .to_string()
            .contains("not been initialized"));

        state
            .sync_timestamp(1_000, None, Duration::from_secs(3))
            .unwrap();
        assert_eq!(
            state.generate(0).unwrap_err().to_string(),
            "tso count should be positive"
        );

        state.logical = MAX_LOGICAL - 1;
        assert_eq!(
            state.generate(1).unwrap_err().to_string(),
            "logical part overflow"
        );
    }

    #[test]
    fn test_reset_validates_smaller_and_upper_bound_requests() {
        let mut state = OracleState::default();
        state
            .sync_timestamp(1_000, None, Duration::from_secs(3))
            .unwrap();
        let current = compose_tso(1_000, 0);

        let smaller = state
            .reset(
                current,
                false,
                false,
                Duration::from_secs(3),
                Duration::from_secs(24 * 60 * 60),
            )
            .unwrap_err();
        assert!(smaller
            .to_string()
            .contains("the specified counter is smaller than now"));

        let ignored = state
            .reset(
                current,
                true,
                false,
                Duration::from_secs(3),
                Duration::from_secs(24 * 60 * 60),
            )
            .unwrap();
        assert_eq!(ignored, None);

        let too_large = state
            .reset(
                compose_tso(1_000 + 86_400_000, 1),
                false,
                false,
                Duration::from_secs(3),
                Duration::from_secs(24 * 60 * 60),
            )
            .unwrap_err();
        assert!(too_large
            .to_string()
            .contains("the specified ts is too larger than now"));
    }
}
