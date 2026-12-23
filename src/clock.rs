//! Deterministic virtual clock and seeded PRNG primitives.
//!
//! No wall-clock APIs (`Instant`, `SystemTime`) or OS randomness are used inside
//! simulation runs so that any failing seed reproduces bit-for-bit identically.

/// Monotonic simulated clock in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct VirtualClock {
    now_ms: u64,
}

impl VirtualClock {
    pub const fn new(start_ms: u64) -> Self {
        Self { now_ms: start_ms }
    }

    #[inline]
    pub const fn now_ms(&self) -> u64 {
        self.now_ms
    }

    #[inline]
    pub fn advance(&mut self, delta_ms: u64) -> u64 {
        self.now_ms = self.now_ms.saturating_add(delta_ms);
        self.now_ms
    }

    #[inline]
    pub fn advance_to(&mut self, target_ms: u64) -> u64 {
        if target_ms > self.now_ms {
            self.now_ms = target_ms;
        }
        self.now_ms
    }
}

/// Deterministic PRNG seeded via SplitMix64 and stepped with XorShift64*.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimRng {
    state: u64,
}

impl SimRng {
    pub fn from_seed(seed: u64) -> Self {
        // Mix seed with SplitMix64 so seed=0 and nearby seeds diverge immediately.
        let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        let mixed = z ^ (z >> 31);
        Self {
            state: if mixed == 0 { 0xA076_1D64_78BD_642F } else { mixed },
        }
    }

    /// XorShift64* step.
    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    #[inline]
    pub fn gen_range(&mut self, upper_exclusive: u64) -> u64 {
        if upper_exclusive <= 1 {
            return 0;
        }
        self.next_u64() % upper_exclusive
    }

    #[inline]
    pub fn gen_range_inclusive(&mut self, low: u64, high: u64) -> u64 {
        if high <= low {
            return low;
        }
        low + self.gen_range(high - low + 1)
    }

    #[inline]
    pub fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
        if numerator == 0 || denominator == 0 {
            return false;
        }
        if numerator >= denominator {
            return true;
        }
        self.gen_range(denominator) < numerator
    }

    pub fn fork(&self, salt: u64) -> Self {
        Self::from_seed(self.state ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_is_monotonic() {
        let mut c = VirtualClock::new(100);
        assert_eq!(c.now_ms(), 100);
        assert_eq!(c.advance(50), 150);
        assert_eq!(c.advance_to(120), 150);
        assert_eq!(c.advance_to(300), 300);
    }

    #[test]
    fn rng_is_deterministic_for_identical_seeds() {
        let mut a = SimRng::from_seed(42);
        let mut b = SimRng::from_seed(42);
        for _ in 0..128 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
    }

    #[test]
    fn rng_handles_zero_seed_without_degenerating() {
        let mut r = SimRng::from_seed(0);
        let first = r.next_u64();
        let second = r.next_u64();
        assert_ne!(first, 0);
        assert_ne!(first, second);
    }
}
