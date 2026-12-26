const FASTRAND_2_5_WORD_STEP: u64 = 0x2d35_8dcc_aa6c_78a5;
const FASTRAND_2_5_MIX: u64 = 0x8bb8_4b93_962e_acc9;

pub static ZERO_CHUNK: [u8; 64 * 1024] = [0; 64 * 1024];

#[derive(Default)]
pub struct PayloadBuf(Vec<u8>);

impl PayloadBuf {
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    pub fn fill(&mut self, seed: Option<u64>, size: usize) -> &[u8] {
        if self.0.len() < size {
            self.0.resize(size, 0);
        }
        let slice = &mut self.0[..size];
        if let Some(seed) = seed {
            fill(seed, slice);
        }
        slice
    }

    pub fn as_slice(&self, size: usize) -> &[u8] {
        &self.0[..size]
    }

    pub fn for_each_tile(
        &mut self,
        seed: Option<u64>,
        offset: usize,
        length: usize,
        tile_size: usize,
        mut on_tile: impl FnMut(&[u8]),
    ) {
        if self.0.len() < length {
            self.0.resize(length, 0);
        }
        for (index, tile) in self.0[..length].chunks_mut(tile_size).enumerate() {
            if let Some(seed) = seed {
                fill_at(seed, offset + index * tile_size, tile);
            }
            on_tile(tile);
        }
    }
}

#[inline(always)]
const fn wyrand_word(state: u64) -> u64 {
    let t = (state as u128).wrapping_mul((state ^ FASTRAND_2_5_MIX) as u128);
    (t as u64) ^ ((t >> 64) as u64)
}

#[inline(always)]
const fn state_before_word(seed: u64, word_index: u64) -> u64 {
    seed.wrapping_add(word_index.wrapping_mul(FASTRAND_2_5_WORD_STEP))
}

#[inline]
pub fn fill(seed: u64, out: &mut [u8]) {
    fill_aligned(seed, out);
}

#[inline]
pub fn fill_at(seed: u64, offset: usize, mut out: &mut [u8]) {
    if out.is_empty() {
        return;
    }
    let word = (offset / 8) as u64;
    let rem = offset % 8;
    let mut state = state_before_word(seed, word);
    if rem != 0 {
        state = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let bytes = wyrand_word(state).to_ne_bytes();
        let take = (8 - rem).min(out.len());
        out[..take].copy_from_slice(&bytes[rem..rem + take]);
        out = &mut out[take..];
        if out.is_empty() {
            return;
        }
    }
    fill_aligned(state, out);
}

#[inline]
fn fill_aligned(mut state: u64, out: &mut [u8]) {
    let (chunks32, rem32) = out.as_chunks_mut::<32>();
    for chunk in chunks32 {
        let s0 = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let s1 = s0.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let s2 = s1.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let s3 = s2.wrapping_add(FASTRAND_2_5_WORD_STEP);
        state = s3;
        let w0 = wyrand_word(s0).to_ne_bytes();
        let w1 = wyrand_word(s1).to_ne_bytes();
        let w2 = wyrand_word(s2).to_ne_bytes();
        let w3 = wyrand_word(s3).to_ne_bytes();
        chunk[0..8].copy_from_slice(&w0);
        chunk[8..16].copy_from_slice(&w1);
        chunk[16..24].copy_from_slice(&w2);
        chunk[24..32].copy_from_slice(&w3);
    }
    let (chunks8, tail) = rem32.as_chunks_mut::<8>();
    for chunk in chunks8 {
        state = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        *chunk = wyrand_word(state).to_ne_bytes();
    }
    if !tail.is_empty() {
        state = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let bytes = wyrand_word(state).to_ne_bytes();
        tail.copy_from_slice(&bytes[..tail.len()]);
    }
}

#[inline]
pub fn verify_at(seed: u64, offset: usize, mut chunk: &[u8]) -> bool {
    if chunk.is_empty() {
        return true;
    }
    let word = (offset / 8) as u64;
    let rem = offset % 8;
    let mut state = state_before_word(seed, word);
    if rem != 0 {
        state = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let bytes = wyrand_word(state).to_ne_bytes();
        let take = (8 - rem).min(chunk.len());
        if chunk[..take] != bytes[rem..rem + take] {
            return false;
        }
        chunk = &chunk[take..];
        if chunk.is_empty() {
            return true;
        }
    }
    let (chunks32, rem32) = chunk.as_chunks::<32>();
    let mut diff = 0u64;
    for block in chunks32 {
        let s0 = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let s1 = s0.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let s2 = s1.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let s3 = s2.wrapping_add(FASTRAND_2_5_WORD_STEP);
        state = s3;
        let d0 = u64::from_ne_bytes(block[0..8].try_into().unwrap()) ^ wyrand_word(s0);
        let d1 = u64::from_ne_bytes(block[8..16].try_into().unwrap()) ^ wyrand_word(s1);
        let d2 = u64::from_ne_bytes(block[16..24].try_into().unwrap()) ^ wyrand_word(s2);
        let d3 = u64::from_ne_bytes(block[24..32].try_into().unwrap()) ^ wyrand_word(s3);
        diff |= d0 | d1 | d2 | d3;
    }
    if diff != 0 {
        return false;
    }
    let (chunks8, tail) = rem32.as_chunks::<8>();
    for block in chunks8 {
        state = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        if u64::from_ne_bytes(*block) != wyrand_word(state) {
            return false;
        }
    }
    if !tail.is_empty() {
        state = state.wrapping_add(FASTRAND_2_5_WORD_STEP);
        let bytes = wyrand_word(state).to_ne_bytes();
        if tail != &bytes[..tail.len()] {
            return false;
        }
    }
    true
}

#[inline]
pub fn is_zero(chunk: &[u8]) -> bool {
    let (chunks32, rem32) = chunk.as_chunks::<32>();
    for block in chunks32 {
        let w0 = u64::from_ne_bytes(block[0..8].try_into().unwrap());
        let w1 = u64::from_ne_bytes(block[8..16].try_into().unwrap());
        let w2 = u64::from_ne_bytes(block[16..24].try_into().unwrap());
        let w3 = u64::from_ne_bytes(block[24..32].try_into().unwrap());
        if (w0 | w1 | w2 | w3) != 0 {
            return false;
        }
    }
    let (chunks8, tail) = rem32.as_chunks::<8>();
    for block in chunks8 {
        if u64::from_ne_bytes(*block) != 0 {
            return false;
        }
    }
    tail.iter().all(|&b| b == 0)
}

pub struct SeededPayload {
    seed: u64,
    offset: usize,
}

impl SeededPayload {
    #[inline]
    pub const fn at(seed: u64, offset: usize) -> Self {
        Self { seed, offset }
    }

    #[inline]
    pub fn fill(&mut self, data: &mut [u8]) {
        fill_at(self.seed, self.offset, data);
        self.offset += data.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fill_and_verify_match_fastrand_exactly() {
        let mut expected = vec![0u8; 2 * 65536 + 4099];
        for seed in [0u64, 1, 42, 0xdead_beef_cafe_babe, u64::MAX] {
            fastrand::Rng::with_seed(seed).fill(&mut expected);

            for len in [
                0, 1, 2, 7, 8, 9, 15, 16, 24, 31, 32, 33, 63, 64, 65, 4096, 65536, 131075,
            ] {
                let mut got = vec![0xAAu8; len];
                fill(seed, &mut got);
                assert_eq!(got, expected[..len], "fill mismatch seed={seed} len={len}");
                assert!(verify_at(seed, 0, &expected[..len]));
                if len > 0 {
                    for pos in [0, len / 2, len - 1] {
                        let mut bad = expected[..len].to_vec();
                        bad[pos] ^= 1;
                        assert!(
                            !verify_at(seed, 0, &bad),
                            "missed corruption seed={seed} len={len} pos={pos}"
                        );
                    }
                }
            }

            for offset in [0, 1, 3, 7, 8, 9, 31, 32, 33, 65535, 65536, 65539] {
                let slice = &expected[offset..offset + 4099];
                let mut got = vec![0x55u8; slice.len()];
                fill_at(seed, offset, &mut got);
                assert_eq!(got, slice, "fill_at mismatch seed={seed} offset={offset}");
                assert!(verify_at(seed, offset, slice));

                let mut pos = 0;
                for &chunk_len in &[1, 3, 7, 13, 37, 128, 1009, 2901] {
                    let take = chunk_len.min(slice.len() - pos);
                    assert!(verify_at(seed, offset + pos, &slice[pos..pos + take]));
                    pos += take;
                }
                assert_eq!(pos, slice.len());

                for bad_pos in [0, 1, 7, 8, 31, 32, 64, slice.len() - 1] {
                    let mut bad = slice.to_vec();
                    bad[bad_pos] ^= 0x80;
                    assert!(!verify_at(seed, offset, &bad));
                }
            }
        }
    }

    #[test]
    fn is_zero_detects_any_nonzero_byte() {
        for len in [0, 1, 7, 8, 9, 31, 32, 33, 64, 67] {
            let mut buf = vec![0u8; len];
            assert!(is_zero(&buf));
            for i in 0..len {
                buf[i] = 1;
                assert!(!is_zero(&buf));
                buf[i] = 0;
            }
        }
    }
}
