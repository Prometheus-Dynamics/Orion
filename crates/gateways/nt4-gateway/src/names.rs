//! The hasher of the accepted NT4 names, looked up once for every value an NT4 client writes.
//!
//! A multiply-and-add over eight bytes at a time, as `rustc-hash` does, in place of the
//! standard library's SipHash, which costs about 260 instructions a lookup here. Resistance to
//! chosen collisions is not needed: the map holds only the names the mapping accepts, and a name
//! a client writes is only looked up, never added.

use std::hash::{BuildHasherDefault, Hasher};

/// Builds a [`NameHasher`].
pub(crate) type Names = BuildHasherDefault<NameHasher>;

/// The odd constant `rustc-hash` multiplies by.
const K: u64 = 0xf135_7aea_2e62_a9c5;

/// See the module.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NameHasher(u64);

impl NameHasher {
    const fn add(&mut self, word: u64) {
        self.0 = self.0.wrapping_add(word).wrapping_mul(K);
    }
}

impl Hasher for NameHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.add(u64::from_le_bytes(*word));
        }
        if !rest.is_empty() {
            let mut eight = [0; 8];
            eight[..rest.len()].copy_from_slice(rest);
            self.add(u64::from_le_bytes(eight));
        }
    }

    fn write_u8(&mut self, byte: u8) {
        self.add(u64::from(byte));
    }

    fn finish(&self) -> u64 {
        // The high bits pick the group and the low the bucket: both get the mixed bits.
        self.0.rotate_left(26)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::Names;

    #[test]
    fn names_that_differ_anywhere_are_told_apart() {
        let names: Vec<String> = (0..500)
            .flat_map(|i| {
                [
                    format!("/robot/in/t{i}"),
                    format!("/r{i}"),
                    format!("{i}/x"),
                ]
            })
            .collect();
        let map: HashMap<&str, usize, Names> = names
            .iter()
            .enumerate()
            .map(|(at, n)| (n.as_str(), at))
            .collect();
        for (at, name) in names.iter().enumerate() {
            assert_eq!(map.get(name.as_str()), Some(&at));
        }
        assert_eq!(map.get("/robot/in/t500"), None);
        assert_eq!(map.get("/robot/in/t1\0"), None);
    }
}
