//! This board's boot: what a sample's time counts from. A subscriber's cursor is a time, and
//! a time from another boot means nothing here.

use std::sync::OnceLock;

/// This boot: the first 64 bits of the kernel's `boot_id`, which is random for each boot. Zero
/// where it cannot be read: then every cursor is taken as another boot's, and what it asks is
/// sent marked as possibly cut. Cached once per process.
#[must_use]
pub fn boot_id() -> u64 {
    static BOOT_ID: OnceLock<u64> = OnceLock::new();
    *BOOT_ID.get_or_init(|| {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()
            .and_then(|text| parse(text.trim()))
            .unwrap_or(0)
    })
}

/// `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`: its first 64 bits.
fn parse(text: &str) -> Option<u64> {
    let (mut id, mut digits) = (0_u64, 0);
    for byte in text.bytes().filter(|byte| *byte != b'-') {
        let digit = u64::from(char::from(byte).to_digit(16)?);
        if digits < 16 {
            id = id << 4 | digit;
        }
        digits += 1;
    }
    (digits == 32).then_some(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_boot_id_is_read_as_its_bytes_and_another_text_is_not() {
        assert_eq!(
            parse("01234567-89ab-cdef-fedc-ba9876543210"),
            Some(0x0123_4567_89ab_cdef)
        );
        assert_eq!(parse("not an id"), None);
        assert_eq!(parse("0123"), None);
        assert_ne!(boot_id(), 0, "this machine has a boot id");
    }
}
