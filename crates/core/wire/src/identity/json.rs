//! Zero-dependency RFC 8259 JSON snapshot serializer for [`FleetDirectory`].
//!
//! [`FleetDirectory::write_json`] works in `#![no_std]` with zero heap allocation, zero `unsafe`,
//! zero floating-point, and zero 64-bit division. When `feature = "std"` is enabled,
//! [`FleetDirectory::to_json`] returns an owned `String` snapshot directly.

use core::fmt::{self, Write};

use super::{
    CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, CAP_PARAMS, CAP_TELEMETRY,
    CAP_TOUCH, CAP_VISION, CAP_WEB, FleetDirectory, FleetEntry, FleetNodeState, chip_arch,
};

const CAP_NAMES: [(u32, &str); 10] = [
    (CAP_CAMERA, "camera"),
    (CAP_VISION, "vision"),
    (CAP_DISPLAY, "display"),
    (CAP_TOUCH, "touch"),
    (CAP_OTA, "ota"),
    (CAP_PARAMS, "params"),
    (CAP_CLOCKSYNC, "clocksync"),
    (CAP_WEB, "web"),
    (CAP_TELEMETRY, "telemetry"),
    (CAP_HEALTH, "health"),
];

#[inline]
const fn hex_nibble(nibble: u8) -> u8 {
    let v = nibble & 0x0F;
    if v < 10 { b'0' + v } else { b'a' + (v - 10) }
}

const fn state_name(state: FleetNodeState) -> &'static str {
    match state {
        FleetNodeState::Online => "online",
        FleetNodeState::Stale => "stale",
        FleetNodeState::Dead => "dead",
    }
}

const fn chip_arch_name(code: u8) -> &'static str {
    match code {
        chip_arch::RV32IMC => "rv32imc",
        chip_arch::RV32IMAC => "rv32imac",
        chip_arch::RV32IMAFC => "rv32imafc",
        chip_arch::XTENSA_LX7 => "xtensa_lx7",
        chip_arch::ARM_CORTEX_M0P => "arm_cortex_m0p",
        chip_arch::ARM_CORTEX_M4F => "arm_cortex_m4f",
        chip_arch::AARCH64 => "aarch64",
        chip_arch::X86_64 => "x86_64",
        _ => "unknown",
    }
}

fn write_hex_bytes<W: Write>(out: &mut W, bytes: &[u8]) -> fmt::Result {
    for &b in bytes {
        out.write_char(char::from(hex_nibble(b >> 4)))?;
        out.write_char(char::from(hex_nibble(b)))?;
    }
    Ok(())
}

fn write_hex_u32<W: Write>(out: &mut W, value: u32) -> fmt::Result {
    write_hex_bytes(out, &value.to_be_bytes())
}

fn write_json_ascii_bytes<W: Write>(out: &mut W, bytes: &[u8]) -> fmt::Result {
    out.write_char('"')?;
    for &b in bytes {
        match b {
            b'"' => out.write_str("\\\"")?,
            b'\\' => out.write_str("\\\\")?,
            0x20..=0x7E => out.write_char(char::from(b))?,
            other => {
                out.write_str("\\u00")?;
                out.write_char(char::from(hex_nibble(other >> 4)))?;
                out.write_char(char::from(hex_nibble(other)))?;
            }
        }
    }
    out.write_char('"')
}

fn write_u32<W: Write>(out: &mut W, value: u32) -> fmt::Result {
    let mut buf = fmt::NumBuffer::new();
    out.write_str(value.format_into(&mut buf))
}

fn write_usize<W: Write>(out: &mut W, value: usize) -> fmt::Result {
    let mut buf = fmt::NumBuffer::new();
    out.write_str(value.format_into(&mut buf))
}

fn write_i16<W: Write>(out: &mut W, value: i16) -> fmt::Result {
    let mut buf = fmt::NumBuffer::new();
    out.write_str(value.format_into(&mut buf))
}

fn write_entry<W: Write>(out: &mut W, slot: usize, entry: &FleetEntry, now_ms: u32) -> fmt::Result {
    let d = &entry.descriptor;
    let age_ms = now_ms.wrapping_sub(entry.last_seen_ms);
    out.write_str("{\"slot\":")?;
    write_usize(out, slot)?;
    out.write_str(",\"state\":\"")?;
    out.write_str(state_name(entry.state))?;
    out.write_str("\",\"family_code\":")?;
    write_u32(out, u32::from(d.family_code))?;
    out.write_str(",\"serial\":\"")?;
    write_hex_bytes(out, d.serial())?;
    out.write_str("\",\"chip_arch\":\"")?;
    out.write_str(chip_arch_name(d.chip_arch))?;
    out.write_str("\",\"chip_arch_code\":")?;
    write_u32(out, u32::from(d.chip_arch))?;
    out.write_str(",\"firmware_version\":")?;
    write_u32(out, d.firmware_version)?;
    out.write_str(",\"ofw1_hash\":\"")?;
    write_hex_u32(out, d.ofw1_hash)?;
    out.write_str("\",\"cap_bits\":")?;
    write_u32(out, d.cap_bits)?;
    out.write_str(",\"caps\":[")?;
    let mut first_cap = true;
    for &(bit, name) in &CAP_NAMES {
        if d.has_cap(bit) {
            if !first_cap {
                out.write_char(',')?;
            }
            first_cap = false;
            out.write_char('"')?;
            out.write_str(name)?;
            out.write_char('"')?;
        }
    }
    out.write_str("],\"stream\":")?;
    if d.stream_w == 0 && d.stream_h == 0 && d.fourcc == [0; 4] {
        out.write_str("null")?;
    } else {
        out.write_str("{\"width\":")?;
        write_u32(out, u32::from(d.stream_w))?;
        out.write_str(",\"height\":")?;
        write_u32(out, u32::from(d.stream_h))?;
        out.write_str(",\"fourcc\":")?;
        write_json_ascii_bytes(out, &d.fourcc)?;
        out.write_char('}')?;
    }
    out.write_str(",\"last_seen_ms\":")?;
    write_u32(out, entry.last_seen_ms)?;
    out.write_str(",\"age_ms\":")?;
    write_u32(out, age_ms)?;
    out.write_str(",\"updates\":")?;
    write_u32(out, entry.updates)?;
    out.write_str(",\"version_changes\":")?;
    write_u32(out, entry.version_changes)?;
    out.write_str(",\"reboots\":")?;
    write_u32(out, entry.reboots)?;
    out.write_str(",\"health\":")?;
    match &entry.last_health {
        None => out.write_str("null")?,
        Some(h) => {
            out.write_str("{\"uptime_ms\":")?;
            write_u32(out, h.uptime_ms)?;
            out.write_str(",\"reset_reason\":")?;
            write_u32(out, u32::from(h.reset_reason))?;
            out.write_str(",\"boot_count\":")?;
            write_u32(out, u32::from(h.boot_count))?;
            out.write_str(",\"free_ram_kb\":")?;
            write_u32(out, u32::from(h.free_ram_kb))?;
            out.write_str(",\"cpu_permille\":")?;
            write_u32(out, u32::from(h.cpu_permille))?;
            out.write_str(",\"temp_cdeg\":")?;
            write_i16(out, h.temp_cdeg)?;
            out.write_str(",\"active_drops\":")?;
            write_u32(out, h.active_drops)?;
            out.write_str(",\"flags\":")?;
            write_u32(out, u32::from(h.flags))?;
            out.write_char('}')?;
        }
    }
    out.write_char('}')
}

impl<const N: usize> FleetDirectory<N> {
    /// Serializes a full snapshot of the directory as compact RFC 8259 JSON into `out`.
    ///
    /// Works in `#![no_std]` with zero heap allocations.
    ///
    /// # Errors
    ///
    /// Returns [`fmt::Error`] if `out` rejects a write (for example a fixed-size stack buffer
    /// running out of space).
    pub fn write_json<W: Write>(&self, now_ms: u32, out: &mut W) -> fmt::Result {
        out.write_str("{\"version\":1,\"now_ms\":")?;
        write_u32(out, now_ms)?;
        out.write_str(",\"capacity\":")?;
        write_usize(out, N)?;
        out.write_str(",\"count\":")?;
        write_usize(out, self.len())?;
        out.write_str(",\"online\":")?;
        write_usize(out, self.count_online())?;
        out.write_str(",\"nodes\":[")?;
        let mut first = true;
        for slot in 0..N {
            let Some(entry) = self.get(slot) else {
                continue;
            };
            if !first {
                out.write_char(',')?;
            }
            first = false;
            write_entry(out, slot, entry, now_ms)?;
        }
        out.write_str("]}")
    }

    /// Serializes a full snapshot of the directory as an owned compact JSON `String`.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn to_json(&self, now_ms: u32) -> std::string::String {
        let mut out = std::string::String::with_capacity(64 + self.len() * 320);
        let _ = self.write_json(now_ms, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use core::fmt::{self, Write};

    use crate::health::{
        HEALTH_FLAG_CLOCK_LOCKED, HEALTH_FLAG_STREAMING, HealthBeacon, health_reset,
    };
    use crate::identity::{
        CAP_CAMERA, CAP_CLOCKSYNC, CAP_DISPLAY, CAP_HEALTH, CAP_OTA, FleetDirectory,
        FleetDirectoryConfig, NodeDescriptor, chip_arch,
    };

    struct FixedBuf<const N: usize> {
        buf: [u8; N],
        len: usize,
    }

    impl<const N: usize> FixedBuf<N> {
        const fn new() -> Self {
            Self {
                buf: [0; N],
                len: 0,
            }
        }

        fn as_str(&self) -> &str {
            core::str::from_utf8(&self.buf[..self.len]).unwrap()
        }
    }

    impl<const N: usize> Write for FixedBuf<N> {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            let bytes = s.as_bytes();
            let end = self.len.checked_add(bytes.len()).ok_or(fmt::Error)?;
            if end > N {
                return Err(fmt::Error);
            }
            self.buf[self.len..end].copy_from_slice(bytes);
            self.len = end;
            Ok(())
        }
    }

    #[test]
    fn empty_directory_json_is_valid_and_compact() {
        let dir = FleetDirectory::<4>::new();
        let mut fixed = FixedBuf::<256>::new();
        dir.write_json(123, &mut fixed).unwrap();
        let expected = r#"{"version":1,"now_ms":123,"capacity":4,"count":0,"online":0,"nodes":[]}"#;
        assert_eq!(fixed.as_str(), expected);
        #[cfg(feature = "std")]
        assert_eq!(dir.to_json(123), expected);
    }

    #[test]
    fn multi_node_directory_json_serializes_descriptors_health_states_and_escapes() {
        let mut dir = FleetDirectory::<4>::with_config(FleetDirectoryConfig {
            stale_ms: 500,
            dead_ms: 1_000,
            evict_dead_ms: 0,
        });
        let d0 = NodeDescriptor::from_serial(1, chip_arch::RV32IMAFC, &[0xDE, 0xAD, 0x00, 0x01])
            .unwrap()
            .with_firmware(2, 0x00AB_CDEF)
            .with_caps(CAP_CAMERA | CAP_OTA | CAP_CLOCKSYNC | CAP_HEALTH)
            .with_stream(320, 240, *b"BTC4");
        let d1 = NodeDescriptor::from_serial(1, chip_arch::XTENSA_LX7, &[0x01, 0x02])
            .unwrap()
            .with_firmware(1, 0x1122_3344)
            .with_caps(CAP_DISPLAY)
            .with_stream(160, 120, [b'"', b'\\', 0x01, b'Z']);

        let _ = dir.observe_descriptor(100, d0).unwrap();
        let _ = dir.observe_descriptor(100, d1).unwrap();
        let _ = dir
            .observe_health(
                0,
                1_200,
                HealthBeacon {
                    uptime_ms: 1_180,
                    reset_reason: health_reset::POWER_ON,
                    boot_count: 1,
                    free_ram_kb: 320,
                    cpu_permille: 420,
                    temp_cdeg: 3_700,
                    active_drops: 0,
                    flags: HEALTH_FLAG_CLOCK_LOCKED | HEALTH_FLAG_STREAMING,
                },
            )
            .unwrap();
        dir.poll(1_200, |_| {});

        let mut fixed = FixedBuf::<2048>::new();
        dir.write_json(1_250, &mut fixed).unwrap();
        let s = fixed.as_str();

        assert!(s.starts_with(
            r#"{"version":1,"now_ms":1250,"capacity":4,"count":2,"online":1,"nodes":["#
        ));
        assert!(s.ends_with("]}"));
        assert!(s.contains(r#""serial":"dead0001""#));
        assert!(s.contains(r#""chip_arch":"rv32imafc""#));
        assert!(s.contains(r#""ofw1_hash":"00abcdef""#));
        assert!(s.contains(r#""caps":["camera","ota","clocksync","health"]"#));
        assert!(s.contains(r#""stream":{"width":320,"height":240,"fourcc":"BTC4"}"#));
        assert!(s.contains(r#""health":{"uptime_ms":1180,"reset_reason":1,"boot_count":1,"free_ram_kb":320,"cpu_permille":420,"temp_cdeg":3700,"active_drops":0,"flags":34}"#));
        assert!(s.contains(r#""state":"dead""#));
        assert!(s.contains(r#""fourcc":"\"\\\u0001Z""#));
        assert!(s.contains(r#""health":null"#));
        // Balanced braces and brackets.
        assert_eq!(s.matches('{').count(), s.matches('}').count());
        assert_eq!(s.matches('[').count(), s.matches(']').count());
        #[cfg(feature = "std")]
        assert_eq!(dir.to_json(1_250), s);
    }
}
