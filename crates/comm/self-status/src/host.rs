//! The board's vital signs, from the operating system.

use std::path::{Path, PathBuf};

/// The most processor cores whose figures are published, each its own field.
pub const MAX_CORES: usize = 16;
/// The most temperature sensors published, each its own field.
pub const MAX_ZONES: usize = 8;
/// The thermal zones looked for: `thermal_zone0` to `thermal_zone63`.
const ZONES_TRIED: u32 = 64;

/// What a host has to publish, read once, when the topic is declared.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostShape {
    /// How many cores, up to [`MAX_CORES`].
    pub cores: usize,
    /// Each temperature sensor's field name, up to [`MAX_ZONES`], in the order of
    /// [`HostSample::zones`].
    pub zones: Vec<String>,
}

/// One reading of the host.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct HostSample {
    /// Seconds since the board started.
    pub uptime_s: u64,
    /// All memory, in kibibytes.
    pub mem_total_kb: u64,
    /// Memory that can be given to programs without swapping, in kibibytes.
    pub mem_available_kb: u64,
    /// How busy the processors were since the reading before, 0 to 100. `None` on the first
    /// reading, when there is nothing to compare with.
    pub cpu_percent: Option<f64>,
    /// The hottest temperature the board reports, in degrees Celsius. `None` if it reports
    /// none.
    pub temperature_c: Option<f64>,
    /// The load averages over 1, 5 and 15 minutes.
    pub load: [Option<f64>; 3],
    /// How busy each core was since the reading before, 0 to 100, as `cpu_percent`.
    pub cores: [Option<f64>; MAX_CORES],
    /// Each sensor's temperature, in degrees Celsius, in the order of [`HostShape::zones`].
    pub zones: [Option<f64>; MAX_ZONES],
}

/// Something that can read the host. The comm core asks only while someone is watching.
pub trait HostSource {
    /// What it has: its cores and sensors. Asked once, before the first reading. None by
    /// default: then only the figures for the whole board are published.
    fn shape(&mut self) -> HostShape {
        HostShape::default()
    }

    /// Reads the host now.
    fn sample(&mut self) -> HostSample;
}

/// Reads `/proc` and `/sys`.
#[derive(Debug)]
pub struct ProcSource {
    root: PathBuf,
    /// Busy and total processor time at the last reading.
    last_cpu: Option<(u64, u64)>,
    /// The same for each core.
    last_cores: [Option<(u64, u64)>; MAX_CORES],
    /// Each sensor's file, in field order: found when the shape is asked.
    zones: Vec<PathBuf>,
}

impl Default for ProcSource {
    fn default() -> Self {
        Self::new()
    }
}

impl ProcSource {
    /// Reads the running system.
    #[must_use]
    pub fn new() -> Self {
        Self::with_root("/")
    }

    /// Reads a tree shaped like the running system's, under `root`.
    #[must_use]
    pub fn with_root(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            last_cpu: None,
            last_cores: [None; MAX_CORES],
            zones: Vec::new(),
        }
    }

    /// Every thermal zone's number, smallest first. The kernel numbers them from 0, reusing
    /// the lowest free number, so they are found by trying each in turn rather than listing
    /// the directory.
    fn thermal_zones(&self) -> impl Iterator<Item = u32> + '_ {
        (0..ZONES_TRIED).filter(|number| self.zone(*number).is_dir())
    }

    /// A thermal zone's directory.
    fn zone(&self, number: u32) -> PathBuf {
        self.root
            .join(format!("sys/class/thermal/thermal_zone{number}"))
    }

    fn read(&self, path: &str) -> Option<String> {
        std::fs::read_to_string(self.root.join(path.trim_start_matches('/'))).ok()
    }

    fn temperature(&self) -> Option<f64> {
        (0..ZONES_TRIED)
            .filter_map(|number| millidegrees(&self.zone(number).join("temp")))
            .fold(None, |hottest: Option<f64>, reading| {
                Some(hottest.map_or(reading, |hottest| hottest.max(reading)))
            })
    }
}

/// A sensor's field name: `temp_<its type>_c`, the type in lowercase letters, digits and
/// underscores; `temp<number>_c` for one with no type, or a type another sensor has.
fn zone_name(number: u32, kind: Option<&str>, taken: &[String]) -> String {
    let kind: String = kind
        .unwrap_or("")
        .trim()
        .chars()
        .take(24)
        .map(|c| match c.to_ascii_lowercase() {
            c @ ('a'..='z' | '0'..='9') => c,
            _ => '_',
        })
        .collect();
    let name = format!("temp_{kind}_c");
    if kind.is_empty() || taken.contains(&name) {
        format!("temp{number}_c")
    } else {
        name
    }
}

/// `/proc/loadavg`'s three averages.
fn load(text: &str) -> [Option<f64>; 3] {
    let mut fields = text.split_whitespace();
    [(); 3].map(|()| fields.next()?.parse().ok())
}

fn millidegrees(path: &Path) -> Option<f64> {
    let text = std::fs::read_to_string(path).ok()?;
    let reading: f64 = text.trim().parse().ok()?;
    // Rounded to a tenth: the last digits are noise, and a value that never settles would
    // be published on every reading.
    Some((reading / 100.0).round() / 10.0)
}

/// `key:   <number> kB` from `/proc/meminfo`.
fn meminfo(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(key)?.strip_prefix(':'))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// Busy and total processor time from the first line of `/proc/stat`.
fn cpu_times(text: &str) -> Option<(u64, u64)> {
    times(text.lines().next()?.strip_prefix("cpu ")?)
}

/// Each core's busy and total time, by its number, from `/proc/stat`'s `cpu<N>` lines.
fn core_times(text: &str) -> [Option<(u64, u64)>; MAX_CORES] {
    let mut cores = [None; MAX_CORES];
    for line in text.lines().skip(1) {
        let Some(rest) = line.strip_prefix("cpu") else {
            break;
        };
        let Some((number, rest)) = rest.split_once(' ') else {
            continue;
        };
        if let (Ok(number), Some(times)) = (number.parse::<usize>(), times(rest))
            && let Some(core) = cores.get_mut(number)
        {
            *core = Some(times);
        }
    }
    cores
}

/// How busy, 0 to 100 to a tenth, between two readings of busy and total time.
fn busy(before: Option<(u64, u64)>, now: Option<(u64, u64)>) -> Option<f64> {
    match (before, now) {
        (Some((busy_before, total_before)), Some((busy, total))) if total > total_before => {
            let share = (busy - busy_before.min(busy)) as f64 / (total - total_before) as f64;
            Some((share * 1000.0).round() / 10.0)
        }
        _ => None,
    }
}

/// Busy and total time from the numbers of one `/proc/stat` line.
fn times(line: &str) -> Option<(u64, u64)> {
    let mut fields = line.split_whitespace();
    let mut times = [0_u64; 8];
    for time in &mut times {
        *time = fields.next()?.parse().ok()?;
    }
    let total: u64 = times.iter().sum();
    // Idle and waiting on I/O are the two that are not work.
    Some((total - times[3] - times[4], total))
}

impl HostSource for ProcSource {
    fn shape(&mut self) -> HostShape {
        let stat = self.read("/proc/stat").unwrap_or_default();
        let cores = core_times(&stat)
            .iter()
            .rposition(Option::is_some)
            .map_or(0, |last| last + 1);
        let mut zones = Vec::new();
        let mut files = Vec::new();
        for number in self.thermal_zones().take(MAX_ZONES) {
            let zone = self.zone(number);
            let kind = std::fs::read_to_string(zone.join("type")).ok();
            zones.push(zone_name(number, kind.as_deref(), &zones));
            files.push(zone.join("temp"));
        }
        self.zones = files;
        HostShape { cores, zones }
    }

    fn sample(&mut self) -> HostSample {
        let meminfo_text = self.read("/proc/meminfo").unwrap_or_default();
        let stat = self.read("/proc/stat").unwrap_or_default();
        let cpu = cpu_times(&stat);
        let cpu_percent = busy(self.last_cpu, cpu);
        self.last_cpu = cpu;
        let now = core_times(&stat);
        let mut cores = [None; MAX_CORES];
        for ((core, before), now) in cores.iter_mut().zip(&self.last_cores).zip(&now) {
            *core = busy(*before, *now);
        }
        self.last_cores = now;
        let mut zones = [None; MAX_ZONES];
        for (reading, path) in zones.iter_mut().zip(&self.zones) {
            *reading = millidegrees(path);
        }
        HostSample {
            uptime_s: self
                .read("/proc/uptime")
                .and_then(|text| text.split_whitespace().next()?.parse::<f64>().ok())
                .map_or(0, |seconds| seconds as u64),
            mem_total_kb: meminfo(&meminfo_text, "MemTotal").unwrap_or(0),
            mem_available_kb: meminfo(&meminfo_text, "MemAvailable").unwrap_or(0),
            cpu_percent,
            temperature_c: self.temperature(),
            load: self
                .read("/proc/loadavg")
                .as_deref()
                .map_or([None; 3], load),
            cores,
            zones,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orion_scratch::Scratch;

    #[test]
    fn the_running_system_can_be_read() {
        let mut source = ProcSource::new();
        let first = source.sample();
        assert!(first.uptime_s > 0 && first.mem_total_kb > 0);
        assert!(first.mem_available_kb > 0 && first.mem_available_kb <= first.mem_total_kb);
        assert_eq!(
            first.cpu_percent, None,
            "nothing to compare the first reading with"
        );
        // Do some work, so the processor times have moved by the second reading.
        let mut work = 0_u64;
        let started = std::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_millis(60) {
            work = std::hint::black_box(work.wrapping_add(1));
        }
        let second = source.sample();
        let busy = second.cpu_percent.expect("a second reading");
        assert!((0.0..=100.0).contains(&busy), "{busy}");
    }

    #[test]
    fn a_tree_is_read_as_the_system_would_be() {
        let root = Scratch::new("host");
        for zone in ["thermal_zone0", "thermal_zone1", "cooling_device0"] {
            std::fs::create_dir_all(root.join("sys/class/thermal").join(zone)).expect("dir");
        }
        std::fs::create_dir_all(root.join("proc")).expect("dir");
        let write = |path: &str, text: &str| std::fs::write(root.join(path), text).expect("write");
        write("proc/uptime", "12345.67 9999.00\n");
        write(
            "proc/meminfo",
            "MemTotal:        4000000 kB\nMemFree:  1 kB\nMemAvailable:    3000000 kB\n",
        );
        write(
            "proc/stat",
            "cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 1 2 3\n",
        );
        write("sys/class/thermal/thermal_zone0/temp", "41234\n");
        write("sys/class/thermal/thermal_zone1/temp", "52987\n");
        write("sys/class/thermal/cooling_device0/temp", "99999\n");

        let mut source = ProcSource::with_root(root.to_path_buf());
        let first = source.sample();
        assert_eq!(
            (first.uptime_s, first.mem_total_kb, first.mem_available_kb),
            (12345, 4_000_000, 3_000_000)
        );
        assert_eq!(
            (first.cpu_percent, first.temperature_c),
            (None, Some(53.0)),
            "the hottest zone"
        );
        // 1000 more ticks, 250 of them work.
        write("proc/stat", "cpu  300 0 150 1400 150 0 0 0 0 0\n");
        assert_eq!(source.sample().cpu_percent, Some(25.0));

        // A board that reports no temperature, and files that are not there.
        let empty = root.join("empty");
        std::fs::create_dir_all(&empty).expect("dir");
        assert_eq!(
            ProcSource::with_root(&empty).sample(),
            HostSample::default()
        );
    }

    #[test]
    fn each_core_and_sensor_is_read_on_its_own() {
        let root = Scratch::new("host-each");
        let zones = root.join("sys/class/thermal");
        for (zone, kind) in [
            ("thermal_zone0", Some("cpu-thermal\n")),
            ("thermal_zone1", Some("GPU Thermal\n")),
            ("thermal_zone2", Some("cpu-thermal\n")),
            ("thermal_zone10", None),
            ("cooling_device0", Some("fan\n")),
        ] {
            std::fs::create_dir_all(zones.join(zone)).expect("dir");
            if let Some(kind) = kind {
                std::fs::write(zones.join(zone).join("type"), kind).expect("type");
            }
        }
        std::fs::create_dir_all(root.join("proc")).expect("dir");
        let write = |path: &str, text: &str| std::fs::write(root.join(path), text).expect("write");
        write("proc/loadavg", "0.52 1.25 2.00 3/456 7890\n");
        write(
            "proc/stat",
            "cpu  200 0 0 1800 0 0 0 0 0 0\ncpu0 100 0 0 900 0 0 0 0 0 0\ncpu1 100 0 0 900 0 0 0 0 0 0\nintr 1 2\n",
        );
        for (zone, temp) in [
            ("0", "40000"),
            ("1", "50500"),
            ("2", "41000"),
            ("10", "39000"),
        ] {
            write(&format!("sys/class/thermal/thermal_zone{zone}/temp"), temp);
        }

        let mut source = ProcSource::with_root(root.to_path_buf());
        // By number, not by name: zone 10 comes last. A type another sensor has, or none,
        // is named by the number.
        assert_eq!(
            source.shape(),
            HostShape {
                cores: 2,
                zones: [
                    "temp_cpu_thermal_c",
                    "temp_gpu_thermal_c",
                    "temp2_c",
                    "temp10_c"
                ]
                .map(String::from)
                .to_vec(),
            }
        );
        let first = source.sample();
        assert_eq!(first.load, [Some(0.52), Some(1.25), Some(2.0)]);
        assert_eq!(
            &first.cores[..3],
            &[None, None, None],
            "nothing to compare with"
        );
        assert_eq!(
            &first.zones[..5],
            &[Some(40.0), Some(50.5), Some(41.0), Some(39.0), None]
        );
        // Core 0 did 100 ticks of work in 1000, core 1 did 500.
        write(
            "proc/stat",
            "cpu  800 0 0 3200 0 0 0 0 0 0\ncpu0 200 0 0 1800 0 0 0 0 0 0\ncpu1 600 0 0 1400 0 0 0 0 0 0\n",
        );
        let second = source.sample();
        assert_eq!(&second.cores[..3], &[Some(10.0), Some(50.0), None]);
        assert_eq!(second.cpu_percent, Some(30.0));
    }

    #[test]
    fn a_big_board_is_cut_to_the_bound() {
        let root = Scratch::new("host-big");
        std::fs::create_dir_all(root.join("proc")).expect("dir");
        let mut stat = String::from("cpu  1 0 0 1 0 0 0 0 0 0\n");
        for core in 0..40 {
            stat.push_str(&format!("cpu{core} 1 0 0 1 0 0 0 0 0 0\n"));
        }
        std::fs::write(root.join("proc/stat"), stat).expect("stat");
        for zone in 0..12 {
            let dir = root.join(format!("sys/class/thermal/thermal_zone{zone}"));
            std::fs::create_dir_all(&dir).expect("dir");
            std::fs::write(dir.join("type"), format!("zone {zone}")).expect("type");
            std::fs::write(dir.join("temp"), "30000").expect("temp");
        }
        let shape = ProcSource::with_root(root.to_path_buf()).shape();
        assert_eq!(shape.cores, MAX_CORES);
        assert_eq!(shape.zones.len(), MAX_ZONES);
        assert_eq!(
            shape.zones.last().map(String::as_str),
            Some("temp_zone_7_c")
        );
    }

    #[test]
    fn a_sensor_name_is_kept_short_and_plain() {
        let long = "a".repeat(60);
        let name = zone_name(3, Some(&long), &[]);
        assert_eq!(name.len(), "temp__c".len() + 24);
        assert_eq!(zone_name(4, Some(" Ünï-x "), &[]), "temp__n__x_c");
        assert_eq!(zone_name(5, Some("  "), &[]), "temp5_c");
    }
}
