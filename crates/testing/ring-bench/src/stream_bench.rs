//! End-to-end streaming benchmarks for Orion's transport, codec, fanout, and gateway hot paths.
//!
//! Measures throughput, P50/P90/P99/MAX frame latency, and heap allocations per frame via
//! [`orion_measure::CountingAlloc`].

use std::time::{Duration, Instant};

use orion_keys::{Keys, KeysConfig, SharedKeys};
use orion_measure::{CountingAlloc, thread_counts};
use orion_server::{Carrier, Connection, FdSet, FrameRead, FrameWrite, Security};
use orion_tcp::{TcpCarrier, TcpOptions};
use orion_types::NodeName;
use orion_ws::{Heard, WsListener, WsOptions};

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc::system();

struct Spread(Vec<u64>);

impl Spread {
    fn of(mut nanos: Vec<u64>) -> Self {
        nanos.sort_unstable();
        Self(nanos)
    }

    fn at_us(&self, percent: usize) -> f64 {
        if self.0.is_empty() {
            return f64::NAN;
        }
        let idx = (self.0.len() * percent / 100).min(self.0.len() - 1);
        self.0[idx] as f64 / 1000.0
    }

    fn print(&self, name: &str, total_bytes: u64, elapsed: Duration, allocs: u64) {
        let mb_s = (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        let fps = self.0.len() as f64 / elapsed.as_secs_f64();
        let allocs_per_frame = allocs as f64 / self.0.len().max(1) as f64;
        println!(
            "{name:<24} | {mb_s:7.1} MB/s | {fps:8.0} fps | P50 {:7.1} us | P90 {:7.1} us | P99 {:7.1} us | MAX {:7.1} us | allocs/f {allocs_per_frame:.2}",
            self.at_us(50),
            self.at_us(90),
            self.at_us(99),
            self.at_us(100),
        );
    }
}

async fn bench_tcp(name: &str, security: Security, frame_size: usize, frames: usize) {
    let server_keys = SharedKeys::new(Keys::open(KeysConfig::in_memory("srv"), security).unwrap());
    let client_keys = SharedKeys::new(Keys::open(KeysConfig::in_memory("cli"), security).unwrap());
    if security == Security::On {
        let cli_pub = client_keys.lock().identity().public();
        let srv_pub = server_keys.lock().identity().public();
        let cli_name: NodeName = "cli".parse().unwrap();
        let srv_name: NodeName = "srv".parse().unwrap();
        server_keys.lock().trust_peer(&cli_name, cli_pub).unwrap();
        client_keys.lock().trust_peer(&srv_name, srv_pub).unwrap();
    }
    let srv_opts = TcpOptions {
        security,
        keys: server_keys,
        max_frame: (frame_size + 1024) as u32,
        handshake: Duration::from_secs(5),
    };
    let cli_opts = TcpOptions {
        security,
        keys: client_keys,
        max_frame: (frame_size + 1024) as u32,
        handshake: Duration::from_secs(5),
    };
    let mut carrier = TcpCarrier::bind("127.0.0.1:0".parse().unwrap(), srv_opts)
        .await
        .unwrap();
    let addr = carrier.local_addr().unwrap();

    let (srv_res, cli_res) =
        tokio::join!(carrier.accept(), orion_tcp::connect(addr, &cli_opts, None));
    let (mut srv_read, mut srv_write) = srv_res.unwrap().split();
    let (mut cli_read, mut cli_write) = cli_res.unwrap().split();

    let payload = vec![0xA5_u8; frame_size];
    let mut rx_buf = vec![0_u8; frame_size + 64];
    let mut fds = FdSet::default();

    // Warmup
    let warmup = 16;
    let total = warmup + frames;
    let sender = tokio::task::spawn_local(async move {
        for _ in 0..total {
            srv_write.send(&payload, &[]).await.unwrap();
        }
        // Keep write half alive until receiver acks done.
        let mut done = [0_u8; 8];
        let _ = srv_read.recv(&mut done, &mut FdSet::default()).await;
    });

    for _ in 0..warmup {
        let got = cli_read.recv(&mut rx_buf, &mut fds).await.unwrap().unwrap();
        assert_eq!(got, frame_size);
    }

    let mut lats = Vec::with_capacity(frames);
    let before_allocs = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        let got = cli_read.recv(&mut rx_buf, &mut fds).await.unwrap().unwrap();
        assert_eq!(got, frame_size);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before_allocs.allocs);
    let _ = cli_write.send(&[1_u8; 4], &[]).await;
    sender.await.unwrap();

    Spread::of(lats).print(name, (frame_size * frames) as u64, elapsed, allocs);
}

async fn bench_ws(name: &str, client_to_server: bool, frame_size: usize, frames: usize) {
    let mut listener = WsListener::bind("127.0.0.1:0".parse().unwrap(), WsOptions::default())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let mut incoming = listener.protocol("bench");
    let listen_task = tokio::task::spawn_local(listener.run());

    let (srv_sock, cli_sock) = tokio::join!(
        incoming.next(),
        orion_ws::connect(addr, "/bench", "bench", None)
    );
    let srv_sock = srv_sock.unwrap();
    let cli_sock = cli_sock.unwrap();
    listen_task.abort();

    let (mut writer, mut reader) = if client_to_server {
        (cli_sock.write, srv_sock.read)
    } else {
        (srv_sock.write, cli_sock.read)
    };

    let payload = vec![0x5A_u8; frame_size];
    let warmup = 16;
    let total = warmup + frames;
    let sender = tokio::task::spawn_local(async move {
        for _ in 0..total {
            writer.send_binary(&payload).await.unwrap();
        }
        writer
    });

    let max_msg = frame_size + 1024;
    for _ in 0..warmup {
        let heard = reader.next(max_msg).await.unwrap().unwrap();
        assert_eq!(heard, Heard::Binary);
        assert_eq!(reader.message().len(), frame_size);
    }

    let mut lats = Vec::with_capacity(frames);
    let before_allocs = thread_counts();
    let t0 = Instant::now();
    for _ in 0..frames {
        let f0 = Instant::now();
        let heard = reader.next(max_msg).await.unwrap().unwrap();
        assert_eq!(heard, Heard::Binary);
        assert_eq!(reader.message().len(), frame_size);
        lats.push(f0.elapsed().as_nanos() as u64);
    }
    let elapsed = t0.elapsed();
    let allocs = thread_counts().allocs.saturating_sub(before_allocs.allocs);
    let _writer = sender.await.unwrap();

    Spread::of(lats).print(name, (frame_size * frames) as u64, elapsed, allocs);
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    println!("# Orion Stream Bench");
    local.block_on(&runtime, async {
        bench_tcp("tcp_plain_64k", Security::Off, 64 * 1024, 500).await;
        bench_tcp("tcp_signed_64k", Security::On, 64 * 1024, 500).await;
        bench_tcp("tcp_signed_160k", Security::On, 160 * 1024, 300).await;
        bench_ws("ws_srv_160k", false, 160 * 1024, 300).await;
        bench_ws("ws_cli_masked_160k", true, 160 * 1024, 300).await;
        bench_ws("ws_cli_masked_4k", true, 4 * 1024, 1000).await;
    });
}
