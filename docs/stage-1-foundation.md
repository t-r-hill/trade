# Stage 1: Foundation

## Context

First stage of a low-latency perpetual futures arbitrage engine trading between Hyperliquid and Reya Network. Establishes the project structure, core types, configuration, SPSC queue, and CLAUDE.md project constitution. Everything built here is used by every subsequent stage.

## Deliverables

### 1. Cargo Workspace

```
arb-engine/
  Cargo.toml              # workspace root
  CLAUDE.md               # project constitution
  config.toml             # runtime config template (no secrets)
  crates/
    core/
      Cargo.toml
      src/
        lib.rs            # re-exports
        types.rs          # Exchange, Side, Level, Bbo, Instrument, OrderRequest, RawMessage, etc.
        decimal.rs        # Decimal formatting helpers (strip trailing zeros)
        config.rs         # Config structs, TOML loading, env var secret resolution
        error.rs          # thiserror error types
        metrics.rs        # hdrhistogram wrappers, stage-boundary timing, MetricsSnapshot
        spsc.rs           # Lock-free SPSC ring buffer (from scratch)
    network/
      Cargo.toml
      src/lib.rs          # placeholder
    signing/
      Cargo.toml
      src/lib.rs          # placeholder
    hyperliquid/
      Cargo.toml
      src/lib.rs          # placeholder
    reya/
      Cargo.toml
      src/lib.rs          # placeholder
    strategy/
      Cargo.toml
      src/lib.rs          # placeholder
    engine/
      Cargo.toml
      src/main.rs         # placeholder binary
```

### 2. Core Types (`crates/core/src/types.rs`)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Exchange { Hyperliquid, Reya }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side { Buy, Sell }

#[derive(Debug, Clone, Copy)]
pub struct Level {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Copy)]
pub struct Bbo {
    pub bid: Option<Level>,
    pub ask: Option<Level>,
    pub exchange_ts: u64,   // millis from exchange
    pub local_ts: u64,      // nanos from Instant
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Instrument {
    pub exchange: Exchange,
    pub asset_id: u32,
    pub symbol: [u8; 16],   // fixed-size, null-padded symbol
}

#[derive(Debug, Clone, Copy)]
pub struct InstrumentPair {
    pub id: u32,
    pub hl: Instrument,
    pub reya: Instrument,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType { Limit, ImmediateOrCancel, PostOnly }

#[derive(Debug, Clone)]
pub struct OrderRequest {
    pub instrument: Instrument,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    pub order_type: OrderType,
    pub client_id: u64,
    pub reduce_only: bool,
    pub trace_id: u64,      // monotonic ID for per-trade latency correlation
    pub bbo_receive_ts: u64, // nanos: timestamp of the BBO that triggered this order
}

#[derive(Debug, Clone, Copy)]
pub struct OrderAck {
    pub exchange_order_id: u64,
    pub client_id: u64,
    pub status: OrderStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStatus { Accepted, Filled, PartiallyFilled, Cancelled, Rejected }

#[derive(Debug, Clone, Copy)]
pub struct Fill {
    pub instrument: Instrument,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    pub fee: Decimal,
    pub exchange_ts: u64,
    pub local_ts: u64,
}
```

### 2a. RawMessage Type (`crates/core/src/types.rs`)

Variable-length WebSocket messages must satisfy `T: Copy` for the SPSC queue. Fixed-size struct with inline byte buffer:

```rust
/// Maximum WebSocket message payload we'll handle.
/// BBO updates are typically ~200 bytes; order acks ~500 bytes.
/// 4096 bytes provides headroom for unexpected large messages.
pub const RAW_MESSAGE_MAX: usize = 4096;

#[derive(Clone, Copy)]
pub struct RawMessage {
    pub data: [u8; RAW_MESSAGE_MAX],
    pub len: u16,
    pub exchange: Exchange,
    pub local_ts: u64,       // nanos from Instant at socket read
}

impl RawMessage {
    /// Create a new RawMessage. Panics if payload exceeds RAW_MESSAGE_MAX.
    pub fn new(payload: &[u8], exchange: Exchange, local_ts: u64) -> Self;

    /// Access the valid payload bytes.
    pub fn payload(&self) -> &[u8] {
        &self.data[..self.len as usize]
    }
}
```

**Size**: ~4KB per message. At queue capacity 128, that's 512KB per queue — well within memory budget.

### 2b. StateSnapshot Type (`crates/core/src/types.rs`)

All-`Copy` struct written by the hot thread for the background monitor to read. Solves the problem of the background thread needing access to `StrategyContext` without shared mutable state.

```rust
#[derive(Clone, Copy)]
pub struct PairSnapshot {
    pub pair_id: u32,
    pub hl_bid: Option<Level>,
    pub hl_ask: Option<Level>,
    pub reya_price: Option<Level>,
    pub spread_bps: Decimal,
    pub hl_position: Decimal,
    pub reya_position: Decimal,
    pub pending_hl: bool,
    pub pending_reya: bool,
    pub realized_pnl: Decimal,
}

/// Maximum pairs supported in a single snapshot.
pub const MAX_PAIRS: usize = 8;

#[derive(Clone, Copy)]
pub struct StateSnapshot {
    pub pairs: [PairSnapshot; MAX_PAIRS],
    pub pair_count: u8,
    pub daily_pnl: Decimal,
    pub total_orders_today: u32,
    pub timestamp: u64,
}
```

Hot thread pushes to `SpscQueue<StateSnapshot, 4>` after each evaluation pass. Background thread reads the latest snapshot. Zero contention — SPSC push is a single atomic store.

### 2c. ConnectivityState (`crates/core/src/types.rs`)

Per-exchange connectivity tracking, written by reader threads, read by the hot thread and background monitor:

```rust
use std::sync::atomic::{AtomicU64, Ordering};

/// Shared between reader threads (writers) and hot thread (reader).
/// Each field is an AtomicU64 holding a timestamp in nanos.
pub struct ConnectivityState {
    pub hl_last_msg_ts: AtomicU64,
    pub reya_last_msg_ts: AtomicU64,
}

impl ConnectivityState {
    pub fn new() -> Self {
        Self {
            hl_last_msg_ts: AtomicU64::new(0),
            reya_last_msg_ts: AtomicU64::new(0),
        }
    }

    pub fn update(&self, exchange: Exchange, ts: u64) {
        match exchange {
            Exchange::Hyperliquid => self.hl_last_msg_ts.store(ts, Ordering::Release),
            Exchange::Reya => self.reya_last_msg_ts.store(ts, Ordering::Release),
        }
    }

    pub fn last_msg_ts(&self, exchange: Exchange) -> u64 {
        match exchange {
            Exchange::Hyperliquid => self.hl_last_msg_ts.load(Ordering::Acquire),
            Exchange::Reya => self.reya_last_msg_ts.load(Ordering::Acquire),
        }
    }

    /// Returns true if the exchange has not sent a message in `threshold_ns` nanoseconds.
    pub fn is_disconnected(&self, exchange: Exchange, now: u64, threshold_ns: u64) -> bool {
        let last = self.last_msg_ts(exchange);
        last == 0 || now.saturating_sub(last) > threshold_ns
    }
}
```

### 2d. Reya Order Request Queue Types (`crates/core/src/types.rs`)

For the dedicated Reya writer thread (see GAP-1 fix in Stage 6):

```rust
/// Sent from hot thread to Reya writer thread via SPSC queue.
#[derive(Clone, Copy)]
pub struct ReyaOrderCmd {
    pub kind: ReyaOrderCmdKind,
    pub client_id: u64,
    pub trace_id: u64,
    pub sent_ts: u64,        // nanos: when hot thread enqueued this
}

#[derive(Clone, Copy)]
pub enum ReyaOrderCmdKind {
    /// Place a new order. Serialized JSON is in the data buffer.
    Place { data: [u8; 2048], len: u16 },
    /// Cancel an order by exchange order ID.
    Cancel { order_id: u64 },
    /// Cancel all orders (emergency).
    CancelAll,
}

/// Sent from Reya writer thread back to hot thread via SPSC queue.
#[derive(Clone, Copy)]
pub struct ReyaOrderResult {
    pub client_id: u64,
    pub trace_id: u64,
    pub status: OrderStatus,
    pub exchange_order_id: u64,
    pub latency_ns: u64,     // REST round-trip time
}
```

### 3. Decimal Helpers (`crates/core/src/decimal.rs`)

- `strip_trailing_zeros(d: Decimal) -> String` — Hyperliquid rejects prices with trailing zeros
- `decimal_to_wire(d: Decimal, buf: &mut [u8]) -> &str` — zero-alloc formatting using stack buffer

### 4. Config (`crates/core/src/config.rs`)

```rust
use secrecy::{SecretString, ExposeSecret};

#[derive(Debug, Deserialize)]
pub struct Config {
    pub mode: RunMode,
    pub hyperliquid: HyperliquidConfig,
    pub reya: ReyaConfig,
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
}

#[derive(Debug, Deserialize)]
pub enum RunMode { Live, DryRun }

#[derive(Debug, Deserialize)]
pub struct HyperliquidConfig {
    pub ws_url: String,
    pub rest_url: String,
    pub private_key_env: String,
}

#[derive(Debug, Deserialize)]
pub struct ReyaConfig {
    pub ws_url: String,
    pub rest_url: String,
    pub rpc_url: String,
    pub chain_id: u64,
    pub private_key_env: String,
}

#[derive(Debug, Deserialize)]
pub struct StrategyConfig {
    pub min_spread_bps: Decimal,
    pub order_size: Decimal,
    pub pairs: Vec<PairConfig>,
}

#[derive(Debug, Deserialize)]
pub struct PairConfig {
    pub name: String,
    pub hl_asset_id: u32,
    pub hl_symbol: String,
    pub reya_symbol: String,
}

#[derive(Debug, Deserialize)]
pub struct RiskConfig {
    pub max_position_per_exchange: Decimal,
    pub max_net_position: Decimal,
    pub max_daily_loss: Decimal,
    pub max_orders_per_minute: u32,
}
```

Load with `Config::load(path)` — reads TOML, resolves `private_key_env` from environment.

Secret resolution wraps env var values in `SecretString`:

```rust
pub fn resolve_key(env_var: &str) -> Result<SecretString> {
    let raw = std::env::var(env_var)
        .map_err(|_| Error::Config(format!("missing env var: {}", env_var)))?;
    Ok(SecretString::from(raw))
}
```

The `SecretString` is only exposed via `.expose_secret()` when passed to the signer constructor, preventing accidental leakage in debug output or core dumps.

### 5. SPSC Ring Buffer (`crates/core/src/spsc.rs`)

From scratch:
- `SpscQueue<T, const N: usize>` where N is power of 2
- Cache-line padded head (writer) and tail (reader) — 64 bytes apart
- `Acquire`/`Release` atomics only (no SeqCst, no CAS)
- `try_push(&self, item: T) -> Result<(), T>` — returns item if full
- `try_pop(&self) -> Option<T>`
- Fixed-size backing array inline (no heap)
- `T: Copy` bound
- **Default queue size 128** for production use (was 64 — increased to handle burst scenarios where the hot thread may briefly stall, e.g. during Reya order processing. 128 slots at ~4KB per RawMessage = 512KB per queue)
- `drop_count(&self) -> u64` — atomic counter incremented when `try_push` returns `Err`. Displayed in the 1s dashboard to detect silent message drops.

### 6. Metrics (`crates/core/src/metrics.rs`)

Stages: `SocketRead`, `Parse`, `Detect`, `Sign`, `SocketWrite`, `RoundTrip`

#### MetricsSample — hot thread to background thread

The hot thread does NOT own any histograms. It pushes raw samples through a SPSC queue. The background thread owns the `hdrhistogram::Histogram` instances and computes percentiles.

```rust
#[derive(Clone, Copy)]
pub enum Stage {
    SocketRead = 0,
    Parse = 1,
    Detect = 2,
    Sign = 3,
    SocketWrite = 4,
    RoundTrip = 5,
}

/// 16 bytes. Pushed by hot thread, consumed by background thread.
#[derive(Clone, Copy)]
pub struct MetricsSample {
    pub stage: Stage,
    pub nanos: u64,
}
```

Queue: `SpscQueue<MetricsSample, 256>`. At ~4 samples per trade and trades happening at most every few seconds, 256 slots is ample even if the background thread only drains once per second.

Hot thread cost per sample: one struct copy + one atomic store = ~10-20ns. No histogram write, no percentile calculation.

#### Metrics — owned by background thread

```rust
pub struct Metrics {
    histograms: [Histogram<u64>; 6],  // one per Stage
}

impl Metrics {
    pub fn record(&mut self, sample: MetricsSample);
    pub fn report(&self) -> StageLatencies;  // p50/p99/p999 per stage
    pub fn reset(&mut self);                 // call daily or on demand
}

pub struct StageLatency {
    pub p50_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub count: u64,
}

pub struct StageLatencies {
    pub stages: [StageLatency; 6],
}
```

The background thread drains `SpscQueue<MetricsSample, 256>` each second, records into its local histograms, then calls `report()` for the dashboard. The 50-90us percentile calculation happens on the background thread where it costs nothing.

### 7. Error Types (`crates/core/src/error.rs`)

```rust
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("config: {0}")]
    Config(String),
    #[error("network: {0}")]
    Network(#[from] NetworkError),
    #[error("signing: {0}")]
    Signing(String),
    #[error("exchange: {0}")]
    Exchange(String),
    #[error("risk: {0}")]
    Risk(RiskRejection),
}
```

### 8. config.toml Template

```toml
mode = "dry_run"

[hyperliquid]
ws_url = "wss://api.hyperliquid-testnet.xyz/ws"
rest_url = "https://api.hyperliquid-testnet.xyz"
private_key_env = "HL_PRIVATE_KEY"

[reya]
ws_url = "wss://websocket-testnet.reya.xyz/"
rest_url = "https://api-test.reya.xyz/v2"
rpc_url = "https://rpc.reya.network"
chain_id = 1729
private_key_env = "REYA_PRIVATE_KEY"

[strategy]
min_spread_bps = "5.0"
order_size = "0.001"

[[strategy.pairs]]
name = "BTC"
hl_asset_id = 0
hl_symbol = "BTC"
reya_symbol = "BTCRUSDPERP"

[[strategy.pairs]]
name = "ETH"
hl_asset_id = 1
hl_symbol = "ETH"
reya_symbol = "ETHRUSDPERP"

[risk]
max_position_per_exchange = "1.0"
max_net_position = "0.1"
max_daily_loss = "100.0"
max_orders_per_minute = 60
```

### 9. CLAUDE.md

Project constitution covering: build commands, project philosophy (latency priority, minimise deps, no async, no hot-path allocations, fixed-point only, favour simplicity), architecture (single hot thread, blocking WS readers, dedicated Reya writer thread, background monitor thread), code conventions, key endpoints, signing notes, testing approach.

## Crate Dependencies

```toml
# crates/core/Cargo.toml
[dependencies]
rust_decimal = { version = "1", features = ["serde-with-str"] }
serde = { version = "1", features = ["derive"] }
toml = "0.8"
thiserror = "2"
secrecy = { version = "0.10", features = ["serde"] }
```

```toml
# crates/engine/Cargo.toml (in addition to Stage 7 deps)
hdrhistogram = "7"   # histograms live on the background thread, not in core
```

**Changes from original:**
- Removed `smallvec = "1"` — never referenced in any data structure across all stages
- Moved `hdrhistogram = "7"` from core to engine — histograms are now owned by the background monitor thread, not the hot thread. Core only defines the `MetricsSample` and `Stage` types (no histogram dependency).
- Retained `secrecy` — now properly used to wrap private keys (see Config section)

## Verification

- `cargo build` succeeds for entire workspace
- `cargo test -p core` passes:
  - SPSC: push/pop correctness, full returns Err, empty returns None, concurrent stress test, drop_count increments on full push
  - Decimal: `strip_trailing_zeros("5000.0") == "5000"`, `strip_trailing_zeros("0.0010") == "0.001"`
  - Config: parse template config.toml, missing env var returns error
  - RawMessage: construct from payload, verify payload() accessor, oversized payload panics
  - StateSnapshot: verify all fields are Copy
