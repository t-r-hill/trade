# Stage 7: Risk, Dry-Run & Operations

## Context

Final stage: wrap the arbitrage engine with risk controls, dry-run execution mode, monitoring, circuit breakers, and graceful shutdown. After this stage the system is ready for live trading.

## Deliverables

### 1. Main Entry Point (`crates/engine/src/main.rs`)

```rust
fn main() {
    // 1. Load config
    let config = Config::load("config.toml").expect("failed to load config");

    // 2. Resolve secrets from env (wrapped in SecretString)
    let hl_key = resolve_key(&config.hyperliquid.private_key_env);
    let reya_key = resolve_key(&config.reya.private_key_env);

    // 3. Pre-resolve DNS
    let mut conn_mgr = ConnectionManager::new();
    conn_mgr.pre_resolve("api.hyperliquid.xyz");
    conn_mgr.pre_resolve("ws.reya.xyz");
    conn_mgr.pre_resolve("api.reya.xyz");

    // 4. Create SPSC queues
    let hl_queue = SpscQueue::<RawMessage, 128>::new();
    let reya_queue = SpscQueue::<RawMessage, 128>::new();
    let reya_cmd_queue = SpscQueue::<ReyaOrderCmd, 32>::new();
    let reya_result_queue = SpscQueue::<ReyaOrderResult, 32>::new();
    let state_queue = SpscQueue::<StateSnapshot, 4>::new();
    let metrics_sample_queue = SpscQueue::<MetricsSample, 256>::new();

    // 5. Create shared connectivity state
    let connectivity = ConnectivityState::new();

    // 6. Set up shutdown flag
    let shutdown = Arc::new(AtomicBool::new(false));
    ctrlc::set_handler(/* set shutdown to true */);

    // 7. Spawn HL WS reader thread
    std::thread::spawn(|| {
        hl_ws_reader_loop(&hl_queue, &shutdown, &connectivity, &conn_mgr, &config.hyperliquid);
    });

    // 8. Spawn Reya WS reader thread
    std::thread::spawn(|| {
        reya_ws_reader_loop(&reya_queue, &shutdown, &connectivity, &conn_mgr, &config.reya);
    });

    // 9. Spawn Reya writer thread (GAP-1 fix)
    std::thread::spawn(|| {
        let mut http = conn_mgr.connect_http(&reya_rest_host, 443)
            .expect("failed to connect to Reya REST");
        reya_writer_loop(&reya_cmd_queue, &reya_result_queue, &mut http, &shutdown);
    });

    // 10. Spawn background monitor thread (owns all histograms)
    std::thread::spawn(|| {
        background_loop(&shutdown, &state_queue, &metrics_sample_queue, &connectivity, &config);
    });

    // 11. Run hot loop on main thread
    let mut engine = Engine::new(
        config, hl_signer, reya_signer,
        &reya_cmd_queue, &reya_result_queue,
        &state_queue, &metrics_sample_queue,
        &connectivity,
    );
    engine.run(&hl_queue, &reya_queue, &shutdown);

    // 12. On shutdown: cancel all orders, close connections, log final state
    engine.shutdown_cleanup();
}
```

**Thread layout (5 threads total):**
```
[Main/Hot Thread]     — spin-poll SPSC queues, detect opportunities, sign orders, send HL via WS
[HL WS Reader]        — blocking read from Hyperliquid WebSocket, push RawMessage to SPSC
[Reya WS Reader]      — blocking read from Reya WebSocket, push RawMessage to SPSC
[Reya Writer]         — blocking HTTP POST for Reya orders, push ReyaOrderResult to SPSC
[Background Monitor]  — 1s dashboard, 10s reconciliation, 60s funding rates
```

### 1a. Reader Thread Reconnection Loops

Full specification for WS reader threads, including reconnection and re-subscription:

```rust
/// Hyperliquid WS reader loop with reconnection.
pub fn hl_ws_reader_loop(
    queue: &SpscQueue<RawMessage, 128>,
    shutdown: &AtomicBool,
    connectivity: &ConnectivityState,
    conn_mgr: &ConnectionManager,
    config: &HyperliquidConfig,
) {
    let mut attempt: u32 = 0;

    // Outer loop: reconnection
    loop {
        if shutdown.load(Ordering::Relaxed) { break; }

        // Connect (with exponential backoff on retry)
        let mut ws = match conn_mgr.reconnect_ws(&config.ws_url, attempt) {
            Ok(ws) => {
                attempt = 0; // reset backoff on successful connect
                ws
            }
            Err(e) => {
                eprintln!("HL WS connect failed (attempt {}): {}", attempt, e);
                attempt = attempt.saturating_add(1);
                continue;
            }
        };

        // Subscribe to all channels
        for pair in &config.subscribed_pairs {
            let _ = ws.send_text(subscribe_bbo(&pair.hl_symbol).as_bytes());
        }
        let _ = ws.send_text(subscribe_order_updates(&config.address).as_bytes());
        let _ = ws.send_text(subscribe_user_fills(&config.address).as_bytes());

        // Inner loop: message reading
        loop {
            if shutdown.load(Ordering::Relaxed) { break; }

            match ws.read_message() {
                Ok(WsMessage::Text(len)) => {
                    let ts = now_nanos();
                    connectivity.update(Exchange::Hyperliquid, ts);
                    let msg = RawMessage::new(&ws.read_buf[..len], Exchange::Hyperliquid, ts);
                    if queue.try_push(msg).is_err() {
                        // Queue full — message dropped. Counter incremented in SPSC.
                    }
                }
                Ok(WsMessage::Ping) => {
                    // Pong auto-sent by WsClient
                    connectivity.update(Exchange::Hyperliquid, now_nanos());
                }
                Ok(WsMessage::Close) | Err(_) => {
                    // Push a Disconnected sentinel so hot thread triggers circuit breaker
                    let sentinel = RawMessage::disconnected(Exchange::Hyperliquid);
                    let _ = queue.try_push(sentinel);
                    break; // back to outer reconnection loop
                }
                _ => {}
            }
        }

        attempt = attempt.saturating_add(1);
    }
}
```

The Reya reader loop follows the same pattern but:
- Responds to `{"type":"ping"}` with `{"type":"pong"}` (application-level, not WS ping)
- Subscribes to price, orderChanges, positions, and perpExecutions channels
- Uses `conn_mgr.reconnect_ws(&config.ws_url, attempt)` for backoff

`RawMessage::disconnected()` is a special constructor that creates a sentinel message (e.g., `len: 0`) that the hot thread recognizes as a disconnect event, triggering the circuit breaker.

### 2. Dry-Run Executor (`crates/engine/src/dry_run.rs`)

```rust
pub struct DryRunExecutor {
    log_file: std::fs::File,
    next_id: u64,
}

impl DryRunExecutor {
    /// Instead of writing to a socket, logs the wire-format JSON with full latency breakdown.
    pub fn send_hl_order(
        &mut self,
        wire_json: &[u8],
        req: &OrderRequest,
        latency: &TradeLatency,
    ) -> OrderAck;

    pub fn send_reya_order(
        &mut self,
        wire_json: &[u8],
        req: &OrderRequest,
        latency: &TradeLatency,
    ) -> OrderAck;

    // Both:
    // 1. Write timestamped JSON to log file (see log format below)
    // 2. Return simulated OrderAck with Filled status at quoted price
}
```

#### Per-Trade Latency in Dry-Run Output

Each log entry includes full latency breakdown for evaluating system fitness:

```rust
pub struct TradeLatency {
    pub trace_id: u64,
    pub bbo_receive_ts: u64,   // nanos: when the triggering BBO was received at socket
    pub detect_ts: u64,        // nanos: when opportunity was detected
    pub sign_ts: u64,          // nanos: when signing completed
    pub order_send_ts: u64,    // nanos: when order was sent (or enqueued for Reya)
    pub parse_us: u64,         // microseconds: parse stage
    pub detect_us: u64,        // microseconds: detect stage
    pub sign_us: u64,          // microseconds: sign stage
    pub total_latency_us: u64, // microseconds: bbo_receive to order_send
}
```

**Dry-run log format (one JSON object per line):**
```json
{
  "ts": "2025-01-15T10:30:00.123456Z",
  "trace_id": 42,
  "exchange": "Hyperliquid",
  "side": "Buy",
  "symbol": "BTC",
  "price": "95000.0",
  "size": "0.001",
  "gross_spread_bps": "8.5",
  "net_spread_bps": "5.2",
  "bbo_receive_ts": 1705312200123456000,
  "order_send_ts": 1705312200123542000,
  "total_latency_us": 86,
  "parse_us": 1,
  "detect_us": 2,
  "sign_us": 78,
  "wire_json": "{...}"
}
```

This directly answers: "Will the dry-run output show latencies from receipt of data through to order execution?" — **Yes, with these fields.**

Integrated into `Engine`: if `config.mode == DryRun`, sign and serialize normally (real latency measurement) but route the bytes to `DryRunExecutor` instead of the socket. The `TradeLatency` struct captures timestamps at each instrumentation point in `evaluate_pair`.

### 3. Risk Manager (`crates/engine/src/risk.rs`)

```rust
pub struct RiskManager {
    limits: RiskConfig,
    daily_pnl: Decimal,
    orders_this_minute: u32,
    minute_start: u64,
}

impl RiskManager {
    pub fn check_order(&mut self, req: &OrderRequest, pair: &PairState) -> Result<(), RiskRejection> {
        // 1. Position limit: pair.hl_position + req.size <= max_position_per_exchange
        // 2. Net position: (net_pos + delta).abs() <= max_net_position
        // 3. Daily loss: daily_pnl > -max_daily_loss
        // 4. Rate limit: orders_this_minute < max_orders_per_minute
        // 5. All checks are pure arithmetic, no I/O
    }
}

#[derive(Debug)]
pub enum RiskRejection {
    PositionLimit { current: Decimal, max: Decimal },
    NetExposure { current: Decimal, max: Decimal },
    DailyLossBreached { pnl: Decimal, limit: Decimal },
    RateLimit { count: u32, max: u32 },
}
```

### 4. Circuit Breaker (`crates/engine/src/circuit_breaker.rs`)

```rust
pub struct CircuitBreaker {
    daily_loss_limit: Decimal,
    max_net_divergence: Decimal,
    ws_disconnect_threshold_ns: u64,  // 5_000_000_000 (5 seconds in nanos)
    latency_threshold_ms: u64,        // 500ms
    tripped: bool,
}

impl CircuitBreaker {
    pub fn check(
        &mut self,
        ctx: &StrategyContext,
        connectivity: &ConnectivityState,
        now: u64,
    ) -> Option<CircuitBreakerEvent> {
        // 1. Daily loss check
        if ctx.daily_pnl < -self.daily_loss_limit {
            return Some(CircuitBreakerEvent::DailyLossBreached);
        }

        // 2. Position divergence (from reconciliation)
        // ...

        // 3. Connectivity check using ConnectivityState
        if connectivity.is_disconnected(Exchange::Hyperliquid, now, self.ws_disconnect_threshold_ns) {
            return Some(CircuitBreakerEvent::ConnectivityLoss(Exchange::Hyperliquid));
        }
        if connectivity.is_disconnected(Exchange::Reya, now, self.ws_disconnect_threshold_ns) {
            return Some(CircuitBreakerEvent::ConnectivityLoss(Exchange::Reya));
        }

        // 4. Latency spike (from metrics)
        // ...

        None
    }
}

pub enum CircuitBreakerEvent {
    DailyLossBreached,
    PositionDivergence,
    ConnectivityLoss(Exchange),
    LatencySpike,
}
```

When tripped:
1. Cancel all orders on both exchanges (HL via WS, Reya via writer thread's CancelAll)
2. Stop the strategy loop from placing new orders
3. Log the event with full state dump
4. Require manual restart (don't auto-recover from circuit breaker)

### 5. Background Monitor (`crates/engine/src/monitor.rs`)

Runs on the background thread. Owns all `hdrhistogram::Histogram` instances — the hot thread never touches them. Reads raw `MetricsSample` values from a SPSC queue and records them locally. Reads `StateSnapshot` for strategy state. No shared mutable references to anything on the hot thread.

```rust
pub fn background_loop(
    shutdown: &AtomicBool,
    state_queue: &SpscQueue<StateSnapshot, 4>,
    metrics_sample_queue: &SpscQueue<MetricsSample, 256>,
    connectivity: &ConnectivityState,
    config: &Config,
) {
    let mut latest_state: Option<StateSnapshot> = None;
    let mut metrics = Metrics::new();  // owns all 6 histograms
    let mut last_reconcile_ts: u64 = 0;
    let mut last_funding_ts: u64 = 0;

    // HTTP clients for reconciliation (created once, reused)
    let mut hl_http = /* connect to HL REST */;
    let mut reya_http = /* connect to Reya REST */;

    loop {
        if shutdown.load(Ordering::Relaxed) { break; }

        // Drain state snapshots — keep only the latest
        while let Some(snap) = state_queue.try_pop() {
            latest_state = Some(snap);
        }

        // Drain all metrics samples into local histograms
        while let Some(sample) = metrics_sample_queue.try_pop() {
            metrics.record(sample);
        }

        let now = now_nanos();

        // Every 1 second: print dashboard to stderr
        if let Some(ref state) = latest_state {
            let latencies = metrics.report();  // percentile calc happens HERE, not on hot thread
            print_dashboard(state, &latencies, connectivity);
            // - Per-pair: HL bid/ask, Reya price, spread bps, position, pending orders
            // - Totals: daily PnL, net position, order count
            // - Latency: p50/p99 from local histograms
            // - Queue drops: from SPSC drop_count
        }

        // Every 10 seconds: reconcile positions
        if now - last_reconcile_ts > 10_000_000_000 {
            last_reconcile_ts = now;
            reconcile_positions(
                &mut hl_http, &mut reya_http,
                latest_state.as_ref(), config,
            );
        }

        // Every 60 seconds: log funding rates from both exchanges
        if now - last_funding_ts > 60_000_000_000 {
            last_funding_ts = now;
            log_funding_rates(&mut hl_http, &mut reya_http, config);
        }

        std::thread::sleep(Duration::from_secs(1));
    }
}
```

### 5a. Position Reconciliation with Race Condition Mitigation

The background thread queries REST positions (which takes time). During the query, the hot thread may process new fills, creating a false divergence. To mitigate:

```rust
fn reconcile_positions(
    hl_http: &mut HttpClient,
    reya_http: &mut HttpClient,
    state: Option<&StateSnapshot>,
    config: &Config,
) {
    let Some(state) = state else { return };

    // Query exchange positions via REST
    let hl_positions = query_hl_positions(hl_http);
    let reya_positions = query_reya_positions(reya_http);

    // Compare with local state
    for i in 0..state.pair_count as usize {
        let pair = &state.pairs[i];

        // Skip pairs with pending orders — positions may be in flight
        if pair.pending_hl || pair.pending_reya {
            continue;
        }

        // Check HL position divergence
        if let Some(exchange_pos) = hl_positions.get(&pair.pair_id) {
            let diff = (pair.hl_position - exchange_pos).abs();
            if diff > RECONCILE_TOLERANCE {
                // Record this divergence. Only flag if it persists across
                // TWO consecutive reconciliation cycles.
                record_divergence(pair.pair_id, Exchange::Hyperliquid, diff);
            }
        }

        // Same for Reya...
    }
}

/// Only alert on divergences that persist for 2+ consecutive 10s cycles.
/// This prevents false alerts from fills arriving between the REST query
/// and the snapshot read.
const RECONCILE_CONSECUTIVE_THRESHOLD: u32 = 2;
```

### 6. PnL Tracking (`crates/engine/src/pnl.rs`)

```rust
pub struct PnlTracker {
    per_pair: Vec<PairPnl>,
    daily_total: Decimal,
}

pub struct PairPnl {
    pub pair_id: u32,
    pub realized: Decimal,
    pub unrealized: Decimal,  // mark-to-market using latest prices
    pub total_fees: Decimal,
    pub trade_count: u32,
}

impl PnlTracker {
    pub fn record_fill(&mut self, pair_id: u32, fill: &Fill);
    pub fn update_unrealized(&mut self, pair_id: u32, hl_price: Decimal, reya_price: Decimal);
    pub fn daily_total(&self) -> Decimal;
}
```

### 7. Graceful Shutdown

On Ctrl+C (SIGINT):
1. Set `shutdown` AtomicBool
2. Hot loop exits
3. Cancel all resting orders on both exchanges (HL via WS, Reya via writer thread CancelAll)
4. Log final positions, PnL, and metrics
5. Close WS connections cleanly (send close frame)
6. Exit

## Crate Dependencies

```toml
# crates/engine/Cargo.toml
[dependencies]
core = { path = "../core" }
network = { path = "../network" }
signing = { path = "../signing" }
hyperliquid = { path = "../hyperliquid" }
reya = { path = "../reya" }
strategy = { path = "../strategy" }
ctrlc = { version = "3", features = ["termination"] }
```

## Verification

- **Dry-run test:** Full pipeline running in dry-run mode for 1 hour, review log file for:
  - Correct spread calculations
  - Correct trade directions (buy low, sell high)
  - Signed wire-format JSON is valid
  - Position tracking matches fills
  - PnL calculations are correct
  - Per-trade latency breakdown present in every log entry (bbo_receive_ts, order_send_ts, total_latency_us, parse_us, detect_us, sign_us)
- **Risk test:** Unit tests for all RiskManager rejection cases
- **Circuit breaker test:** Simulate daily loss exceeding threshold, verify trading stops
- **Circuit breaker connectivity test:** Set ConnectivityState timestamps to stale values, verify circuit breaker fires ConnectivityLoss
- **Reconnection test:** Kill a WS connection mid-run, verify reader thread reconnects with backoff, re-subscribes to all channels, and pushes Disconnected sentinel to hot thread
- **Reconciliation test:** Verify local state matches exchange state after 10 minutes of dry-run
- **Reconciliation race test:** Verify that pending orders are skipped during reconciliation, and that a single-cycle divergence does not trigger an alert
- **Background monitor test:** Verify dashboard output reads from StateSnapshot and MetricsSnapshot SPSC queues correctly
- **Graceful shutdown test:** Ctrl+C during active dry-run, verify close frames sent and state logged
- **Go live:** Run on mainnet with minimum possible trade size for 1 hour, monitor continuously
