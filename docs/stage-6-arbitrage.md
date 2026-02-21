# Stage 6: Arbitrage Engine

## Context

The core strategy: detect price discrepancies between Hyperliquid and Reya, determine trade direction and size, execute simultaneously on both exchanges. Runs on the single hot thread — no allocations, pure arithmetic, two-tier poll loop.

**Key architectural change:** Reya orders execute via a dedicated writer thread (not directly on the hot thread) to prevent REST latency (5-50ms) from freezing the hot loop. See Section 4a.

## Deliverables

### 1. Strategy State (`crates/strategy/src/state.rs`)

```rust
pub struct PairState {
    pub pair: InstrumentPair,
    pub hl_bbo: Bbo,
    pub reya_bbo: Bbo,
    pub hl_position: Decimal,        // signed: positive = long
    pub reya_position: Decimal,
    pub pending_hl_order: Option<PendingOrder>,
    pub pending_reya_order: Option<PendingOrder>,
    pub bbo_updated: bool,           // flag: set on update, cleared after detection
    pub last_trade_ts: u64,
    pub realized_pnl: Decimal,
}

pub struct PendingOrder {
    pub client_id: u64,
    pub trace_id: u64,
    pub side: Side,
    pub price: Decimal,
    pub size: Decimal,
    pub sent_ts: u64,
}

pub struct StrategyContext {
    pub pairs: Vec<PairState>,
    pub daily_pnl: Decimal,
    pub total_orders_today: u32,
    pub next_trace_id: u64,          // monotonic counter for per-trade correlation
}
```

### 2. Spread Detector (`crates/strategy/src/detector.rs`)

```rust
pub struct FeeSchedule {
    pub hl_taker_fee_bps: Decimal,
    pub reya_taker_fee_bps: Decimal,
}

pub struct ArbOpportunity {
    pub pair_id: u32,
    pub buy_exchange: Exchange,
    pub sell_exchange: Exchange,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub gross_spread_bps: Decimal,
    pub net_spread_bps: Decimal,
    pub suggested_size: Decimal,
    pub bbo_receive_ts: u64,         // nanos: timestamp of the BBO that triggered detection
}

pub fn detect_opportunity(
    pair: &PairState,
    fees: &FeeSchedule,
    min_spread_bps: Decimal,
    max_size: Decimal,
) -> Option<ArbOpportunity>;
```

**Algorithm:**
```
hl_bid = pair.hl_bbo.bid.price
hl_ask = pair.hl_bbo.ask.price
reya_price = pair.reya_bbo.bid.price  // pool price used for both sides

// Case 1: Buy HL, Sell Reya
spread_1 = (reya_price - hl_ask) / hl_ask * 10_000
net_1 = spread_1 - fees.hl_taker - fees.reya_taker

// Case 2: Buy Reya, Sell HL
spread_2 = (hl_bid - reya_price) / reya_price * 10_000
net_2 = spread_2 - fees.reya_taker - fees.hl_taker

best = max(net_1, net_2)
if best > min_spread_bps -> return opportunity with direction

// bbo_receive_ts = min(pair.hl_bbo.local_ts, pair.reya_bbo.local_ts)
// — the earlier of the two BBO timestamps that formed the spread
```

### 3. Sizing (`crates/strategy/src/sizing.rs`)

```rust
pub fn calculate_size(
    opp: &ArbOpportunity,
    pair: &PairState,
    config: &StrategyConfig,
    risk: &RiskConfig,
) -> Decimal;
```

Size = min of:
- `config.order_size` (configured per-trade size — keep small enough that Reya pool impact is negligible)
- HL BBO depth on the relevant side: `pair.hl_bbo.ask.size` if buying HL, `pair.hl_bbo.bid.size` if selling HL. Prevents book walking — ensures the entire order fills at the quoted BBO price.
- `risk.max_position_per_exchange - pair.hl_position.abs()` (remaining capacity)

Returns zero (skip trade) if any input is zero or negative.

**Assumption:** `config.order_size` is set small enough (e.g. 0.001 BTC) that Reya pool price impact is negligible relative to `min_spread_bps`. This is a deliberate simplification — scaling up size requires either pre-querying `getSimulatedPoolPrice` or modelling the AMM curve locally.

### 4. Hot Loop (`crates/strategy/src/engine.rs`)

```rust
pub struct Engine {
    ctx: StrategyContext,
    fees: FeeSchedule,
    config: StrategyConfig,
    risk_config: RiskConfig,
    // Socket handle for HL orders (WebSocket — non-blocking send)
    hl_ws: WsClient,
    // Reya orders go via dedicated writer thread — NOT directly on hot thread
    reya_cmd_queue: &SpscQueue<ReyaOrderCmd, 32>,
    reya_result_queue: &SpscQueue<ReyaOrderResult, 32>,
    // Signing
    hl_signer: HyperliquidSigner,
    reya_signer: ReyaSigner,
    // Order builders
    hl_builder: HlOrderBuilder,
    reya_builder: ReyaOrderBuilder,
    // Background monitor output (no histograms on hot thread)
    state_queue: &SpscQueue<StateSnapshot, 4>,
    metrics_sample_queue: &SpscQueue<MetricsSample, 256>,
    // Two-tier polling state
    idle_spins: u32,
    last_msg_ts: u64,
}

/// Two-tier polling constants
const SPIN_TIGHT_ITERS: u32 = 1000;       // ~1-10us of tight spinning
const SLEEP_MICROS: u64 = 50;             // 50us sleep in idle tier

impl Engine {
    /// Main hot loop — called from the main thread
    pub fn run(
        &mut self,
        hl_queue: &SpscQueue<RawMessage, 128>,
        reya_queue: &SpscQueue<RawMessage, 128>,
        shutdown: &AtomicBool,
    ) {
        loop {
            if shutdown.load(Ordering::Relaxed) { break; }

            let mut had_work = false;

            // 1. Drain HL queue
            while let Some(msg) = hl_queue.try_pop() {
                self.handle_hl_message(&msg);
                had_work = true;
            }

            // 2. Drain Reya queue
            while let Some(msg) = reya_queue.try_pop() {
                self.handle_reya_message(&msg);
                had_work = true;
            }

            // 3. Drain Reya order results (from writer thread)
            while let Some(result) = self.reya_result_queue.try_pop() {
                self.handle_reya_order_result(&result);
                had_work = true;
            }

            // 4. Check each pair for opportunities
            for i in 0..self.ctx.pairs.len() {
                if self.ctx.pairs[i].bbo_updated {
                    self.ctx.pairs[i].bbo_updated = false;
                    self.evaluate_pair(i);
                }
            }

            // 5. Check pending order timeouts (leg-out recovery)
            self.check_timeouts();

            // 6. Push state snapshot (throttled to ~1/sec)
            self.maybe_push_state_snapshot();

            // 7. Two-tier polling: tight spin after activity, sleep when idle
            if had_work {
                self.idle_spins = 0;
                std::hint::spin_loop();
            } else {
                self.idle_spins += 1;
                if self.idle_spins < SPIN_TIGHT_ITERS {
                    std::hint::spin_loop();
                } else {
                    // Fall back to 50us sleep to prevent thermal throttling.
                    // 50us exit latency is far below exchange network RTT (10-50ms).
                    std::thread::sleep(Duration::from_micros(SLEEP_MICROS));
                }
            }
        }
    }

    fn evaluate_pair(&mut self, pair_idx: usize) {
        let pair = &self.ctx.pairs[pair_idx];

        // Skip if pending orders exist
        if pair.pending_hl_order.is_some() || pair.pending_reya_order.is_some() {
            return;
        }

        // --- Metrics instrumentation (raw samples, no histogram on hot thread) ---
        let t0 = now_nanos();

        // Detect
        let opp = detect_opportunity(pair, &self.fees, self.config.min_spread_bps, self.config.order_size);
        let t1 = now_nanos();
        let _ = self.metrics_sample_queue.try_push(MetricsSample { stage: Stage::Detect, nanos: t1 - t0 });

        if let Some(opp) = opp {
            // Risk check
            // ... (returns early on rejection)

            // Size
            let size = calculate_size(&opp, pair, &self.config, &self.risk_config);
            if size.is_zero() { return; }

            let trace_id = self.ctx.next_trace_id;
            self.ctx.next_trace_id += 1;

            // Sign HL order
            let t2 = now_nanos();
            let (hl_sig, hl_nonce) = self.hl_signer.sign_order(&hl_action);
            let t3 = now_nanos();
            let _ = self.metrics_sample_queue.try_push(MetricsSample { stage: Stage::Sign, nanos: t3 - t2 });

            // Send HL order via WebSocket (non-blocking)
            self.hl_ws.send_text(&hl_wire_json);
            let t4 = now_nanos();
            let _ = self.metrics_sample_queue.try_push(MetricsSample { stage: Stage::SocketWrite, nanos: t4 - t3 });
            let _ = self.metrics_sample_queue.try_push(MetricsSample { stage: Stage::RoundTrip, nanos: t4 - opp.bbo_receive_ts });

            // Sign Reya order (pre-serialize on hot thread, send via writer thread)
            let (reya_sig, reya_nonce) = self.reya_signer.sign_order(&reya_order_data);
            let reya_json = serialize_reya_order(&reya_order, &reya_sig);

            // Push to Reya writer thread via SPSC queue — does NOT block hot thread
            let cmd = ReyaOrderCmd {
                kind: ReyaOrderCmdKind::Place { data: reya_json_buf, len: reya_json_len },
                client_id: req.client_id,
                trace_id,
                sent_ts: now_nanos(),
            };
            if self.reya_cmd_queue.try_push(cmd).is_err() {
                eprintln!("WARN: Reya cmd queue full, dropping order");
            }

            // Mark pending on both sides
            let pair = &mut self.ctx.pairs[pair_idx];
            pair.pending_hl_order = Some(PendingOrder { /* ... */ });
            pair.pending_reya_order = Some(PendingOrder { /* ... */ });
        }
    }
}
```

### 4a. Reya Writer Thread

**Rationale (GAP-1 fix):** Reya orders go via REST (HTTP POST). A blocking TLS write + response read freezes the caller for 5-50ms. If done on the hot thread, all BBO processing stalls during this time. Moving Reya order execution to a dedicated thread keeps the hot loop responsive.

```rust
/// Spawned as a dedicated thread. Reads ReyaOrderCmd from the SPSC queue,
/// executes via HTTP, and pushes ReyaOrderResult back.
pub fn reya_writer_loop(
    cmd_queue: &SpscQueue<ReyaOrderCmd, 32>,
    result_queue: &SpscQueue<ReyaOrderResult, 32>,
    http: &mut HttpClient,
    shutdown: &AtomicBool,
) {
    loop {
        if shutdown.load(Ordering::Relaxed) { break; }

        match cmd_queue.try_pop() {
            Some(cmd) => {
                let start = now_nanos();
                let result = match cmd.kind {
                    ReyaOrderCmdKind::Place { ref data, len } => {
                        let body = &data[..len as usize];
                        match http.post("/v2/createOrder", body) {
                            Ok(resp) => parse_reya_order_response(resp, cmd.client_id, cmd.trace_id),
                            Err(_) => ReyaOrderResult {
                                client_id: cmd.client_id,
                                trace_id: cmd.trace_id,
                                status: OrderStatus::Rejected,
                                exchange_order_id: 0,
                                latency_ns: now_nanos() - start,
                            },
                        }
                    }
                    ReyaOrderCmdKind::Cancel { order_id } => {
                        // ... cancel logic
                    }
                    ReyaOrderCmdKind::CancelAll => {
                        // ... cancel all logic
                    }
                };
                let _ = result_queue.try_push(result);
            }
            None => {
                // No commands — sleep briefly
                std::thread::sleep(Duration::from_micros(100));
            }
        }
    }
}
```

**Data flow:**
```
Hot Thread                          Reya Writer Thread
    |                                       |
    |-- ReyaOrderCmd (SPSC queue) --------->|
    |   (pre-signed, pre-serialized JSON)   |
    |                                       |-- HTTP POST to Reya REST
    |                                       |-- Parse response
    |<-- ReyaOrderResult (SPSC queue) ------|
    |   (status, exchange_order_id, latency)|
```

The hot thread never blocks on Reya REST. Signing and JSON serialization happen on the hot thread (sub-microsecond), only the blocking HTTP call is offloaded.

### 5. Leg-Out Recovery

If one fill arrives and the other order times out (e.g., 5 seconds):
1. Cancel the unfilled order
2. Close the filled position at market (IOC order on that exchange)
3. Log the event as a risk incident

Tracked via `PendingOrder.sent_ts` — checked each loop iteration.

**For Reya leg-out recovery:** Cancel and IOC close commands go through the Reya writer thread with a shorter timeout (2s). If recovery also fails, escalate to circuit breaker.

```rust
fn check_timeouts(&mut self) {
    let now = now_nanos();
    let timeout_ns = 5_000_000_000; // 5 seconds

    for pair in &mut self.ctx.pairs {
        // Check HL pending timeout
        if let Some(ref pending) = pair.pending_hl_order {
            if now - pending.sent_ts > timeout_ns {
                // HL order timed out — cancel via WS, close Reya position if filled
                self.handle_leg_out(pair, Exchange::Hyperliquid);
            }
        }
        // Check Reya pending timeout
        if let Some(ref pending) = pair.pending_reya_order {
            if now - pending.sent_ts > timeout_ns {
                // Reya order timed out — cancel via writer thread, close HL position if filled
                self.handle_leg_out(pair, Exchange::Reya);
            }
        }
    }
}
```

## Crate Dependencies

```toml
# crates/strategy/Cargo.toml
[dependencies]
core = { path = "../core" }
hyperliquid = { path = "../hyperliquid" }
reya = { path = "../reya" }
network = { path = "../network" }
signing = { path = "../signing" }
```

## Verification

- Unit test: `detect_opportunity` with known Bbo values and fee schedule
- Unit test: sizing respects all limits
- Unit test: two-tier polling transitions (tight spin -> sleep after N idle iterations)
- Dry-run replay: feed recorded market data through engine, verify opportunity log matches manual calculation
- Dry-run live: connect to both exchanges, run for 1 hour, log all detected opportunities
- Benchmark: full `evaluate_pair` with 5 pairs < 10us
- Leg-out test: simulate one fill + one timeout, verify recovery logic
- Verify metrics histograms are populated after evaluate_pair runs (not empty)
- Verify Reya writer thread processes commands and returns results via SPSC queues
