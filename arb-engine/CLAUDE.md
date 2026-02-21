# Arb Engine — Project Constitution

## What This Is

Low-latency perpetual futures arbitrage engine trading between Hyperliquid and Reya Network. Rust, no async, single hot thread architecture.

## Build & Test

```bash
cargo build                          # debug build
cargo build --release                # release build (use for benchmarking)
cargo test                           # all tests
cargo test -p core                   # core crate only
cargo clippy -- -D warnings          # lint
```

### Recommended release flags

```
RUSTFLAGS="-C target-cpu=native -C opt-level=3 -C lto=fat -C codegen-units=1"
```

Enables NEON SIMD for sonic-rs, LTO for cross-crate inlining on the hot path.

### Run

```bash
# Dry-run mode (default in config.toml)
HL_PRIVATE_KEY=0x... REYA_PRIVATE_KEY=0x... cargo run -p engine

# Or with release optimisations
HL_PRIVATE_KEY=0x... REYA_PRIVATE_KEY=0x... cargo run -p engine --release
```

## Architecture

### Thread Layout (5 threads)

```
[Main/Hot Thread]     spin-poll SPSC queues, detect opportunities, sign orders, send HL via WS
[HL WS Reader]        blocking read from Hyperliquid WebSocket, push RawMessage to SPSC
[Reya WS Reader]      blocking read from Reya WebSocket, push RawMessage to SPSC
[Reya Writer]         blocking HTTP POST for Reya orders, push ReyaOrderResult to SPSC
[Background Monitor]  1s dashboard, 10s reconciliation, 60s funding rates, owns all histograms
```

### Data Flow

```
HL WS Reader ──RawMessage──> [hl_queue 128] ───────────────> Hot Thread
Reya WS Reader ─RawMessage─> [reya_queue 128] ────────────>    │  │
                              [reya_result_queue 32] ────────>  │  │
                                    ^                           │  │
Reya Writer <──ReyaOrderCmd── [reya_cmd_queue 32] <────────────┘  │
                                                                  │
                              HL WS (send_text) <─────────────────┘
                                                                  │
Background Monitor <──StateSnapshot── [state_queue 4] <───────────┘
                   <──MetricsSample── [metrics_sample_queue 256] <─┘
```

### Key Design Decisions

- **No async runtime.** All I/O is blocking on dedicated threads. No `.await`, no `Future` boxing, no task scheduler jitter.
- **SPSC queues from scratch.** Cache-line padded head/tail, `Acquire`/`Release` atomics only (no `SeqCst`), `T: Copy` bound, inline fixed-size backing array.
- **No hot-path allocations.** All buffers pre-allocated. `RawMessage` uses `[u8; 4096]` inline. No `Vec`, no `String` on the hot path.
- **Fixed-point arithmetic.** `rust_decimal` everywhere. No IEEE 754 floats for prices or sizes.
- **Two-tier polling.** Tight spin for 1000 iterations after last message, then fall back to `thread::sleep(50us)` to prevent thermal throttling.
- **Reya orders via writer thread.** REST POST blocks 5-50ms. Hot thread pushes pre-signed, pre-serialised commands to SPSC queue; writer thread executes HTTP and pushes results back.
- **Metrics samples, not histograms, on hot thread.** Hot thread pushes `MetricsSample` (16 bytes) to SPSC queue. Background thread owns `hdrhistogram` and computes percentiles.

## Code Conventions

- **No `unwrap()` on the hot path.** Use `if let` / `match` / early return.
- **No allocations on the hot path.** Pre-allocate all buffers. Use stack arrays, not `Vec`.
- **`Copy` types for SPSC payloads.** Everything that crosses a queue boundary must be `Copy`.
- **Strip trailing zeros** on all `Decimal` values sent to Hyperliquid. Use `decimal::strip_trailing_zeros()`.
- **Lowercase addresses** before signing. Both HL and Reya EIP-712 signing are case-sensitive.
- **`SecretString` for private keys.** Wrap env var reads in `secrecy::SecretString`. Expose only via `.expose_secret()` at signer construction.
- **Sync signing only.** Use `alloy_signer::SignerSync::sign_typed_data_sync()`, never the async variant.

## Exchange Endpoints

### Hyperliquid

- WS: `wss://api.hyperliquid.xyz/ws` (mainnet), `wss://api.hyperliquid-testnet.xyz/ws` (testnet)
- REST: `POST https://api.hyperliquid.xyz/info` (read), `POST https://api.hyperliquid.xyz/exchange` (write)
- Orders go via WS (bidirectional)
- Rate limits: 1200 weight/min, 100 WS connections, 2000 msgs/min

### Reya Network

- WS: `wss://ws.reya.xyz/` (mainnet), `wss://websocket-testnet.reya.xyz/` (testnet)
- REST: `https://api.reya.xyz/v2` (mainnet), `https://api-test.reya.xyz/v2` (testnet)
- Orders go via REST POST (not WS)
- Must respond `{"type":"pong"}` to `{"type":"ping"}` (application-level, not WS ping)
- 100ms block time — REST latency dominated by chain settlement
- Chain ID: 1729 (mainnet), 89346162 (testnet)

## Signing

### Hyperliquid (Phantom Agent)

1. Serialize action to msgpack (`rmp_serde`)
2. Append nonce (8 bytes BE) + vault flag
3. Keccak256 hash -> connectionId
4. Build phantom Agent struct with source "a" (mainnet) / "b" (testnet)
5. EIP-712 sign with domain: `Exchange`, version `1`, chainId `1337`, verifyingContract `0x0`
6. Use `SignerSync::sign_typed_data_sync()` — NOT async

### Reya

1. EIP-712 sign order data
2. Domain: chainId 1729
3. Hex-encode signature into REST request body

## Sizing

- `order_size` configured small enough that Reya pool impact is negligible
- Capped at HL BBO depth on the relevant side to prevent book walking
- Further capped by per-exchange position limits

## Testing Approach

- Unit tests for core logic (SPSC, decimal, spread detection, sizing, risk)
- Integration tests against testnet for network/signing (marked `#[ignore]` by default)
- Dry-run mode for full pipeline testing without real execution
- Benchmarks for hot-path functions (`evaluate_pair`, parsing, signing)
