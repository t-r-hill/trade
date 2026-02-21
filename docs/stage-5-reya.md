# Stage 5: Reya Connector

## Context

Full Reya Network integration: market data via WebSocket, orders via REST API, account state tracking. Uses network layer (Stage 2) and signing (Stage 3). Reya uses a passive LP pool model — there is no traditional order book, so "price" means pool execution price.

## Key Reference

- WS: `wss://ws.reya.xyz/` (mainnet), `wss://websocket-testnet.reya.xyz/` (testnet)
- REST: `https://api.reya.xyz/v2` (mainnet), `https://api-test.reya.xyz/v2` (testnet)
- Chain ID: 1729 (mainnet), 89346162 (testnet)
- Settlement in rUSD
- 100ms block time — REST latency is acceptable since block time dominates
- Must respond `{"type":"pong"}` to `{"type":"ping"}`

## Deliverables

### 1. Wire Types (`crates/reya/src/wire.rs`)

```rust
// Outgoing: create order
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReyaCreateOrder {
    pub exchange_id: u32,
    pub account_id: u32,
    pub symbol: String,
    pub is_buy: bool,
    pub qty: String,
    pub limit_px: String,
    pub order_type: String,      // "LIMIT"
    pub time_in_force: String,   // "IOC" or "GTC"
    pub reduce_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    pub signature: String,       // hex-encoded EIP-712 sig
    pub nonce: String,
    pub signer_wallet: String,   // 0x address
}

// Outgoing: cancel order
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReyaCancelOrder {
    pub order_id: Option<String>,
    pub client_order_id: Option<String>,
}

// Response from createOrder
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReyaOrderResponse {
    pub status: String,
    pub order_id: Option<String>,
    pub exec_qty: Option<String>,
    pub cum_qty: Option<String>,
    pub client_order_id: Option<String>,
}
```

### 2. Market Data Parser (`crates/reya/src/parser.rs`)

```rust
// WS channel data envelope
#[derive(Deserialize)]
pub struct WsChannelMsg<'a> {
    #[serde(rename = "type")]
    pub msg_type: &'a str,     // "channel_data" or "ping"
    pub channel: Option<&'a str>,
    pub timestamp: Option<u64>,
    // data parsed separately based on channel
}

// Price update from /v2/prices/{symbol}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReyaPriceData<'a> {
    pub symbol: &'a str,
    pub oracle_price: Option<&'a str>,
    pub pool_price: Option<&'a str>,
    pub updated_at: u64,
}

// Market summary from /v2/market/{symbol}/summary
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReyaMarketSummary<'a> {
    pub symbol: &'a str,
    pub funding_rate: Option<&'a str>,
    pub volume_24h: Option<&'a str>,
    pub throttled_oracle_price: Option<&'a str>,
    pub throttled_pool_price: Option<&'a str>,
}

// Order change from /v2/wallet/{addr}/orderChanges
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReyaOrderChange<'a> {
    pub order_id: &'a str,
    pub status: &'a str,
    pub qty: Option<&'a str>,
    pub limit_px: Option<&'a str>,
}

pub fn parse_ws_message(raw: &[u8], local_ts: u64) -> Result<ReyaWsEvent>;
pub fn parse_price_to_bbo(price: &ReyaPriceData, local_ts: u64) -> Bbo;
```

**Pricing note:** Reya doesn't have a bid/ask book — it has pool prices. For arb detection, we treat `pool_price` as both bid and ask (the actual execution price depends on trade direction via `getSimulatedPoolPrice`, but for spread detection the pool price is the reference).

### 3. Order Builder (`crates/reya/src/orders.rs`)

```rust
pub struct ReyaOrderBuilder {
    signer: ReyaSigner,
    exchange_id: u32,
    account_id: u32,
    address: String,
}

impl ReyaOrderBuilder {
    pub fn build_order(&self, req: &OrderRequest) -> Result<ReyaCreateOrder>;
    pub fn build_cancel(&self, order_id: &str) -> ReyaCancelOrder;
}
```

`build_order` signs the order via EIP-712 and includes the hex signature in the request body.

### 4. Subscriptions (`crates/reya/src/subscriptions.rs`)

```rust
pub fn subscribe_prices(symbol: &str) -> String;
// {"type":"subscribe","channel":"/v2/prices/BTCRUSDPERP"}

pub fn subscribe_market_summary(symbol: &str) -> String;
// {"type":"subscribe","channel":"/v2/market/BTCRUSDPERP/summary"}

pub fn subscribe_order_changes(address: &str) -> String;
// {"type":"subscribe","channel":"/v2/wallet/0x.../orderChanges"}

pub fn subscribe_positions(address: &str) -> String;
// {"type":"subscribe","channel":"/v2/wallet/0x.../positions"}

pub fn subscribe_executions(address: &str) -> String;
// {"type":"subscribe","channel":"/v2/wallet/0x.../perpExecutions"}

pub fn pong() -> &'static str;
// {"type":"pong"}
```

### 5. REST Client (`crates/reya/src/api.rs`)

Uses the from-scratch HTTP client from Stage 2:

```rust
pub struct ReyaApi {
    http: HttpClient,  // persistent connection to api.reya.xyz
}

impl ReyaApi {
    pub fn create_order(&mut self, order: &ReyaCreateOrder) -> Result<ReyaOrderResponse>;
    pub fn cancel_order(&mut self, cancel: &ReyaCancelOrder) -> Result<()>;
    pub fn cancel_all(&mut self) -> Result<()>;
    pub fn get_positions(&mut self, address: &str) -> Result<Vec<ReyaPosition>>;
    pub fn get_open_orders(&mut self, address: &str) -> Result<Vec<ReyaOpenOrder>>;
}
```

### Multi-Coin

One WS connection, multiple channel subscriptions. Route by `channel` field in incoming messages.

## Crate Dependencies

```toml
# crates/reya/Cargo.toml
[dependencies]
core = { path = "../core" }
network = { path = "../network" }
signing = { path = "../signing" }
sonic-rs = "0.5"
serde = { version = "1", features = ["derive"] }
```

## Verification

- Receive + parse price updates for BTCRUSDPERP from testnet WS
- Respond to pings correctly (connection stays alive for > 60s)
- Place a limit order on testnet via REST, observe orderChanges WS update, cancel
- Multi-coin: subscribe to 2+ symbols, verify routing
- Benchmark: parse price message in < 1us
