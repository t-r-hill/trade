# Stage 4: Hyperliquid Connector

## Context

Full Hyperliquid integration: parse market data from WebSocket, manage orders bidirectionally over the same WebSocket, track account state. Uses the network layer (Stage 2) and signing (Stage 3).

## Key Reference

- WS endpoint: `wss://api.hyperliquid.xyz/ws` (mainnet), `wss://api.hyperliquid-testnet.xyz/ws` (testnet)
- REST endpoint: `POST https://api.hyperliquid.xyz/info` (read), `POST https://api.hyperliquid.xyz/exchange` (write)
- WS supports bidirectional: receive market data AND send exchange actions
- Rate limits: 1200 weight/min per IP, 100 WS connections, 1000 subscriptions, 2000 msgs/min

## Deliverables

### 1. Wire Types (`crates/hyperliquid/src/wire.rs`)

```rust
// Outgoing: order placement
#[derive(Serialize)]
pub struct HlOrderWire {
    pub a: u32,        // asset index
    pub b: bool,       // is_buy
    pub p: String,     // price (trailing zeros stripped)
    pub s: String,     // size (trailing zeros stripped)
    pub r: bool,       // reduce_only
    pub t: HlOrderType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,  // client order ID (hex)
}

#[derive(Serialize)]
pub struct HlOrderType {
    pub limit: HlTif,
}

#[derive(Serialize)]
pub struct HlTif {
    pub tif: String,  // "Gtc", "Ioc", "Alo"
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum HlAction {
    #[serde(rename = "order")]
    Order { orders: Vec<HlOrderWire>, grouping: String },
    #[serde(rename = "cancel")]
    Cancel { cancels: Vec<HlCancelWire> },
    #[serde(rename = "cancelByCloid")]
    CancelByCloid { cancels: Vec<HlCancelCloidWire> },
}

#[derive(Serialize)]
pub struct HlCancelWire { pub a: u32, pub o: u64 }

#[derive(Serialize)]
pub struct HlCancelCloidWire { pub asset: u32, pub cloid: String }

// Full exchange request envelope
#[derive(Serialize)]
pub struct HlExchangeRequest {
    pub action: HlAction,
    pub nonce: u64,
    pub signature: HlSignatureWire,
}

#[derive(Serialize)]
pub struct HlSignatureWire { pub r: String, pub s: String, pub v: u8 }
```

### 2. Market Data Parser (`crates/hyperliquid/src/parser.rs`)

Zero-copy parsing with sonic-rs:

```rust
// Incoming BBO update
#[derive(Deserialize)]
pub struct WsBboMsg<'a> {
    pub data: WsBboData<'a>,
}

#[derive(Deserialize)]
pub struct WsBboData<'a> {
    pub coin: &'a str,
    pub bbo: WsBboLevels<'a>,
    pub time: u64,
}

#[derive(Deserialize)]
pub struct WsBboLevels<'a> {
    pub bid: Option<WsLevel<'a>>,
    pub ask: Option<WsLevel<'a>>,
}

#[derive(Deserialize)]
pub struct WsLevel<'a> {
    pub px: &'a str,
    pub sz: &'a str,
}

// Parse into core::Bbo
pub fn parse_bbo(raw: &[u8], local_ts: u64) -> Result<(AssetId, Bbo)>;
```

Also parse:
- `orderUpdates` channel -> `OrderAck` / `OrderStatus` updates
- `userFills` channel -> `Fill`
- Route by top-level `"channel"` field

### 3. Order Builder (`crates/hyperliquid/src/orders.rs`)

```rust
pub struct HlOrderBuilder {
    asset_map: Vec<(AssetId, u32)>,  // core AssetId -> HL asset index
}

impl HlOrderBuilder {
    pub fn build_order(&self, req: &OrderRequest) -> Result<HlOrderWire>;
    pub fn build_cancel(&self, asset_id: AssetId, order_id: u64) -> HlCancelWire;
    pub fn build_action(&self, orders: Vec<HlOrderWire>) -> HlAction;
    pub fn build_request(&self, action: HlAction, sig: Signature, nonce: u64) -> HlExchangeRequest;
}
```

Key: `build_order` must call `decimal::strip_trailing_zeros` for price and size fields.

### 4. Subscriptions (`crates/hyperliquid/src/subscriptions.rs`)

Generate subscription JSON messages:

```rust
pub fn subscribe_bbo(coin: &str) -> String;
// {"method":"subscribe","subscription":{"type":"bbo","coin":"BTC"}}

pub fn subscribe_order_updates(address: &str) -> String;
// {"method":"subscribe","subscription":{"type":"orderUpdates","user":"0x..."}}

pub fn subscribe_user_fills(address: &str) -> String;
// {"method":"subscribe","subscription":{"type":"userFills","user":"0x..."}}
```

### 5. Book State (`crates/hyperliquid/src/book.rs`)

```rust
pub struct HlBookState {
    bbos: HashMap<u32, Bbo>,  // asset_index -> current Bbo
}

impl HlBookState {
    pub fn update(&mut self, asset_id: u32, bbo: Bbo);
    pub fn get(&self, asset_id: u32) -> Option<&Bbo>;
}
```

### Multi-Coin

One WS connection carries all subscriptions. Parser routes by `"coin"` field to correct instrument. `subscribe_bbo` called once per configured pair at startup.

## Crate Dependencies

```toml
# crates/hyperliquid/Cargo.toml
[dependencies]
core = { path = "../core" }
network = { path = "../network" }
signing = { path = "../signing" }
sonic-rs = "0.5"
serde = { version = "1", features = ["derive"] }
```

## Verification

- Receive + parse BBO for BTC and ETH simultaneously from testnet WS
- Place a GTC limit order on testnet via WS, observe `orderUpdates` ack, cancel it
- Verify trailing-zero stripping: `Decimal::new(50000, 1)` -> `"5000"` not `"5000.0"`
- Benchmark: parse a BBO JSON message in < 1us
- Round-trip: place order, receive fill (use a price that crosses the book on testnet)
