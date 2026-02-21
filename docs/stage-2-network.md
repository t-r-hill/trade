# Stage 2: Network Layer

## Context

Build the WebSocket client (from scratch over RFC 6455), TLS wrapper, HTTP/1.1 POST client (from scratch), and connection lifecycle management. Both exchange connectors will use this shared infrastructure. No async — all I/O is blocking on dedicated threads.

## Deliverables

### 1. TLS (`crates/network/src/tls.rs`)

- `TlsConnector` struct wrapping a `rustls::ClientConfig` (created once at startup)
- `connect(host: &str, port: u16) -> Result<TlsStream>` — TCP connect + TLS handshake
- Pre-resolve DNS at startup: `resolve(host: &str) -> SocketAddr` using `std::net::ToSocketAddrs`
- `connect_to(addr: SocketAddr, server_name: &str) -> Result<TlsStream>` — connect to pre-resolved IP
- Set `TCP_NODELAY` immediately after socket creation
- TLS session resumption enabled by default in rustls

### 2. WebSocket Client (`crates/network/src/ws.rs`)

From scratch, RFC 6455 over a `TlsStream`:

**Handshake:**
- Generate random 16-byte key, base64 encode -> `Sec-WebSocket-Key` (uses `base64` crate)
- Send: `GET /path HTTP/1.1\r\nHost: host\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ...\r\nSec-WebSocket-Version: 13\r\n\r\n`
- Read response, verify `101 Switching Protocols` and `Sec-WebSocket-Accept` matches SHA-1 hash
- SHA-1 hash for `Sec-WebSocket-Accept` validation uses `ring::digest` (already pulled in by rustls)

**Frame reading:**
- Read 2-byte header: FIN bit, opcode (0x1=text, 0x2=binary, 0x8=close, 0x9=ping, 0xA=pong), mask bit, payload length
- Extended length: if 126 -> read 2 more bytes (u16), if 127 -> read 8 more bytes (u64)
- Server-to-client frames are NOT masked (no mask key to read)
- Read payload into pre-allocated 64KB buffer

**Frame writing:**
- Client-to-server frames MUST be masked
- Generate 4 random mask bytes, XOR over payload
- Write header + mask + masked payload

**Control frames:**
- On ping (0x9): respond with pong (0xA) with same payload
- On close (0x8): send close frame, return disconnect event

**API:**
```rust
pub struct WsClient {
    stream: TlsStream,
    read_buf: [u8; 65536],
    url: String,
}

impl WsClient {
    pub fn connect(url: &str, tls: &TlsConnector) -> Result<Self>;
    pub fn send_text(&mut self, data: &[u8]) -> Result<()>;
    pub fn read_message(&mut self) -> Result<WsMessage>;  // blocks until frame available
}

pub enum WsMessage {
    Text(usize),        // length of data in read_buf
    Binary(usize),
    Ping,
    Pong,
    Close,
}
```

The caller accesses the received data via `&ws.read_buf[..len]` — zero-copy.

### 3. HTTP/1.1 Client (`crates/network/src/http.rs`)

From scratch, minimal POST-only client over persistent TLS:

```rust
pub struct HttpClient {
    stream: TlsStream,
    host: String,
    read_buf: [u8; 65536],
}

impl HttpClient {
    pub fn connect(host: &str, port: u16, tls: &TlsConnector) -> Result<Self>;
    pub fn post(&mut self, path: &str, body: &[u8]) -> Result<HttpResponse>;
}

pub struct HttpResponse {
    pub status: u16,
    pub body_offset: usize,  // offset into read_buf where body starts
    pub body_len: usize,
}
```

**Request format:**
```
POST {path} HTTP/1.1\r\n
Host: {host}\r\n
Content-Type: application/json\r\n
Content-Length: {body.len()}\r\n
Connection: keep-alive\r\n
\r\n
{body}
```

**Response parsing:**
- Read until `\r\n\r\n` found (end of headers)
- Parse status line: `HTTP/1.1 {status} ...\r\n`
- Find `Content-Length` header
- Read remaining body bytes

### 4. Connection Manager (`crates/network/src/connection.rs`)

```rust
pub struct ConnectionManager {
    tls: TlsConnector,
    resolved_addrs: HashMap<String, SocketAddr>,  // DNS cache
}

impl ConnectionManager {
    pub fn new() -> Result<Self>;
    pub fn pre_resolve(&mut self, host: &str) -> Result<SocketAddr>;
    pub fn connect_ws(&self, url: &str) -> Result<WsClient>;
    pub fn connect_http(&self, host: &str, port: u16) -> Result<HttpClient>;
    pub fn reconnect_ws(&self, url: &str, attempt: u32) -> Result<WsClient>;
    // reconnect with exponential backoff: 10ms * 2^attempt, capped at 1s
}
```

## Crate Dependencies

```toml
# crates/network/Cargo.toml
[dependencies]
core = { path = "../core" }
rustls = { version = "0.23", features = ["ring"] }
webpki-roots = "0.26"
base64 = "0.22"
```

WebSocket framing and HTTP are from scratch. Random mask bytes and SHA-1 via `ring` (pulled in by rustls). `base64` is needed for the WebSocket handshake key encoding and `Sec-WebSocket-Accept` verification — `ring` does not expose a public base64 encoder.

## Verification

- Integration test: connect to `wss://api.hyperliquid.xyz/ws`, subscribe to `{"method":"subscribe","subscription":{"type":"bbo","coin":"BTC"}}`, print 5 messages, disconnect
- Integration test: connect to `wss://ws.reya.xyz/`, subscribe to `{"type":"subscribe","channel":"/v2/prices/BTCRUSDPERP"}`, respond to pings, print 5 messages
- Integration test: HTTP POST to `https://api.hyperliquid.xyz/info` with body `{"type":"allMids"}`, verify 200 response with JSON
- Unit test: WS frame encoding/decoding round-trip (text, ping, close)
- Unit test: HTTP response parsing with various header layouts
- Reconnection test: connect, drop the stream, verify `reconnect_ws` succeeds with backoff
