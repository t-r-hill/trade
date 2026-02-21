# Stage 3: Signing & Auth

## Context

Build EIP-712 signing infrastructure using alloy. Both Hyperliquid and Reya use EIP-712 but with different domains and encoding schemes. Hyperliquid has a complex "phantom agent" flow involving msgpack serialization. This is the most error-prone stage — signing bugs lose money. Verify against reference SDK outputs.

## Deliverables

### 1. Wallet (`crates/signing/src/wallet.rs`)

```rust
use alloy_signer_local::PrivateKeySigner;

pub struct Wallet {
    pub signer: PrivateKeySigner,
    pub address: Address,
}

impl Wallet {
    pub fn from_env(env_var: &str) -> Result<Self>;
    // Reads hex private key from env, creates PrivateKeySigner, derives address
}
```

### 2. Hyperliquid Phantom Agent (`crates/signing/src/hyperliquid/phantom_agent.rs`)

The most complex piece. Exact flow:

```rust
pub fn sign_l1_action(
    wallet: &Wallet,
    action: &impl Serialize,  // the HlAction to sign
    nonce: u64,
    vault_address: Option<Address>,
    is_mainnet: bool,
) -> Result<Signature> {
    // 1. Serialize action to msgpack
    let action_bytes = rmp_serde::to_vec(action)?;

    // 2. Build connection hash input
    let mut buf = Vec::with_capacity(action_bytes.len() + 9);
    buf.extend_from_slice(&action_bytes);
    buf.extend_from_slice(&nonce.to_be_bytes());
    match vault_address {
        None => buf.push(0x00),
        Some(addr) => {
            buf.push(0x01);
            buf.extend_from_slice(addr.as_slice());
        }
    }

    // 3. Hash to get connectionId
    let connection_id = keccak256(&buf);

    // 4. Build phantom Agent struct
    let source = if is_mainnet { "a" } else { "b" };
    // Agent { source: String, connectionId: B256 }

    // 5. EIP-712 sign with domain:
    //    name: "Exchange", version: "1", chainId: 1337, verifyingContract: 0x0
    let domain = eip712_domain! {
        name: "Exchange",
        version: "1",
        chain_id: 1337,
        verifying_contract: Address::ZERO,
    };

    // 6. Sign and return {r, s, v}
    // IMPORTANT: Use SignerSync trait, NOT the async sign_typed_data.
    // The entire design forbids async — .await requires an async context.
    use alloy_signer::SignerSync;
    wallet.signer.sign_typed_data_sync(&agent, &domain)
}
```

**Critical details:**
- Field order in serde for msgpack MUST match the Python SDK exactly
- Address strings must be lowercased before signing
- Trailing zeros on numeric fields can cause signature mismatches
- `nonce` should be current millis timestamp

### 3. Hyperliquid Signer (`crates/signing/src/hyperliquid/signer.rs`)

```rust
pub struct HyperliquidSigner {
    wallet: Wallet,
    is_mainnet: bool,
    domain: Eip712Domain,          // pre-computed at construction
    nonce: AtomicU64,              // millis timestamp
}

impl HyperliquidSigner {
    pub fn new(wallet: Wallet, is_mainnet: bool) -> Self;
    pub fn sign_order(&self, action: &HlAction) -> Result<(Signature, u64)>;
    pub fn sign_cancel(&self, action: &HlAction) -> Result<(Signature, u64)>;
    // Both call sign_l1_action internally
}
```

### 4. Reya Signer (`crates/signing/src/reya/signer.rs`)

```rust
pub struct ReyaSigner {
    wallet: Wallet,
    chain_id: u64,                  // 1729
    domain: Eip712Domain,           // pre-computed
    nonce: AtomicU64,               // sequential counter
}

impl ReyaSigner {
    pub fn new(wallet: Wallet, chain_id: u64) -> Self;
    pub fn sign_order(&self, order: &ReyaOrderData) -> Result<(String, u64)>;
    // Returns hex-encoded signature string + nonce used
}
```

EIP-712 domain for Reya:
- `chainId: 1729`
- Other domain fields TBD — need to verify against Reya Python SDK during implementation

### 5. Nonce Manager (`crates/signing/src/nonce.rs`)

```rust
pub struct NonceManager {
    counter: AtomicU64,
    mode: NonceMode,
}

pub enum NonceMode {
    Timestamp,   // millis since epoch (Hyperliquid)
    Sequential,  // incrementing counter (Reya)
}

impl NonceManager {
    pub fn next(&self) -> u64;
}
```

## Crate Dependencies

```toml
# crates/signing/Cargo.toml
[dependencies]
core = { path = "../core" }
alloy-primitives = "1"
alloy-sol-types = { version = "1", features = ["eip712-derive"] }
alloy-signer = "1"
alloy-signer-local = "1"
rmp-serde = "1"
```

## Verification

- **Hyperliquid signing test:** Sign a known order action with a known private key, compare the resulting `{r, s, v}` against output from the Hyperliquid Python SDK (`hyperliquid.utils.signing.sign_l1_action`)
- **Reya signing test:** Sign a known order with a known private key, compare against Reya Python SDK
- **Round-trip test:** Sign an action, recover the signer address, verify it matches the wallet address
- **Nonce test:** Timestamp nonce is within expected range, sequential nonce increments correctly
- **Benchmark:** `sign_l1_action` completes in < 150us (measure with `Instant::now()`)
