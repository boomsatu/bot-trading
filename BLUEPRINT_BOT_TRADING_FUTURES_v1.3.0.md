# 🤖 Blueprint Platform Bot Trading Futures
> **Stack:** Rust (Backend) · React (UI) · Redis · Custom Message Broker · TimescaleDB  
> **Versi Dokumen:** 1.3.0  
> **Status:** Draft — Internal Engineering Reference  
> **Changelog v1.1.0:** WSS Private Channel untuk order placement (Section 3.6, 4.2, 8, 12, 13, 14)  
> **Changelog v1.2.0:** WSS Connectivity Management — state machine, circuit breaker, idempotency key, bot pause/resume, post-reconnect reconciliation (Section 3.6, 4.4 baru, 12)  
> **Changelog v1.3.0:** Admin Panel (Section 15), Invoice & Payment System dengan crypto USDT multi-chain ETH/BSC/TRX (Section 16), Payment Monitor — block scanner 3000 blok + HD wallet derivation (Section 17), System Blockchain Settings, skema DB baru, direktori baru, fase baru (Section 12, 18)

---

## Daftar Isi

1. [Visi & Tujuan Platform](#1-visi--tujuan-platform)
2. [Arsitektur Sistem](#2-arsitektur-sistem)
3. [Deskripsi Service](#3-deskripsi-service)
   - 3.1 [API Gateway](#31-api-gateway)
   - 3.2 [Custom Message Broker](#32-custom-message-broker)
   - 3.3 [Bot Service](#33-bot-service)
   - 3.4 [Risk Service](#34-risk-service)
   - 3.5 [Data Service](#35-data-service)
   - 3.6 [Exchange Connector](#36-exchange-connector)
   - 3.7 [Redis Cache](#37-redis-cache)
   - 3.8 [UI Realtime](#38-ui-realtime)
4. [Alur Data & Flow](#4-alur-data--flow)
   - 4.1 [Market Data Flow](#41-market-data-flow)
   - 4.2 [Order Lifecycle](#42-order-lifecycle)
   - 4.3 [Risk Guard Flow](#43-risk-guard-flow)
   - 4.4 [WSS Trading Disconnect & Recovery Flow](#44-wss-trading-disconnect--recovery-flow)
   - 4.5 [UI Realtime Flow](#45-ui-realtime-flow)
5. [Skema Database](#5-skema-database)
6. [Protokol Komunikasi](#6-protokol-komunikasi)
   - 6.1 [Topic Message Broker](#61-topic-message-broker)
   - 6.2 [WebSocket API (UI)](#62-websocket-api-ui)
   - 6.3 [REST API Gateway](#63-rest-api-gateway)
7. [Strategi Bot](#7-strategi-bot)
8. [Struktur Direktori](#8-struktur-direktori)
9. [Konfigurasi & Environment](#9-konfigurasi--environment)
10. [Deployment](#10-deployment)
11. [Monitoring & Observability](#11-monitoring--observability)
12. [Fase Pekerjaan & Checklist](#12-fase-pekerjaan--checklist)
13. [Keputusan Arsitektur (ADR)](#13-keputusan-arsitektur-adr)
14. [Risiko & Mitigasi](#14-risiko--mitigasi)
15. [Admin Panel](#15-admin-panel)
    - 15.1 [Admin Service](#151-admin-service)
    - 15.2 [Admin API Endpoints](#152-admin-api-endpoints)
    - 15.3 [Admin UI Pages](#153-admin-ui-pages)
    - 15.4 [System Settings — Blockchain Configuration](#154-system-settings--blockchain-configuration)
16. [Invoice & Payment System](#16-invoice--payment-system)
    - 16.1 [Konsep & Tipe Invoice](#161-konsep--tipe-invoice)
    - 16.2 [HD Wallet Derivation — One Wallet Per Invoice](#162-hd-wallet-derivation--one-wallet-per-invoice)
    - 16.3 [Chain & Token Configuration](#163-chain--token-configuration)
    - 16.4 [Invoice Lifecycle Flow](#164-invoice-lifecycle-flow)
    - 16.5 [Payment Service](#165-payment-service)
17. [Payment Monitor](#17-payment-monitor)
    - 17.1 [Arsitektur Payment Monitor](#171-arsitektur-payment-monitor)
    - 17.2 [Polling Loop — 15 Detik Interval](#172-polling-loop--15-detik-interval)
    - 17.3 [Block Scanner — ETH / BSC (EVM)](#173-block-scanner--eth--bsc-evm)
    - 17.4 [Block Scanner — TRX (Tron)](#174-block-scanner--trx-tron)
    - 17.5 [Konfirmasi & Settlement](#175-konfirmasi--settlement)
    - 17.6 [Payment Monitor State Machine](#176-payment-monitor-state-machine)
18. [Fase 10 — Admin, Invoice & Payment System](#18-fase-10--admin-invoice--payment-system)

---

## 1. Visi & Tujuan Platform

### Visi
Membangun platform bot trading futures yang **cepat**, **andal**, dan **aman** — mampu menjalankan banyak bot secara bersamaan dengan latensi eksekusi order di bawah 50ms dari sinyal hingga request ke exchange.

### Tujuan Utama
- Menjalankan **multi-bot concurrent** berbasis strategi yang dapat dikonfigurasi (Grid, DCA, Scalping, Arbitrage)
- Menyediakan **UI realtime** untuk monitoring posisi, PnL, dan aktivitas bot
- Melindungi modal dengan **risk management layer** yang berjalan sebelum setiap order
- Mendukung **multiple exchange** (Binance Futures, Bybit, OKX) via unified connector
- Seluruh backend dibangun dengan **Rust** untuk performa dan keamanan memori

### Prinsip Desain
| Prinsip | Implementasi |
|---|---|
| Low latency | In-process message broker + WebSocket order placement (target < 30ms end-to-end) |
| Fault isolation | Setiap bot = task independen, crash satu tidak memengaruhi lain |
| Observability | Semua event dapat di-trace, di-log, dan di-alert |
| Extensibility | Strategi baru cukup implement trait `Strategy` |
| Security | JWT auth, API key enkripsi AES-256, no plaintext secret |

---

## 2. Arsitektur Sistem

```
┌─────────────────────────────────────────────────────────────────────┐
│                          CLIENT LAYER                               │
│                                                                     │
│   ┌──────────────────┐              ┌──────────────────────┐        │
│   │   Web UI (React) │              │   API Client (REST)  │        │
│   │   WebSocket      │              │   3rd party / mobile │        │
│   └────────┬─────────┘              └──────────┬───────────┘        │
└────────────┼──────────────────────────────────┼────────────────────┘
             │ HTTPS / WSS                       │ HTTPS
┌────────────▼───────────────────────────────────▼────────────────────┐
│                         GATEWAY LAYER                               │
│                                                                     │
│   ┌──────────────────────────────────────┐  ┌──────────────────┐   │
│   │           API Gateway (Rust/Axum)    │  │   Redis Cache    │   │
│   │  - JWT / API Key Auth                │◄─►  - Session      │   │
│   │  - Rate Limiting                     │  │  - Hot data      │   │
│   │  - TLS Termination                   │  │  - Rate counter  │   │
│   │  - WS Upgrade & Route               │  └──────────────────┘   │
│   └──────────────────────┬───────────────┘                         │
└──────────────────────────┼──────────────────────────────────────────┘
                           │ publish
┌──────────────────────────▼──────────────────────────────────────────┐
│                      BROKER LAYER                                   │
│                                                                     │
│   ┌─────────────────────────────────────────────────────────────┐   │
│   │                Custom Message Broker (Rust)                 │   │
│   │                                                             │   │
│   │  [order.cmd] [market.data] [bot.signal] [risk.alert]       │   │
│   │                                                             │   │
│   │  - Topic-based pub/sub                                      │   │
│   │  - In-memory ring buffer per topic                          │   │
│   │  - Backpressure control + drop policy                       │   │
│   │  - Multiple consumers per topic                             │   │
│   └──────┬───────────────┬───────────────────┬──────────────────┘   │
└──────────┼───────────────┼───────────────────┼──────────────────────┘
           │               │                   │
┌──────────▼───┐  ┌────────▼──────┐  ┌─────────▼──────────────────────┐
│  SERVICE LAYER│  │               │  │                                │
│              │  │               │  │                                │
│  ┌──────────┐│  │ ┌───────────┐ │  │  ┌────────────┐               │
│  │Bot Service││  │ │  Risk     │ │  │  │  Data      │               │
│  │          ││  │ │  Service  │ │  │  │  Service   │               │
│  │ Task A   ││  │ │           │ │  │  │            │               │
│  │ Task B   ││  │ │ - Drawdown│ │  │  │ - Aggregate│               │
│  │ Task C   ││  │ │ - PnL cap │ │  │  │ - WS push  │               │
│  │ Task N   ││  │ │ - Size    │ │  │  │ - REST hist│               │
│  └──────────┘│  │ └───────────┘ │  │  └────────────┘               │
└──────────────┘  └───────────────┘  └────────────────────────────────┘
           │                                    │
┌──────────▼────────────────────────────────────▼────────────────────┐
│                      EXCHANGE LAYER                                 │
│                                                                     │
│   ┌──────────────────────────────────────────────────────────────┐  │
│   │                   Exchange Connector (Rust)                  │  │
│   │                                                              │  │
│   │   Binance Futures      Bybit Futures      OKX Futures        │  │
│   │   REST + WS Feed       REST + WS Feed     REST + WS Feed     │  │
│   └──────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
           │ market data feed (WS)
           └──────────────► Broker [market.data topic]
```

---

## 3. Deskripsi Service

### 3.1 API Gateway

**Tanggung Jawab:** Satu-satunya pintu masuk semua request eksternal ke sistem.

**Teknologi:** Rust · Axum · Tower middleware stack

**Fungsi Utama:**
- Autentikasi JWT (user login) dan API Key (bot client / 3rd party)
- Rate limiting per user dan per IP menggunakan sliding window counter di Redis
- TLS termination (semua koneksi eksternal harus HTTPS/WSS)
- Routing request ke handler yang sesuai
- WebSocket upgrade untuk koneksi UI realtime
- Publish perintah user ke `order.cmd` topic di broker
- Validasi input (ukuran order, simbol, sisi)

**Endpoint Utama:**

| Method | Path | Deskripsi |
|---|---|---|
| `POST` | `/auth/login` | Login, terima JWT |
| `POST` | `/auth/refresh` | Refresh access token |
| `GET` | `/bots` | List semua bot user |
| `POST` | `/bots` | Buat bot baru |
| `PATCH` | `/bots/:id` | Update konfigurasi bot |
| `DELETE` | `/bots/:id` | Hapus / stop bot |
| `POST` | `/bots/:id/start` | Mulai bot |
| `POST` | `/bots/:id/stop` | Hentikan bot |
| `GET` | `/bots/:id/trades` | Riwayat trade bot |
| `GET` | `/bots/:id/pnl` | PnL bot |
| `WS` | `/ws/stream` | WebSocket realtime UI |
| `GET` | `/market/symbols` | List simbol yang didukung |
| `GET` | `/health` | Health check |

**Middleware Stack (Tower):**
```
Request
  → TraceLayer (log semua request)
  → TimeoutLayer (max 30s)
  → CorsLayer
  → CompressionLayer
  → AuthLayer (JWT/APIKey verify)
  → RateLimitLayer (Redis sliding window)
  → Router (axum)
```

---

### 3.2 Custom Message Broker

**Tanggung Jawab:** Tulang punggung komunikasi antar service secara async non-blocking.

**Teknologi:** Rust · Tokio · `tokio::sync::broadcast` + custom routing layer

**Desain:**
```rust
pub struct Broker {
    topics: DashMap<TopicName, tokio::sync::broadcast::Sender<Message>>,
    config: BrokerConfig,
}

pub struct BrokerConfig {
    pub channel_capacity: usize,   // ring buffer size per topic
    pub drop_policy: DropPolicy,   // DropOldest | DropNewest | Block
    pub max_topics: usize,
}
```

**Topic yang Didefinisikan:**

| Topic | Publisher | Consumer | Payload | Kapasitas |
|---|---|---|---|---|
| `order.cmd` | API Gateway, Bot Service | Risk Service, Exchange Connector | `OrderCommand` | 10.000 |
| `market.data` | Exchange Connector | Bot Service (semua), Data Service | `MarketTick` | 100.000 |
| `bot.signal` | Bot Service | Data Service, Logger | `BotSignal` | 50.000 |
| `risk.alert` | Risk Service | Data Service, Bot Service | `RiskAlert` | 5.000 |
| `order.fill` | Exchange Connector | Bot Service, Data Service | `OrderFill` | 10.000 |
| `system.event` | Semua service | Logger, Monitor | `SystemEvent` | 1.000 |

**Backpressure Policy:**
- `order.cmd` → **Block** (tidak boleh ada order yang hilang)
- `market.data` → **DropOldest** (data lama tidak relevan)
- `risk.alert` → **Block** (alert tidak boleh hilang)
- `bot.signal` → **DropNewest** (jika consumer lambat, sinyal baru lebih penting)

---

### 3.3 Bot Service

**Tanggung Jawab:** Menjalankan logika strategi trading secara concurrent.

**Teknologi:** Rust · Tokio async tasks · serde · `ta` crate (technical indicators)

**Arsitektur Internal:**
```
BotManager
├── spawn_task(bot_config) → JoinHandle
├── stop_task(bot_id)
├── list_running() → Vec<BotStatus>
└── DashMap<BotId, BotHandle>

BotTask (per instance)
├── subscribe(market.data)
├── state: BotState { position, pnl, last_signal, cooldown }
├── strategy: Box<dyn Strategy>
├── risk_params: RiskParams
└── loop {
       tick = recv(market.data)
       signal = strategy.evaluate(tick, &state)
       if signal.is_some() {
           publish(order.cmd, signal)
       }
       update_state(tick)
   }
```

**Trait Strategy:**
```rust
#[async_trait]
pub trait Strategy: Send + Sync {
    fn name(&self) -> &str;
    async fn evaluate(
        &self,
        tick: &MarketTick,
        state: &BotState,
    ) -> Option<OrderSignal>;
    fn default_config() -> StrategyConfig;
}
```

**Strategi yang Diimplementasi:**

| Strategi | Deskripsi | Parameter Kunci |
|---|---|---|
| `GridStrategy` | Beli/jual di level harga grid yang tetap | `grid_count`, `grid_spacing_pct`, `total_capital` |
| `DcaStrategy` | Dollar Cost Averaging berkala atau saat drop | `interval_secs`, `drop_pct_trigger`, `amount_per_buy` |
| `ScalpingStrategy` | Entry/exit cepat berbasis spread dan momentum | `min_spread_bps`, `momentum_window`, `tp_pct`, `sl_pct` |
| `ArbitrageStrategy` | Manfaatkan perbedaan harga antar exchange | `symbol_a`, `exchange_a`, `symbol_b`, `exchange_b`, `min_spread_bps` |

**Bot State Machine:**
```
Created → Configured → Running → Paused → Running
                                       ↓
                               Stopped / Error
```

---

### 3.4 Risk Service

**Tanggung Jawab:** Guard layer yang memvalidasi setiap order sebelum dikirim ke exchange.

**Teknologi:** Rust · DashMap (lock-free concurrent state) · Tokio

**Rule yang Diperiksa:**

| Rule | Deskripsi | Default |
|---|---|---|
| `max_drawdown_pct` | Persentase kerugian max dari modal awal | 5% |
| `daily_loss_limit` | Batas kerugian harian dalam USDT | 100 USDT |
| `max_position_size` | Ukuran posisi maksimum | 1000 USDT |
| `max_order_frequency` | Jumlah order per menit per bot | 10 |
| `max_leverage` | Leverage maksimum yang diizinkan | 10x |
| `blacklist_symbols` | Simbol yang tidak boleh diperdagangkan | [] |
| `allowed_hours` | Jam trading yang diizinkan (UTC) | 00:00–23:59 |

**Flow Validasi:**
```
order.cmd → RiskService.validate(order, bot_state)
    ├── PASS → forward ke order.cmd.validated
    └── REJECT → publish risk.alert + return error ke bot
```

**Aksi Otomatis:**
- Drawdown > 80% dari limit → **pause bot**
- Drawdown > 100% dari limit → **stop bot + alert**
- Daily loss limit tercapai → **stop semua bot user + alert**

---

### 3.5 Data Service

**Tanggung Jawab:** Mengumpulkan, mengagregasi, dan mendistribusikan data ke UI secara realtime.

**Teknologi:** Rust · Axum · SQLx · Tokio WebSocket · TimescaleDB

**Fungsi Utama:**
- Subscribe semua topic dari broker
- Persist trade history, OHLCV, PnL snapshot ke TimescaleDB
- Push update realtime ke semua koneksi WebSocket UI yang aktif
- Menyediakan REST endpoint untuk data historis (chart, trade log, PnL chart)
- Agregasi PnL per bot dan per user

**WebSocket Push Events:**

| Event | Frekuensi | Payload |
|---|---|---|
| `price_update` | Per tick (~100ms) | `{ symbol, price, volume, timestamp }` |
| `position_update` | Saat ada perubahan | `{ bot_id, symbol, side, qty, entry_price, unrealized_pnl }` |
| `order_fill` | Saat order tereksekusi | `{ bot_id, order_id, symbol, side, qty, price, fee, timestamp }` |
| `bot_status` | Saat status berubah | `{ bot_id, status, pnl_today, drawdown_pct }` |
| `risk_alert` | Saat risk trigger | `{ bot_id, rule, value, action }` |
| `pnl_snapshot` | Setiap 1 menit | `{ user_id, total_pnl, unrealized_pnl, daily_pnl }` |

---

### 3.6 Exchange Connector

**Tanggung Jawab:** Abstraksi komunikasi dengan exchange eksternal, menggunakan **WebSocket Private Channel sebagai jalur utama penempatan order** untuk meminimalkan latensi.

**Teknologi:** Rust · reqwest (REST fallback) · tokio-tungstenite · HMAC-SHA256 signing

**Interface:**
```rust
#[async_trait]
pub trait ExchangeConnector: Send + Sync {
    // Order placement — implementasi menggunakan WSS private channel (bukan REST)
    async fn place_order(&self, order: &OrderRequest) -> Result<OrderResponse>;
    async fn cancel_order(&self, order_id: &str) -> Result<()>;

    // Query — menggunakan REST (tidak latency-critical)
    async fn get_position(&self, symbol: &str) -> Result<Position>;
    async fn get_balance(&self) -> Result<Balance>;
    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus>;

    // Streams
    async fn subscribe_market_data(&self, symbols: Vec<String>) -> Result<MarketDataStream>;

    // Lifecycle WSS trading channel
    async fn connect_trading_ws(&self) -> Result<()>;
    fn is_trading_ws_connected(&self) -> bool;
}
```

**Exchange yang Didukung:**

| Exchange | REST Base URL | WS Market Feed | WS Trading (Orders) | Auth |
|---|---|---|---|---|
| Binance Futures | `https://fapi.binance.com` | `wss://fstream.binance.com` | `wss://ws-api.binance.com:443/ws-api/v3` | HMAC-SHA256 |
| Bybit | `https://api.bybit.com` | `wss://stream.bybit.com/v5/public` | `wss://stream.bybit.com/v5/private` | HMAC-SHA256 |
| OKX | `https://www.okx.com` | `wss://ws.okx.com:8443/ws/v5/public` | `wss://ws.okx.com:8443/ws/v5/private` | HMAC-SHA256 |

**Arsitektur WSS Trading Channel:**

```
ExchangeConnector (per instance)
├── ws_market: WsMarketFeed      ← subscribe market data (read-only)
├── ws_trading: WsTradingChannel ← place/cancel order (read + write)
│     ├── connect() → auth → subscribe private topics
│     ├── send_request(req) → serialisasi + kirim frame
│     ├── pending: DashMap<RequestId, oneshot::Sender<OrderResponse>>
│     │     ↑ setiap place_order mendaftarkan sender di sini
│     └── recv_loop() → parse response → resolve pending sender
└── rest_client: reqwest::Client  ← fallback + query non-kritis
```

**Mekanisme place_order via WSS:**
```rust
async fn place_order(&self, order: &OrderRequest) -> Result<OrderResponse> {
    // 1. Buat request id unik
    let req_id = Uuid::new_v4().to_string();

    // 2. Daftarkan oneshot channel untuk menerima response
    let (tx, rx) = oneshot::channel::<OrderResponse>();
    self.ws_trading.pending.insert(req_id.clone(), tx);

    // 3. Serialize & kirim frame ke exchange via WSS (< 1ms)
    let frame = self.build_order_frame(&req_id, order);
    self.ws_trading.send(frame).await?;

    // 4. Tunggu response dari recv_loop (timeout 5s)
    match tokio::time::timeout(Duration::from_secs(5), rx).await {
        Ok(Ok(resp)) => Ok(resp),
        Ok(Err(_)) => Err(AppError::WsTradingChannelClosed),
        Err(_) => {
            self.ws_trading.pending.remove(&req_id);
            Err(AppError::OrderTimeout)
        }
    }
}
```

**Format Pesan WSS Trading per Exchange:**

*Binance Futures WebSocket API:*
```json
// Request
{ "id": "req-uuid", "method": "order.place",
  "params": { "symbol": "BTCUSDT", "side": "BUY", "type": "MARKET",
              "quantity": "0.001", "timestamp": 1700000000000,
              "signature": "<hmac>" } }
// Response
{ "id": "req-uuid", "status": 200,
  "result": { "orderId": 12345, "status": "FILLED", "price": "65000.5" } }
```

*Bybit V5 Private:*
```json
// Auth frame (kirim sekali setelah connect)
{ "reqId": "auth-1", "op": "auth",
  "args": ["<api_key>", "<expires>", "<signature>"] }
// Request
{ "reqId": "req-uuid", "op": "order.create",
  "args": [{ "symbol": "BTCUSDT", "side": "Buy", "orderType": "Market",
             "qty": "0.001", "category": "linear" }] }
// Response
{ "reqId": "req-uuid", "op": "order.create",
  "retCode": 0, "data": { "orderId": "abc123", "orderLinkId": "req-uuid" } }
```

*OKX Private:*
```json
// Auth frame
{ "op": "login", "args": [{ "apiKey": "...", "passphrase": "...",
                             "timestamp": "...", "sign": "..." }] }
// Request
{ "id": "req-uuid", "op": "order",
  "args": [{ "instId": "BTC-USDT-SWAP", "tdMode": "cross",
             "side": "buy", "ordType": "market", "sz": "1" }] }
// Response
{ "id": "req-uuid", "op": "order", "code": "0",
  "data": [{ "ordId": "xyz789", "sCode": "0" }] }
```

**Fallback ke REST:**

WSS trading channel adalah jalur utama. REST digunakan sebagai fallback jika:
- `is_trading_ws_connected() == false`
- WSS request timeout setelah 5s
- Order cancel darurat saat WS channel sedang reconnect

```rust
async fn place_order(&self, order: &OrderRequest) -> Result<OrderResponse> {
    if self.is_trading_ws_connected() {
        match self.place_order_wss(order).await {
            Ok(resp) => return Ok(resp),
            Err(e) => {
                tracing::warn!("WSS order failed, fallback to REST: {}", e);
            }
        }
    }
    self.place_order_rest(order).await  // fallback
}
```

**Reconnect Strategy:**
- WebSocket disconnect (market atau trading) → exponential backoff (1s, 2s, 4s, 8s, max 60s) dengan jitter
- Ping/pong keepalive setiap 20 detik
- Re-auth dan re-subscribe semua channel setelah reconnect
- Semua `pending` request yang belum resolved di-reject dengan `AppError::WsTradingChannelClosed` saat disconnect
- Metric: `exchange_ws_trading_disconnects_total` (counter per exchange)

---

#### WSS Trading Channel — Connectivity Management

##### Connection State Machine

```
                    spawn() / init
                         │
                         ▼
    ┌────────── Disconnected ◄──────────────────────────────────┐
    │                                                           │
    │ connect()                                           circuit open
    ▼                                                     (> 5 disconnects
 Connecting ──── TCP fail ──────────────────► Backoff     / 5 menit)
    │                                            ▲   │         │
    │ TCP OK                                     │   │ delay   │
    ▼                                            │   ▼         │
 Authenticating ── auth fail / timeout ─────────┘ Connecting  │
    │                                                          │
    │ auth OK                                                  │
    ▼                                                          │
  Ready ◄──────────────────────────────────────────────────── ┘
    │           (reconnect sukses, circuit reset)              │
    │                                                          │
    │ disconnect / ping timeout / message timeout              │
    ▼                                                          │
 Reconnecting ──► Backoff ──► Connecting ─── (max retry 5) ──►┘
    │
    │ bot behavior selama bukan Ready:
    └─► fallback ke REST (atau pause jika strategy = Scalping)
```

```rust
#[derive(Debug, Clone, PartialEq)]
pub enum WsState {
    Disconnected,
    Connecting,
    Authenticating,
    Ready,
    Reconnecting { attempt: u32, next_delay_secs: u64 },
    CircuitOpen { until: Instant },
}
```

##### Detection Layer (Multi-level)

Sebuah disconnect tidak selalu terdeteksi lewat TCP RST. Ada tiga lapisan deteksi:

| Layer | Mekanisme | Threshold | Aksi |
|---|---|---|---|
| L1 — TCP | `tokio-tungstenite` error / `None` dari stream | Immediate | Langsung ke `Reconnecting` |
| L2 — Ping timeout | Kirim `Ping` frame tiap 20s, tunggu `Pong` | 10s tanpa Pong | Forceful close → `Reconnecting` |
| L3 — Message timeout | Tidak ada frame apapun (data / ping / pong) | 30s | Kirim Ping → jika tidak ada Pong 10s → Reconnecting |
| L4 — Order timeout | `place_order` via WSS tidak dapat response | 5s | Reject order → fallback REST untuk order berikutnya |

```rust
// Contoh implementasi recv_loop dengan multi-level detection
async fn recv_loop(self: Arc<Self>) {
    let mut last_msg = Instant::now();
    let mut ping_sent_at: Option<Instant> = None;

    loop {
        let timeout = tokio::time::sleep(Duration::from_secs(5)); // cek tiap 5s
        tokio::select! {
            msg = self.ws_stream.next() => {
                match msg {
                    Some(Ok(frame)) => {
                        last_msg = Instant::now();
                        ping_sent_at = None;
                        self.handle_frame(frame).await;
                    }
                    Some(Err(e)) | None => {
                        self.transition(WsState::Reconnecting { attempt: 0, next_delay_secs: 1 });
                        return;
                    }
                }
            }
            _ = timeout => {
                let idle = last_msg.elapsed();
                if idle > Duration::from_secs(30) && ping_sent_at.is_none() {
                    // L3: kirim ping
                    self.send_ping().await;
                    ping_sent_at = Some(Instant::now());
                }
                if let Some(sent) = ping_sent_at {
                    if sent.elapsed() > Duration::from_secs(10) {
                        // L2: ping timeout
                        self.transition(WsState::Reconnecting { attempt: 0, next_delay_secs: 1 });
                        return;
                    }
                }
            }
        }
    }
}
```

##### Penanganan In-Flight Orders saat Disconnect

Ini adalah kasus paling berbahaya: **order sudah dikirim ke exchange via WSS, tapi koneksi putus sebelum ACK diterima**.

Jika order di-retry via REST tanpa pengecekan → **order duplikat** → kerugian ganda.

**Solusi: Idempotency Key (`client_order_id`)**

Setiap order wajib membawa `client_order_id` yang unik dan deterministik. Exchange akan menolak order kedua dengan `client_order_id` yang sama.

```rust
pub struct OrderRequest {
    // ...
    /// Format: "{bot_id}-{signal_timestamp_ms}"
    /// Deterministik — retry dengan ID sama = exchange deduplikasi otomatis
    pub client_order_id: String,
}

impl OrderRequest {
    pub fn new(bot_id: &BotId, signal_ts: u64, ...) -> Self {
        Self {
            client_order_id: format!("{}-{}", bot_id, signal_ts),
            // ...
        }
    }
}
```

| Exchange | Parameter | Perilaku Duplikat |
|---|---|---|
| Binance | `newClientOrderId` | Return order yang sudah ada (tidak error) |
| Bybit | `orderLinkId` | Return error `110036` (order already exists) — tangani sebagai success |
| OKX | `clOrdId` | Return error `51000` — tangani sebagai success |

**Flow in-flight recovery:**

```
1. pending[req_id] = order { client_order_id: "bot-123-1700000001000", ... }
2. Frame dikirim ke exchange
3. Disconnect terjadi (L1/L2/L3)
4. recv_loop exit → reject semua pending dengan WsTradingChannelClosed
   └── Bot menerima error → retry via REST dengan client_order_id yang SAMA
5. Exchange: jika order sudah masuk → return order existing (idempotent)
            jika order belum masuk → proses order baru
6. Tidak ada duplikat
```

##### Bot Behavior Selama WSS Tidak Ready

Bukan semua strategi boleh terus jalan saat WSS down. Tiap strategi punya konfigurasi:

```rust
pub struct StrategyConfig {
    // ...
    /// Pause bot jika WSS trading channel tidak Ready
    /// Scalping: true (latency REST terlalu tinggi)
    /// Grid, DCA: false (latensi tidak kritis, REST aman)
    pub pause_on_ws_disconnect: bool,
}
```

| Strategi | `pause_on_ws_disconnect` | Alasan |
|---|---|---|
| `ScalpingStrategy` | `true` | Profit margin kecil, REST latency ~10–30ms bisa makan seluruh profit |
| `GridStrategy` | `false` | Order tidak latency-critical, REST fallback aman |
| `DcaStrategy` | `false` | Trigger berbasis persentase, beberapa ms tidak signifikan |
| `ArbitrageStrategy` | `true` | Butuh eksekusi simultan di dua exchange, REST terlalu lambat |

Saat bot di-pause otomatis karena WSS down:
- Bot task masuk ke state `WsWaiting` (bukan `Paused` — dibedakan agar resume otomatis saat WSS kembali Ready)
- Event `bot_status { status: "ws_waiting", reason: "trading_ws_down" }` dipush ke UI
- Saat `WsTradingChannel` kembali `Ready` → bot task otomatis resume tanpa intervensi user

##### Circuit Breaker

Jika disconnect terjadi terlalu sering (exchange maintenance, IP throttle, dll), sistem berhenti mencoba reconnect WSS dan beralih penuh ke REST.

```
Kondisi circuit OPEN:
  disconnect_count dalam 5 menit terakhir > 5

Saat circuit OPEN:
  - Semua place_order → langsung ke REST (skip WSS)
  - Bot dengan pause_on_ws_disconnect=true → tetap pause
  - Alert CRITICAL dikirim ke operator
  - Tunggu 5 menit, lalu coba HALF-OPEN (satu percobaan reconnect)

HALF-OPEN → reconnect sukses:
  - Circuit CLOSED, kembali ke WSS normal
  - Bot yang pause_on_ws_disconnect=true di-resume

HALF-OPEN → reconnect gagal:
  - Circuit OPEN lagi, reset timer 5 menit
```

```rust
pub struct CircuitBreaker {
    disconnect_times: VecDeque<Instant>,   // sliding window
    window: Duration,                      // 5 menit
    threshold: usize,                      // 5 disconnects
    open_until: Option<Instant>,           // kapan bisa half-open
    open_duration: Duration,               // 5 menit
}

impl CircuitBreaker {
    pub fn record_disconnect(&mut self) -> bool {
        // Prune window lama
        let cutoff = Instant::now() - self.window;
        self.disconnect_times.retain(|t| *t > cutoff);
        self.disconnect_times.push_back(Instant::now());

        if self.disconnect_times.len() > self.threshold {
            self.open_until = Some(Instant::now() + self.open_duration);
            true // circuit opened
        } else {
            false
        }
    }

    pub fn is_open(&self) -> bool {
        self.open_until.map_or(false, |u| Instant::now() < u)
    }
}
```

##### Post-Reconnect State Reconciliation

Setelah WSS kembali `Ready`, sistem wajib melakukan rekonsiliasi sebelum menerima order baru:

```
WSS Ready
    │
    ▼
[Reconciliation Phase] — durasi target < 500ms
    │
    ├─ 1. Query open orders via REST: GET /openOrders?symbol=...
    │       └─ Bandingkan dengan pending orders di BotState
    │
    ├─ 2. Untuk setiap order di exchange yang tidak ada di BotState:
    │       └─ Update BotState (mungkin order masuk saat WS down)
    │       └─ Publish ke [order.fill] jika status FILLED
    │
    ├─ 3. Untuk setiap order di BotState sebagai "pending" tapi tidak ada di exchange:
    │       └─ Mark sebagai FAILED, notify Bot Task
    │       └─ Bot Task bisa re-generate signal jika diperlukan
    │
    ├─ 4. Query balance via REST → update Redis bot:state:{bot_id}
    │
    └─ 5. Set ws_state = Ready, resume accept order via WSS
         └─ Resume bot task yang pause_on_ws_disconnect=true
```

```rust
async fn reconcile_after_reconnect(
    &self,
    bot_state: &mut BotState,
    exchange: &dyn ExchangeConnector,
) -> Result<()> {
    // 1. Fetch open orders dari exchange via REST
    let exchange_orders = exchange.get_open_orders(&bot_state.symbol).await?;

    // 2. Selesaikan ketidakkonsistenan
    for pending in bot_state.pending_orders.values() {
        if let Some(ex_order) = exchange_orders.get(&pending.client_order_id) {
            if ex_order.status == OrderStatus::Filled {
                // Order tereksekusi saat WS down
                self.broker.publish(Topic::OrderFill, ex_order.to_fill_event()).await?;
            }
        } else {
            // Order tidak ditemukan di exchange → gagal total
            bot_state.pending_orders.remove(&pending.client_order_id);
            tracing::warn!("Order {} not found after reconnect — marking failed",
                pending.client_order_id);
        }
    }
    Ok(())
}
```

---

### 3.7 Redis Cache

**Tanggung Jawab:** Cache layer untuk data panas (hot data) dan koordinasi antar instance.

**Teknologi:** Redis 7+ · `redis-rs` · `deadpool-redis` (connection pool)

**Key Schema:**

| Key Pattern | Tipe | TTL | Isi |
|---|---|---|---|
| `session:{user_id}:{token_hash}` | String | 24h | JWT payload |
| `price:{exchange}:{symbol}` | String | 2s | Latest price JSON |
| `bot:state:{bot_id}` | Hash | No TTL | Bot runtime state |
| `bot:config:{bot_id}` | String | No TTL | Bot config JSON |
| `ratelimit:{user_id}:{window}` | String | 60s | Request count |
| `ratelimit:order:{bot_id}:{window}` | String | 60s | Order count |
| `risk:pnl_daily:{user_id}:{date}` | String | 48h | Daily PnL USDT |
| `risk:drawdown:{bot_id}` | String | No TTL | Current drawdown % |
| `market:orderbook:{symbol}` | Hash | 1s | Top 5 bid/ask |

---

### 3.8 UI Realtime

**Tanggung Jawab:** Interface pengguna untuk monitoring dan kontrol bot secara realtime.

**Teknologi:** React 18 · Vite · TypeScript · Recharts · TailwindCSS · native WebSocket

**Halaman Utama:**

| Halaman | Deskripsi |
|---|---|
| Dashboard | Overview semua bot, total PnL, equity chart |
| Bot List | List bot dengan status, PnL hari ini, posisi aktif |
| Bot Detail | Konfigurasi, trade history, sinyal, log aktifitas |
| Create Bot | Wizard pembuatan bot dengan pilihan strategi dan parameter |
| Market | Harga realtime per simbol, chart OHLCV |
| Risk Monitor | Tabel drawdown, daily loss, alert aktif |
| Settings | Profil, API key management, notifikasi |

**WebSocket Client State Machine:**
```
Disconnected
  → Connecting (initial / reconnect)
  → Connected
  → Authenticated (setelah kirim JWT)
  → Subscribed (setelah subscribe channel)
  → Disconnected (error / manual)
```

**Reconnect Logic:**
- Auto-reconnect dengan jitter backoff
- Show "Reconnecting..." banner di UI
- Re-subscribe semua channel setelah reconnect

---

## 4. Alur Data & Flow

### 4.1 Market Data Flow

```
Exchange WS Feed
    │
    ▼
ExchangeConnector.on_message(raw_tick)
    │ parse & normalize
    ▼
MarketTick { exchange, symbol, price, volume, timestamp, bid, ask }
    │
    ▼ publish
Broker [market.data]
    │
    ├──► Bot Service (semua task, filter per symbol)
    │       └── strategy.evaluate(tick)
    │
    ├──► Data Service
    │       ├── persist ke TimescaleDB (OHLCV aggregation)
    │       └── push ke UI via WebSocket
    │
    └──► Redis (update price:{exchange}:{symbol})
```

### 4.2 Order Lifecycle

```
① Bot Task → generate OrderSignal
②   publish ke [order.cmd]
③ Risk Service → consume [order.cmd]
④   validate(signal, bot_state, risk_rules)
    ├── REJECT → publish [risk.alert], return Err ke bot
    └── PASS ↓
⑤ Exchange Connector → kirim order frame via WSS Private Channel
     ├── frame dikirim sebagai WebSocket text frame (< 1ms)
     ├── pending map: req_id → oneshot::Sender<OrderResponse>
     └── jika WS tidak terkoneksi → fallback ke REST POST /order
⑥   exchange merespons langsung via WS frame yang sama:
     OrderAck { order_id, status } → resolve oneshot sender
⑦   WS feed (market / user data stream) delivers OrderFill event (async)
⑧ Exchange Connector → parse fill, publish ke [order.fill]
⑨ Bot Service → update state (position, pnl, cooldown)
⑩ Data Service → persist trade, push ke UI [order_fill event]
⑪ Redis → update bot:state:{bot_id}, risk:drawdown:{bot_id}
```

**Perbandingan Latency Path:**

| Path | Estimasi Latency | Keterangan |
|---|---|---|
| WSS order (koneksi sudah terbuka) | ~1–5ms | Frame dikirim pada koneksi yang persisten |
| REST order (HTTP keep-alive) | ~10–30ms | TCP handshake sudah selesai, tapi overhead HTTP lebih tinggi |
| REST order (cold connection) | ~50–150ms | TLS + TCP handshake dari awal |

> **Target:** End-to-end signal → exchange ACK < 10ms via WSS (kondisi jaringan baik).

### 4.3 Risk Guard Flow

```
[order.cmd] → RiskService
    │
    ├── check: order_frequency
    │     Redis INCR ratelimit:order:{bot_id}:{window}
    │     > max_order_frequency → REJECT
    │
    ├── check: max_position_size
    │     current_position + order.qty > limit → REJECT
    │
    ├── check: max_leverage
    │     order.leverage > max_leverage → REJECT
    │
    ├── check: daily_loss_limit
    │     Redis GET risk:pnl_daily:{user_id}:{date}
    │     pnl < -daily_loss_limit → REJECT (stop all bots)
    │
    ├── check: max_drawdown_pct
    │     Redis GET risk:drawdown:{bot_id}
    │     drawdown > max_drawdown_pct → REJECT (pause bot)
    │
    └── PASS → forward order ke ExchangeConnector
```

### 4.4 WSS Trading Disconnect & Recovery Flow

```
Exchange WS Trading Channel
         │ disconnect detected (L1 TCP / L2 Ping timeout / L3 Message timeout)
         ▼
WsTradingChannel → transition(Reconnecting)
         │
         ├─ A. Reject semua pending oneshot senders
         │       → setiap Bot Task yang menunggu ACK mendapat Err(WsTradingChannelClosed)
         │
         ├─ B. Circuit Breaker: record_disconnect()
         │       ├─ count ≤ threshold → lanjut reconnect flow
         │       └─ count > threshold → CircuitOpen (semua order → REST only, alert CRITICAL)
         │
         ├─ C. Bot Task: menerima Err(WsTradingChannelClosed)
         │       ├─ [GridStrategy / DcaStrategy]  pause_on_ws_disconnect=false
         │       │    └─ retry order via REST dengan client_order_id SAMA (idempotent)
         │       │         exchange deduplikasi otomatis jika order sudah masuk
         │       │
         │       └─ [ScalpingStrategy / ArbitrageStrategy]  pause_on_ws_disconnect=true
         │            └─ masuk state WsWaiting (auto-resume saat WSS Ready kembali)
         │                 push event ke UI: bot_status { status: "ws_waiting" }
         │
         └─ D. Reconnect Loop (exponential backoff + jitter)
                  attempt 1 → sleep ~1s
                  attempt 2 → sleep ~2s
                  attempt 3 → sleep ~4s
                  attempt 4 → sleep ~8s
                  attempt 5 → sleep ~16s
                  attempt 6+ → sleep ~60s
                  │
                  ▼
              TCP connect → Auth frame → tunggu Auth ACK (timeout 10s)
                  │
                  ├─ GAGAL → Backoff, attempt++
                  │
                  └─ SUKSES → Reconciliation Phase (target < 500ms):
                                │
                                ├─ 1. GET /openOrders via REST
                                │       bandingkan dengan BotState.pending_orders
                                │
                                ├─ 2. Order ada di exchange, tidak ada di BotState
                                │       → update BotState, publish [order.fill] jika FILLED
                                │
                                ├─ 3. Order ada di BotState "pending", tidak ada di exchange
                                │       → mark FAILED, notify Bot Task (bot bisa re-signal)
                                │
                                ├─ 4. Query balance via REST → update Redis bot:state:{bot_id}
                                │
                                └─ 5. Set state = Ready
                                        → Resume bot yang WsWaiting
                                        → push event: bot_status { status: "running" } ke UI
                                        → Circuit Breaker: reset jika half-open sukses
```

---

### 4.5 UI Realtime Flow

```
Client Browser
    │ WSS /ws/stream + Bearer JWT
    ▼
API Gateway
    │ upgrade to WebSocket
    │ verify JWT
    ▼
Data Service WebSocket Handler
    │ subscribe ke broker topic (market.data, bot.signal, order.fill, risk.alert)
    │ filter by user_id
    ▼
Push events ke client:
    ├── price_update (setiap tick simbol yang diwatch)
    ├── position_update (saat posisi berubah)
    ├── order_fill (saat order dieksekusi)
    ├── bot_status (saat state bot berubah, termasuk "ws_waiting" saat WSS down)
    └── risk_alert (saat risk trigger)
```

---

## 5. Skema Database

**Database:** PostgreSQL 16 + ekstensi TimescaleDB

### Tabel Utama

```sql
-- Users
CREATE TABLE users (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email       TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_active   BOOLEAN NOT NULL DEFAULT TRUE
);

-- Exchange API Keys (terenkripsi AES-256)
CREATE TABLE exchange_keys (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    exchange    TEXT NOT NULL,               -- 'binance' | 'bybit' | 'okx'
    label       TEXT NOT NULL,
    api_key_enc TEXT NOT NULL,               -- AES-256 encrypted
    api_secret_enc TEXT NOT NULL,            -- AES-256 encrypted
    is_testnet  BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(user_id, exchange, label)
);

-- Bot Configurations
CREATE TABLE bots (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    exchange_key_id UUID NOT NULL REFERENCES exchange_keys(id),
    name            TEXT NOT NULL,
    exchange        TEXT NOT NULL,
    symbol          TEXT NOT NULL,
    strategy        TEXT NOT NULL,           -- 'grid' | 'dca' | 'scalping' | 'arbitrage'
    config          JSONB NOT NULL,          -- strategy-specific params
    risk_config     JSONB NOT NULL,          -- risk rule overrides
    status          TEXT NOT NULL DEFAULT 'stopped',  -- created|running|paused|stopped|error
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Trade History (TimescaleDB hypertable)
CREATE TABLE trades (
    id          UUID NOT NULL DEFAULT gen_random_uuid(),
    bot_id      UUID NOT NULL REFERENCES bots(id),
    user_id     UUID NOT NULL REFERENCES users(id),
    exchange    TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    order_id    TEXT NOT NULL,
    side        TEXT NOT NULL,               -- 'buy' | 'sell'
    qty         NUMERIC(20, 8) NOT NULL,
    price       NUMERIC(20, 8) NOT NULL,
    fee         NUMERIC(20, 8) NOT NULL DEFAULT 0,
    fee_asset   TEXT NOT NULL DEFAULT 'USDT',
    realized_pnl NUMERIC(20, 8),
    strategy    TEXT NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id, executed_at)
);
SELECT create_hypertable('trades', 'executed_at');

-- PnL Snapshots (TimescaleDB hypertable)
CREATE TABLE pnl_snapshots (
    bot_id          UUID NOT NULL REFERENCES bots(id),
    user_id         UUID NOT NULL REFERENCES users(id),
    equity          NUMERIC(20, 8) NOT NULL,
    unrealized_pnl  NUMERIC(20, 8) NOT NULL DEFAULT 0,
    realized_pnl    NUMERIC(20, 8) NOT NULL DEFAULT 0,
    drawdown_pct    NUMERIC(10, 4) NOT NULL DEFAULT 0,
    snapshot_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (bot_id, snapshot_at)
);
SELECT create_hypertable('pnl_snapshots', 'snapshot_at');

-- OHLCV Candles (TimescaleDB hypertable)
CREATE TABLE candles (
    exchange    TEXT NOT NULL,
    symbol      TEXT NOT NULL,
    interval    TEXT NOT NULL,               -- '1m' | '5m' | '1h' | '1d'
    open_time   TIMESTAMPTZ NOT NULL,
    open        NUMERIC(20, 8) NOT NULL,
    high        NUMERIC(20, 8) NOT NULL,
    low         NUMERIC(20, 8) NOT NULL,
    close       NUMERIC(20, 8) NOT NULL,
    volume      NUMERIC(30, 8) NOT NULL,
    PRIMARY KEY (exchange, symbol, interval, open_time)
);
SELECT create_hypertable('candles', 'open_time',
    partitioning_column => 'symbol',
    number_partitions => 4);

-- Risk Events Log
CREATE TABLE risk_events (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bot_id      UUID NOT NULL REFERENCES bots(id),
    user_id     UUID NOT NULL REFERENCES users(id),
    rule        TEXT NOT NULL,
    value       NUMERIC,
    threshold   NUMERIC,
    action      TEXT NOT NULL,              -- 'reject' | 'pause_bot' | 'stop_bot'
    detail      JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Audit Log
CREATE TABLE audit_log (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID,
    action      TEXT NOT NULL,
    resource    TEXT,
    resource_id UUID,
    ip_address  INET,
    user_agent  TEXT,
    detail      JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### Tabel Admin, Invoice & Payment (v1.3.0)

```sql
-- Admin Users (superadmin / operator platform)
CREATE TABLE admin_users (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username        TEXT NOT NULL UNIQUE,
    email           TEXT NOT NULL UNIQUE,
    password_hash   TEXT NOT NULL,
    role            TEXT NOT NULL DEFAULT 'operator', -- 'superadmin' | 'operator' | 'finance'
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    last_login_at   TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- System Settings — Blockchain & Payment Configuration
-- Setiap row adalah satu key-value setting yang bisa diubah oleh admin
CREATE TABLE system_settings (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL,
    description TEXT,
    updated_by  UUID REFERENCES admin_users(id),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed data awal untuk system_settings (diisi via migration):
-- Contoh key yang harus ada:
--   eth_mainnet_rpc_url, eth_testnet_rpc_url
--   bsc_mainnet_rpc_url, bsc_testnet_rpc_url
--   trx_mainnet_rpc_url, trx_testnet_rpc_url
--   eth_mainnet_usdt_address, eth_testnet_usdt_address
--   bsc_mainnet_usdt_address, bsc_testnet_usdt_address
--   trx_mainnet_usdt_address, trx_testnet_usdt_address
--   payment_confirmations_mainnet (default: 12)
--   payment_confirmations_testnet (default: 1)
--   payment_scan_blocks (default: 3000)
--   payment_poll_interval_secs (default: 15)
--   blockchain_mode  -- 'mainnet' | 'testnet'

-- Invoice Types — definisi jenis tagihan
CREATE TABLE invoice_types (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code        TEXT NOT NULL UNIQUE,        -- 'SUBSCRIPTION' | 'BOT_USAGE' | 'API_ACCESS' | 'TOP_UP' | 'PENALTY'
    name        TEXT NOT NULL,               -- nama tampilan
    description TEXT,
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Invoices — setiap invoice memiliki derived wallet unik
CREATE TABLE invoices (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_number      TEXT NOT NULL UNIQUE,           -- format: INV-{YYYYMM}-{seq} e.g. INV-202401-00001
    user_id             UUID NOT NULL REFERENCES users(id),
    invoice_type_id     UUID NOT NULL REFERENCES invoice_types(id),
    chain               TEXT NOT NULL,                  -- 'eth' | 'bsc' | 'trx'
    network             TEXT NOT NULL,                  -- 'mainnet' | 'testnet'
    amount_usdt         NUMERIC(20, 6) NOT NULL,        -- jumlah yang harus dibayar dalam USDT
    wallet_index        BIGINT NOT NULL UNIQUE,          -- derived index — satu wallet = satu invoice
    wallet_address      TEXT NOT NULL,                  -- address hasil derivasi dari wallet_index
    status              TEXT NOT NULL DEFAULT 'pending', -- 'pending' | 'paid' | 'expired' | 'cancelled' | 'underpaid'
    description         TEXT,
    due_at              TIMESTAMPTZ NOT NULL,            -- batas waktu pembayaran
    paid_at             TIMESTAMPTZ,
    expired_at          TIMESTAMPTZ,
    metadata            JSONB,                           -- data tambahan (misalnya: plan yang dibeli, bot_id, dll)
    created_by_admin    UUID REFERENCES admin_users(id), -- jika dibuat oleh admin
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Wallet Index Counter — auto-increment untuk wallet derivation index
-- Digunakan untuk memastikan wallet_index tidak pernah bertabrakan
CREATE SEQUENCE invoice_wallet_index_seq START 1 INCREMENT 1;

-- Payments — record transaksi pembayaran yang ditemukan oleh Payment Monitor
CREATE TABLE payments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_id          UUID NOT NULL REFERENCES invoices(id),
    chain               TEXT NOT NULL,                  -- 'eth' | 'bsc' | 'trx'
    network             TEXT NOT NULL,                  -- 'mainnet' | 'testnet'
    tx_hash             TEXT NOT NULL,
    block_number        BIGINT NOT NULL,                -- block tempat TX ditemukan
    block_hash          TEXT,
    from_address        TEXT NOT NULL,                  -- sender address
    to_address          TEXT NOT NULL,                  -- wallet invoice (destination)
    token_address       TEXT NOT NULL,                  -- USDT contract address
    amount_raw          TEXT NOT NULL,                  -- raw amount (sebelum decimal normalisasi)
    amount_usdt         NUMERIC(20, 6) NOT NULL,        -- jumlah USDT setelah normalisasi
    confirmations       INT NOT NULL DEFAULT 0,
    required_confirmations INT NOT NULL,                -- 1 (testnet) atau 12 (mainnet) dari system_settings
    status              TEXT NOT NULL DEFAULT 'confirming', -- 'confirming' | 'confirmed' | 'failed'
    detected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at        TIMESTAMPTZ,
    UNIQUE(chain, tx_hash)                              -- cegah duplikat TX
);

-- Payment Scan Checkpoints — tracking block terakhir yang sudah di-scan per chain
CREATE TABLE payment_scan_checkpoints (
    chain           TEXT PRIMARY KEY,           -- 'eth_mainnet' | 'eth_testnet' | 'bsc_mainnet' | 'bsc_testnet' | 'trx_mainnet' | 'trx_testnet'
    last_block      BIGINT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### Indeks Performa

```sql
-- Existing indexes
CREATE INDEX idx_trades_bot_id_executed_at ON trades (bot_id, executed_at DESC);
CREATE INDEX idx_trades_user_id_executed_at ON trades (user_id, executed_at DESC);
CREATE INDEX idx_pnl_snapshots_bot_id_at ON pnl_snapshots (bot_id, snapshot_at DESC);
CREATE INDEX idx_bots_user_id_status ON bots (user_id, status);
CREATE INDEX idx_risk_events_bot_id ON risk_events (bot_id, occurred_at DESC);

-- Invoice & Payment indexes (v1.3.0)
CREATE INDEX idx_invoices_user_id_status ON invoices (user_id, status);
CREATE INDEX idx_invoices_status_due ON invoices (status, due_at) WHERE status = 'pending';
CREATE INDEX idx_invoices_wallet_address ON invoices (wallet_address);
CREATE INDEX idx_invoices_chain_status ON invoices (chain, network, status);
CREATE INDEX idx_payments_invoice_id ON payments (invoice_id);
CREATE INDEX idx_payments_chain_status ON payments (chain, status) WHERE status = 'confirming';
CREATE INDEX idx_payments_tx_hash ON payments (chain, tx_hash);
```

---

## 6. Protokol Komunikasi

### 6.1 Topic Message Broker

**Format Pesan (Envelope):**
```json
{
  "id": "uuid-v4",
  "topic": "order.cmd",
  "source": "bot-service",
  "timestamp": 1700000000000,
  "payload": { ... }
}
```

**Payload `order.cmd`:**
```json
{
  "bot_id": "uuid",
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "side": "buy",
  "order_type": "market",
  "qty": 0.001,
  "price": null,
  "leverage": 5,
  "reduce_only": false,
  "client_order_id": "bot-uuid-ts"
}
```

**Payload `market.data`:**
```json
{
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "price": 65000.50,
  "bid": 65000.10,
  "ask": 65000.90,
  "volume_24h": 12345.67,
  "timestamp": 1700000000000
}
```

**Payload `risk.alert`:**
```json
{
  "bot_id": "uuid",
  "user_id": "uuid",
  "rule": "max_drawdown_pct",
  "current_value": 5.2,
  "threshold": 5.0,
  "action": "pause_bot",
  "message": "Drawdown 5.2% melebihi batas 5.0%"
}
```

### 6.2 WebSocket API (UI)

**Koneksi:** `wss://api.yourdomain.com/ws/stream`

**Auth Message (kirim setelah connect):**
```json
{
  "type": "auth",
  "token": "Bearer eyJ..."
}
```

**Subscribe:**
```json
{
  "type": "subscribe",
  "channels": ["price.BTCUSDT", "bot.abc123", "portfolio"]
}
```

**Server Push Events:**
```json
// Price update
{ "type": "price_update", "symbol": "BTCUSDT", "price": 65000.5, "ts": 1700000000000 }

// Order fill
{ "type": "order_fill", "bot_id": "uuid", "symbol": "BTCUSDT",
  "side": "buy", "qty": 0.001, "price": 65000.5, "pnl": null, "ts": 1700000000000 }

// Bot status
{ "type": "bot_status", "bot_id": "uuid", "status": "running",
  "pnl_today": 12.5, "drawdown_pct": 1.2 }

// Risk alert
{ "type": "risk_alert", "bot_id": "uuid", "rule": "daily_loss_limit",
  "action": "stop_bot", "message": "..." }
```

### 6.3 REST API Gateway

**Base URL:** `https://api.yourdomain.com/v1`

**Headers:**
```
Authorization: Bearer <jwt_token>
Content-Type: application/json
X-API-Version: 1
```

**Standard Response:**
```json
{
  "success": true,
  "data": { ... },
  "meta": { "request_id": "uuid", "timestamp": 1700000000000 }
}
```

**Error Response:**
```json
{
  "success": false,
  "error": {
    "code": "VALIDATION_ERROR",
    "message": "qty harus lebih besar dari 0",
    "field": "qty"
  },
  "meta": { "request_id": "uuid", "timestamp": 1700000000000 }
}
```

---

## 7. Strategi Bot

### Grid Strategy

**Konsep:** Buat grid level harga. Beli saat harga turun ke level, jual saat naik ke level berikutnya.

**Parameter:**
```json
{
  "strategy": "grid",
  "config": {
    "upper_price": 70000,
    "lower_price": 60000,
    "grid_count": 10,
    "total_capital_usdt": 1000,
    "symbol": "BTCUSDT"
  }
}
```

**Perhitungan:**
- `grid_spacing = (upper - lower) / grid_count` = 1000 USDT
- `qty_per_grid = total_capital / grid_count / avg_price`
- Level: 60000, 61000, 62000, ..., 70000

### DCA Strategy

**Konsep:** Beli secara berkala atau saat harga turun sejumlah persentase.

**Parameter:**
```json
{
  "strategy": "dca",
  "config": {
    "symbol": "BTCUSDT",
    "trigger": "price_drop",
    "drop_pct_trigger": 2.0,
    "amount_per_buy_usdt": 50,
    "max_orders": 10,
    "take_profit_pct": 3.0
  }
}
```

### Scalping Strategy

**Konsep:** Entry dan exit cepat, profit dari spread kecil dengan volume tinggi.

**Parameter:**
```json
{
  "strategy": "scalping",
  "config": {
    "symbol": "BTCUSDT",
    "min_spread_bps": 5,
    "momentum_window_secs": 30,
    "qty_usdt": 100,
    "take_profit_pct": 0.3,
    "stop_loss_pct": 0.15,
    "max_hold_secs": 300
  }
}
```

### Arbitrage Strategy

**Konsep:** Manfaatkan perbedaan harga simbol yang sama di dua exchange.

**Parameter:**
```json
{
  "strategy": "arbitrage",
  "config": {
    "symbol": "BTCUSDT",
    "exchange_a": "binance",
    "exchange_b": "bybit",
    "min_spread_bps": 10,
    "qty_usdt": 500,
    "max_execution_ms": 200
  }
}
```

---

## 8. Struktur Direktori

```
trading-platform/
│
├── Cargo.toml                    # Workspace Cargo.toml
├── Cargo.lock
├── docker-compose.yml
├── docker-compose.prod.yml
├── .env.example
├── Makefile
│
├── shared/                       # Shared types & utilities
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── types/
│       │   ├── order.rs          # OrderRequest, OrderResponse, OrderFill
│       │   ├── market.rs         # MarketTick, OHLCV, OrderBook
│       │   ├── bot.rs            # BotConfig, BotState, BotStatus
│       │   ├── risk.rs           # RiskConfig, RiskAlert
│       │   ├── user.rs           # User, Claims
│       │   ├── invoice.rs        # Invoice, InvoiceType, InvoiceStatus  [v1.3.0]
│       │   └── payment.rs        # Payment, Chain, PaymentStatus        [v1.3.0]
│       ├── error.rs              # Unified AppError
│       └── utils/
│           ├── crypto.rs         # AES-256 encrypt/decrypt
│           ├── time.rs           # Timestamp helpers
│           └── hd_wallet.rs      # HD wallet derivation (BIP32/BIP44)  [v1.3.0]
│
├── broker/                       # Custom Message Broker
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs
│       ├── broker.rs
│       ├── topic.rs              # Tambah topic: payment.event           [v1.3.0]
│       └── config.rs
│
├── api-gateway/                  # API Gateway service
│   ├── Cargo.toml
│   └── src/
│       ├── main.rs
│       ├── router.rs
│       ├── middleware/
│       │   ├── auth.rs
│       │   ├── admin_auth.rs     # Admin JWT middleware                  [v1.3.0]
│       │   ├── rate_limit.rs
│       │   └── tracing.rs
│       └── handlers/
│           ├── auth.rs
│           ├── bot.rs
│           ├── market.rs
│           ├── invoice.rs        # User invoice endpoints                [v1.3.0]
│           └── websocket.rs
│
├── admin-service/                # Admin Panel Service                   [v1.3.0]
│   ├── Cargo.toml
│   └── src/
│       ├── main.rs
│       ├── router.rs
│       ├── middleware/
│       │   └── admin_auth.rs    # Admin JWT (role-based)
│       └── handlers/
│           ├── auth.rs          # Admin login/logout
│           ├── users.rs         # Manage platform users
│           ├── bots.rs          # View/force-stop all bots
│           ├── invoices.rs      # Create/cancel/view invoices
│           └── settings.rs      # System settings CRUD
│
├── payment-service/              # Invoice & Payment Service             [v1.3.0]
│   ├── Cargo.toml
│   └── src/
│       ├── main.rs
│       ├── invoice.rs           # Invoice CRUD, wallet derivation
│       ├── wallet_derive.rs     # BIP32/BIP44 derivation per chain
│       └── handlers/
│           └── invoice.rs       # REST: create, get, list invoice
│
├── payment-monitor/              # Payment Monitor — Block Scanner       [v1.3.0]
│   ├── Cargo.toml
│   └── src/
│       ├── main.rs
│       ├── monitor.rs           # Main polling loop (15s interval)
│       ├── scanner/
│       │   ├── mod.rs           # BlockScanner trait
│       │   ├── evm.rs           # ETH / BSC scanner (eth_getLogs)
│       │   └── tron.rs          # TRX scanner (TronGrid / Tron RPC)
│       ├── confirmer.rs         # Check confirmation count per TX
│       ├── settler.rs           # Settle invoice setelah confirmed
│       └── config.rs            # Baca system_settings dari DB
│
├── bot-service/                  # Bot Service
│   └── ...                       # (tidak berubah)
│
├── risk-service/                 # Risk Guard Service
│   └── ...                       # (tidak berubah)
│
├── data-service/                 # Data Aggregation & Push Service
│   └── ...                       # (tidak berubah)
│
├── exchange-connector/           # Exchange abstraction
│   └── ...                       # (tidak berubah)
│
├── ui/                           # React Frontend
│   ├── package.json
│   ├── vite.config.ts
│   ├── tsconfig.json
│   └── src/
│       ├── main.tsx
│       ├── App.tsx
│       ├── api/
│       │   ├── client.ts
│       │   └── endpoints.ts
│       ├── ws/
│       │   ├── client.ts
│       │   └── hooks.ts
│       ├── store/
│       │   ├── bots.ts
│       │   ├── market.ts
│       │   ├── portfolio.ts
│       │   └── invoice.ts        # Invoice & payment state              [v1.3.0]
│       ├── pages/
│       │   ├── Dashboard.tsx
│       │   ├── BotList.tsx
│       │   ├── BotDetail.tsx
│       │   ├── CreateBot.tsx
│       │   ├── Market.tsx
│       │   ├── RiskMonitor.tsx
│       │   ├── Settings.tsx
│       │   └── Invoice.tsx       # Invoice list + payment page          [v1.3.0]
│       └── components/
│           ├── PriceChart.tsx
│           ├── BotCard.tsx
│           ├── TradeTable.tsx
│           ├── PnLChart.tsx
│           ├── RiskAlert.tsx
│           └── InvoiceCard.tsx   # Invoice + payment status component   [v1.3.0]
│
├── admin-ui/                     # Admin Panel Frontend (terpisah)       [v1.3.0]
│   ├── package.json
│   ├── vite.config.ts
│   └── src/
│       ├── main.tsx
│       ├── pages/
│       │   ├── AdminDashboard.tsx
│       │   ├── ManageUsers.tsx
│       │   ├── ManageBots.tsx
│       │   ├── ManageInvoices.tsx
│       │   ├── PaymentMonitor.tsx
│       │   └── SystemSettings.tsx
│       └── components/
│           ├── UserTable.tsx
│           ├── BotTable.tsx
│           ├── InvoiceTable.tsx
│           └── SettingsForm.tsx
│
├── migrations/                   # SQL migrations (sqlx)
│   ├── 001_initial_schema.sql
│   ├── 002_add_hypertables.sql
│   ├── 003_add_indexes.sql
│   └── 004_admin_invoice_payment.sql  # v1.3.0: admin, invoice, payment tables
│
├── scripts/
│   ├── seed_dev.sql
│   ├── seed_invoice_types.sql    # Seed data InvoiceType               [v1.3.0]
│   ├── seed_system_settings.sql  # Seed data SystemSettings default    [v1.3.0]
│   └── backtest_import.py
│
└── docs/
    ├── BLUEPRINT.md
    ├── API.md
    ├── ADMIN_API.md              # Admin API documentation              [v1.3.0]
    └── RUNBOOK.md
```

---

## 9. Konfigurasi & Environment

### `.env` Structure

```bash
# Database
DATABASE_URL=postgresql://postgres:password@localhost:5432/trading_platform
DATABASE_MAX_CONNECTIONS=20

# Redis
REDIS_URL=redis://localhost:6379
REDIS_POOL_SIZE=10

# Auth
JWT_SECRET=change_this_to_a_long_random_secret_min_32_chars
JWT_EXPIRY_SECS=86400
API_KEY_ENCRYPTION_KEY=32_byte_hex_key_for_aes256

# Admin Auth (terpisah dari JWT user biasa)
ADMIN_JWT_SECRET=different_long_secret_for_admin_panel_min_32_chars
ADMIN_JWT_EXPIRY_SECS=28800

# Server
API_GATEWAY_PORT=8080
DATA_SERVICE_PORT=8081
BOT_SERVICE_PORT=8082
RISK_SERVICE_PORT=8083
ADMIN_SERVICE_PORT=8084
PAYMENT_SERVICE_PORT=8085
PAYMENT_MONITOR_PORT=8086

# Message Broker
BROKER_CHANNEL_CAPACITY=100000
BROKER_DROP_POLICY=drop_oldest

# Logging
RUST_LOG=info,trading_platform=debug
LOG_FORMAT=json

# Exchange (contoh, per-user disimpan terenkripsi di DB)
BINANCE_TESTNET=true
BYBIT_TESTNET=true

# Risk Defaults
DEFAULT_MAX_DRAWDOWN_PCT=5.0
DEFAULT_DAILY_LOSS_LIMIT_USDT=100.0
DEFAULT_MAX_POSITION_USDT=1000.0
DEFAULT_MAX_ORDER_FREQUENCY=10

# Monitoring
PROMETHEUS_PORT=9090
JAEGER_ENDPOINT=http://localhost:14268/api/traces

# ── Blockchain & Payment (v1.3.0) ─────────────────────────────────────────────

# Mode jaringan: mainnet | testnet
# Digunakan sebagai default; bisa di-override per-invoice atau dari system_settings
BLOCKCHAIN_MODE=testnet

# HD Wallet Master Seed (BIP39 mnemonic — RAHASIA, jangan pernah commit ke repo)
# Digunakan untuk menderivasikan wallet per invoice
HD_WALLET_MNEMONIC=your twelve word bip39 mnemonic phrase goes here keep safe

# ETH (Ethereum)
ETH_MAINNET_RPC_URL=https://mainnet.infura.io/v3/YOUR_PROJECT_ID
ETH_TESTNET_RPC_URL=https://sepolia.infura.io/v3/YOUR_PROJECT_ID
ETH_MAINNET_USDT_ADDRESS=0xdAC17F958D2ee523a2206206994597C13D831ec7
ETH_TESTNET_USDT_ADDRESS=0x7169D38820dfd117C3FA1f22a697dBA58d90BA06

# BSC (Binance Smart Chain)
BSC_MAINNET_RPC_URL=https://bsc-dataseed1.binance.org/
BSC_TESTNET_RPC_URL=https://data-seed-prebsc-1-s1.binance.org:8545/
BSC_MAINNET_USDT_ADDRESS=0x55d398326f99059fF775485246999027B3197955
BSC_TESTNET_USDT_ADDRESS=0x337610d27c682E347C9cD60BD4b3b107C9d34dDd

# TRX (Tron)
TRX_MAINNET_RPC_URL=https://api.trongrid.io
TRX_TESTNET_RPC_URL=https://api.nileex.io
TRX_MAINNET_USDT_ADDRESS=TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t
TRX_TESTNET_USDT_ADDRESS=TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf

# Payment Monitor
PAYMENT_POLL_INTERVAL_SECS=15         # cek pending invoice setiap N detik
PAYMENT_SCAN_BLOCKS=3000              # scan N blok ke belakang dari block height
PAYMENT_CONFIRMATIONS_MAINNET=12      # konfirmasi yang dibutuhkan di mainnet
PAYMENT_CONFIRMATIONS_TESTNET=1       # konfirmasi yang dibutuhkan di testnet

# Invoice
INVOICE_DEFAULT_EXPIRY_HOURS=24       # invoice expired setelah N jam jika tidak dibayar
```

> **Catatan Keamanan:** `HD_WALLET_MNEMONIC` adalah kunci master platform. Gunakan secret manager (Vault, AWS Secrets Manager) di production — jangan pernah hardcode di `.env` production.

---

## 10. Deployment

### Docker Compose (Development)

```yaml
version: '3.9'
services:
  postgres:
    image: timescale/timescaledb:latest-pg16
    environment:
      POSTGRES_DB: trading_platform
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: password
    ports: ["5432:5432"]
    volumes: [postgres_data:/var/lib/postgresql/data]

  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]
    command: redis-server --appendonly yes
    volumes: [redis_data:/data]

  api-gateway:
    build: { context: ., dockerfile: api-gateway/Dockerfile }
    ports: ["8080:8080"]
    env_file: .env
    depends_on: [postgres, redis, broker]

  bot-service:
    build: { context: ., dockerfile: bot-service/Dockerfile }
    env_file: .env
    depends_on: [postgres, redis]

  data-service:
    build: { context: ., dockerfile: data-service/Dockerfile }
    ports: ["8081:8081"]
    env_file: .env
    depends_on: [postgres, redis]

  risk-service:
    build: { context: ., dockerfile: risk-service/Dockerfile }
    env_file: .env
    depends_on: [redis]

  ui:
    build: { context: ./ui }
    ports: ["3000:3000"]
    depends_on: [api-gateway, data-service]

  prometheus:
    image: prom/prometheus
    ports: ["9090:9090"]
    volumes: [./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml]

  grafana:
    image: grafana/grafana
    ports: ["3001:3000"]
    depends_on: [prometheus]

volumes:
  postgres_data:
  redis_data:
```

### Dockerfile (Rust service, contoh)

```dockerfile
FROM rust:1.79-slim AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY shared ./shared
COPY broker ./broker
COPY api-gateway ./api-gateway
RUN cargo build --release --bin api-gateway

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/api-gateway /usr/local/bin/
EXPOSE 8080
CMD ["api-gateway"]
```

---

## 11. Monitoring & Observability

### Metrics (Prometheus)

| Metric | Tipe | Label | Deskripsi |
|---|---|---|---|
| `orders_total` | Counter | exchange, symbol, side, status | Total order |
| `order_latency_ms` | Histogram | exchange, path (wss\|rest) | Waktu dari signal → exchange ACK, dibedakan per path |
| `order_wss_latency_ms` | Histogram | exchange | Latency khusus jalur WSS (target p99 < 10ms) |
| `order_rest_fallback_total` | Counter | exchange | Jumlah order yang jatuh ke REST karena WSS tidak tersedia |
| `bot_tasks_active` | Gauge | strategy | Jumlah bot task berjalan |
| `broker_messages_total` | Counter | topic | Total pesan per topic |
| `broker_queue_depth` | Gauge | topic | Kedalaman antrian broker |
| `risk_rejections_total` | Counter | rule | Order ditolak per rule |
| `ws_connections_active` | Gauge | — | Koneksi WebSocket UI aktif |
| `exchange_ws_disconnects_total` | Counter | exchange, channel (market\|trading) | Jumlah disconnect WS per channel |
| `pnl_total_usdt` | Gauge | user_id | Total PnL per user |

### Logging

Format: **JSON structured log** (kompatibel dengan ELK / Loki)

```json
{
  "timestamp": "2024-01-01T00:00:00.000Z",
  "level": "INFO",
  "service": "bot-service",
  "bot_id": "uuid",
  "message": "Order signal generated",
  "symbol": "BTCUSDT",
  "side": "buy",
  "price": 65000.5,
  "trace_id": "uuid"
}
```

### Alerting Rules (Grafana)

| Kondisi | Severity | Aksi |
|---|---|---|
| `order_latency_ms{path="wss"} p99 > 50ms` | WARNING | Notifikasi |
| `order_latency_ms{path="wss"} p99 > 200ms` | CRITICAL | PagerDuty |
| `order_latency_ms{path="rest"} p99 > 500ms` | WARNING | Notifikasi |
| `order_rest_fallback_total rate > 10/min` | WARNING | Notifikasi (WSS trading channel mungkin bermasalah) |
| `exchange_ws_disconnects_total{channel="trading"} > 3 / 5min` | CRITICAL | PagerDuty |
| `exchange_ws_disconnects_total{channel="market"} > 5 / 5min` | WARNING | Notifikasi |
| `broker_queue_depth{topic="order.cmd"} > 1000` | CRITICAL | Notifikasi |
| `bot_tasks_active == 0` (bila seharusnya ada bot) | CRITICAL | PagerDuty |
| `risk_rejections_total rate > 50/min` | WARNING | Notifikasi |

---

## 12. Fase Pekerjaan & Checklist

### 📋 Fase 0 — Persiapan & Setup (Estimasi: 1 minggu)

**Infrastruktur Awal**
- [x] Buat repository Git dengan struktur monorepo Cargo workspace
- [x] Setup `Cargo.toml` workspace dengan semua member crate
- [x] Buat `shared` crate: definisikan semua type (`OrderRequest`, `MarketTick`, `BotConfig`, dll.)
- [x] Setup `docker-compose.yml` untuk PostgreSQL + TimescaleDB, Redis
- [ ] Jalankan migrations awal (semua tabel + hypertable)
- [x] Setup `.env.example` dan dokumentasi konfigurasi
- [x] Setup CI pipeline (GitHub Actions): `cargo check`, `cargo test`, `cargo clippy`
- [x] Setup formatter: `rustfmt.toml`, pre-commit hooks
- [x] Buat `Makefile` untuk shortcut perintah umum (build, test, migrate, dev)
- [x] Setup logging library: `tracing` + `tracing-subscriber` (JSON format)

**Standar Kode**
- [x] Definisikan error type terpusat di `shared::error`
- [x] Pilih dan dokumentasikan conventions (naming, module structure)
- [x] Setup `clippy.toml` dengan rules yang disepakati

---

### 📋 Fase 1 — Core Infrastructure (Estimasi: 2 minggu)

**Custom Message Broker**
- [x] Implementasi `Broker` struct dengan `DashMap<TopicName, broadcast::Sender>`
- [x] Definisikan semua `TopicName` enum
- [x] Implementasi `publish(topic, message)` dengan error handling
- [x] Implementasi `subscribe(topic)` → return `broadcast::Receiver`
- [x] Implementasi backpressure policy per topic (drop oldest/newest/block)
- [x] Unit test: publish-subscribe basic flow
- [x] Unit test: backpressure behavior saat consumer lambat
- [x] Benchmark: throughput pesan per detik per topic
- [x] Integrasi metric: `broker_messages_total`, `broker_queue_depth`

**Redis Client**
- [x] Setup `deadpool-redis` connection pool
- [x] Buat abstraksi layer `RedisStore` untuk key-value operations
- [x] Implementasi semua key schema (session, price, bot state, rate limit, risk)
- [x] Unit test: set/get/delete/ttl operations
- [x] Test reconnect behavior saat Redis restart

**Database Layer**
- [x] Setup `sqlx` dengan compile-time query checking
- [x] Jalankan semua migrations di environment dev
- [x] Buat repository pattern untuk setiap tabel utama
- [x] Unit test: CRUD operations semua repository
- [x] Test TimescaleDB hypertable insert + query performa

---

### 📋 Fase 2 — API Gateway (Estimasi: 2 minggu)

**Server Setup**
- [x] Setup Axum server dengan Tower middleware stack
- [x] Implementasi `TraceLayer`, `TimeoutLayer`, `CorsLayer`, `CompressionLayer`
- [x] Setup graceful shutdown (handle SIGTERM)
- [x] Health check endpoint `GET /health`

**Autentikasi**
- [x] Implementasi `POST /auth/login` → validasi email/password, return JWT
- [x] Implementasi `POST /auth/refresh` → validasi refresh token, return new JWT
- [x] Implementasi `POST /auth/logout` → invalidate session di Redis
- [x] Implementasi JWT middleware: extract & verify claims dari header
- [ ] Implementasi API Key middleware untuk 3rd party client
- [ ] Unit test: valid JWT, expired JWT, invalid signature
- [x] Test: rate limit per user endpoint auth

**Bot Management Endpoints**
- [x] `GET /bots` — list bot milik user (dari DB)
- [x] `POST /bots` — validasi payload, simpan ke DB, publish ke bot-service
- [ ] `GET /bots/:id` — detail bot + status runtime (dari Redis)
- [x] `PATCH /bots/:id` — update config (hanya saat bot stopped)
- [ ] `DELETE /bots/:id` — stop bot + hapus dari DB
- [x] `POST /bots/:id/start` — kirim start command ke bot-service
- [x] `POST /bots/:id/stop` — kirim stop command ke bot-service

**Rate Limiting**
- [x] Implementasi sliding window rate limiter berbasis Redis
- [x] Konfigurasi limit per endpoint group (auth: 10/min, api: 100/min)
- [x] Return `429 Too Many Requests` dengan header `Retry-After`
- [x] Test: burst request, window expiry, per-user isolation

**WebSocket Upgrade**
- [ ] Implementasi WS upgrade handler di `GET /ws/stream`
- [ ] Auth via first message (token message)
- [ ] Forward koneksi ke Data Service (atau share state)
- [ ] Test: koneksi masuk, auth failure, clean disconnect

**Integration Test Fase 2**
- [x] Login → dapat JWT → akses endpoint terproteksi
- [x] CRUD bot end-to-end
- [x] Rate limit tercapai → 429 response

---

### 📋 Fase 3 — Exchange Connector (Estimasi: 2 minggu)

**Trait & Abstraksi**
- [x] Definisikan `ExchangeConnector` trait di `exchange-connector/src/connector.rs`
- [ ] Definisikan tipe-tipe: `OrderRequest`, `OrderResponse`, `Position`, `Balance`, `MarketDataStream`
- [ ] Implementasi `WsTradingChannel` struct (shared logic): pending map (`DashMap<RequestId, oneshot::Sender>`), send queue, reconnect loop
- [x] Implementasi fallback logic: `place_order` → coba WSS → fallback REST jika WS down
- [ ] **Connectivity Management:**
  - [x] Implementasi `WsState` enum: `Disconnected`, `Connecting`, `Authenticating`, `Ready`, `Reconnecting { attempt, next_delay_secs }`, `CircuitOpen { until }`
  - [ ] Implementasi multi-level detection: L1 TCP close, L2 Ping timeout (10s), L3 Message timeout (30s)
  - [ ] Implementasi exponential backoff + jitter reconnect loop (1s, 2s, 4s, 8s, 16s, max 60s)
  - [ ] Implementasi `CircuitBreaker`: sliding window 5 menit, threshold 5 disconnect → circuit open 5 menit → half-open test
  - [ ] Reject semua `pending` oneshot senders saat disconnect (tanpa silent hang)
  - [ ] Re-auth otomatis setelah reconnect (per-exchange: Binance `session.logon`, Bybit `op:auth`, OKX `op:login`)
- [ ] **Idempotency Key:**
  - [x] Tambahkan `client_order_id: String` ke `OrderRequest` (format: `"{bot_id}-{signal_ts_ms}"`)
  - [ ] Handle error duplikat per exchange: Bybit `110036`, OKX `51000` → treat as success
  - [x] Unit test: kirim order dengan `client_order_id` sama dua kali → tidak duplikat
- [ ] **Bot Behavior saat Disconnect:**
  - [ ] Tambahkan `pause_on_ws_disconnect: bool` ke `StrategyConfig`
  - [ ] Scalping + Arbitrage: `true` → masuk state `WsWaiting` saat WS tidak Ready
  - [ ] Grid + DCA: `false` → lanjut via REST fallback
  - [ ] Push event `bot_status { status: "ws_waiting" }` ke UI saat masuk WsWaiting
  - [ ] Auto-resume bot `WsWaiting` saat WSS kembali Ready
- [ ] **Post-Reconnect Reconciliation:**
  - [ ] Implementasi `reconcile_after_reconnect()`: query `GET /openOrders`, bandingkan dengan `BotState.pending_orders`
  - [ ] Update BotState + publish `[order.fill]` untuk order yang FILLED saat WS down
  - [ ] Mark order FAILED jika tidak ditemukan di exchange
  - [ ] Query balance via REST → update Redis setelah reconnect
  - [ ] Reconciliation wajib selesai < 500ms sebelum WSS menerima order baru

**Binance Futures Connector**
- [ ] REST client: `get_position`, `get_balance`, `get_order_status`, `cancel_order` (REST fallback)
- [ ] Implementasi HMAC-SHA256 request signing untuk REST dan WS API
- [ ] **WSS Trading Channel:** koneksi ke `wss://ws-api.binance.com:443/ws-api/v3`
  - [ ] Auth via signed `session.logon` request
  - [ ] Implementasi `place_order_wss` → `order.place` method via WS frame
  - [ ] Implementasi `cancel_order_wss` → `order.cancel` method via WS frame
  - [ ] Recv loop: parse response frame → resolve pending oneshot sender
  - [ ] Reconnect dengan exponential backoff + re-auth otomatis
- [ ] WebSocket market feed: subscribe `bookTicker`, `aggTrade`, user data stream
- [ ] Parse order fill dari user data stream → publish ke `order.fill` topic
- [ ] Test di Binance testnet: place market order via WSS, verifikasi OrderAck
- [ ] Test: WSS trading disconnect → fallback ke REST → reconnect → kembali pakai WSS

**Bybit Connector**
- [ ] REST client + signing (fallback)
- [ ] **WSS Trading Channel:** koneksi ke `wss://stream.bybit.com/v5/private`
  - [ ] Auth frame: `op: auth` dengan signature
  - [ ] Implementasi `place_order_wss` → `op: order.create`
  - [ ] Implementasi `cancel_order_wss` → `op: order.cancel`
  - [ ] Recv loop + pending map resolution
  - [ ] Reconnect + re-auth
- [ ] WebSocket market feed (public channel) + reconnect
- [ ] Test di Bybit testnet via WSS

**OKX Connector** (opsional di fase ini, prioritas lebih rendah)
- [ ] REST client + signing (fallback)
- [ ] **WSS Trading Channel:** koneksi ke `wss://ws.okx.com:8443/ws/v5/private`
  - [ ] Login frame dengan sign
  - [ ] Implementasi `place_order_wss` → `op: order`
  - [ ] Recv loop + pending map resolution
- [ ] WebSocket market feed + reconnect

**Market Data Publisher**
- [ ] Normalisasi tick dari masing-masing exchange ke `MarketTick` type
- [ ] Publish ke broker `[market.data]` topic
- [ ] Deduplikasi tick yang sama (price unchanged dalam window kecil)
- [ ] Metric: `exchange_ws_disconnects_total` (market feed), `exchange_ws_trading_disconnects_total` (trading channel), `order_wss_latency_ms` (histogram), `order_rest_fallback_total` (counter)

---

### 📋 Fase 4 — Risk Service (Estimasi: 1 minggu)

**Core Guard**
- [x] Implementasi `RiskGuard` struct dengan `DashMap` untuk state per bot
- [ ] Subscribe ke `[order.cmd]` dan `[order.fill]` dari broker
- [x] Implementasi validasi rule: `check_drawdown`, `check_daily_loss`, `check_position_size`, `check_frequency`, `check_leverage`
- [x] PASS → forward order ke Exchange Connector
- [ ] REJECT → publish `risk.alert`, return error ke publisher

**State Management**
- [ ] Update drawdown saat `order.fill` diterima
- [ ] Update daily PnL di Redis saat fill
- [ ] Reset daily PnL counter setiap 00:00 UTC

**Aksi Otomatis**
- [x] Drawdown 80% → publish `bot.pause` command
- [x] Drawdown 100% → publish `bot.stop` command
- [x] Daily loss limit → publish `user.stop_all` command

**Test**
- [ ] Unit test setiap rule: nilai di bawah threshold (PASS), di atas (REJECT)
- [ ] Integration test: urutan order yang melebihi drawdown → bot otomatis pause
- [ ] Test: daily reset PnL counter

---

### 📋 Fase 5 — Bot Service (Estimasi: 3 minggu)

**Bot Manager**
- [ ] Implementasi `BotManager` dengan `DashMap<BotId, JoinHandle>`
- [ ] `spawn_task(config)` — buat dan jalankan Tokio task untuk bot
- [ ] `stop_task(bot_id)` — cancel task, update status ke DB
- [x] `list_running()` — return status semua bot aktif
- [x] Consume `[bot.command]` untuk create/update/start/stop/delete runtime bot

**Bot Task Loop**
- [ ] Subscribe ke `[market.data]` dengan filter per symbol
- [ ] Main loop: `recv tick → evaluate strategy → publish signal`
- [ ] Handle `bot.pause` dan `bot.stop` command dari risk service
- [ ] Update state di Redis setelah setiap signifikan event
- [ ] Graceful shutdown: tunggu posisi terbuka selesai (configurable)

**Grid Strategy**
- [x] Implementasi `GridStrategy` struct, implement `Strategy` trait
- [x] Hitung grid levels saat init
- [x] Logic: harga melewati level bawah → buy signal; melewati level atas → sell signal
- [ ] Track level mana yang sudah terisi (state di BotState)
- [x] Unit test: evaluasi berbagai skenario harga

**DCA Strategy**
- [x] Implementasi `DcaStrategy`
- [x] Trigger berbasis persentase drop dari referensi harga
- [x] Track jumlah order DCA yang sudah dilakukan (max_orders)
- [x] Take profit saat harga naik ke target dari average entry
- [ ] Unit test: drop trigger, TP trigger, max orders hit

**Scalping Strategy**
- [x] Implementasi `ScalpingStrategy`
- [ ] Hitung momentum dalam window waktu
- [ ] Entry jika spread dan momentum memenuhi threshold
- [x] Exit: TP, SL, atau max_hold_secs
- [ ] Unit test: entry condition, TP/SL exit

**Arbitrage Strategy** (opsional fase ini)
- [x] Implementasi `ArbitrageStrategy`
- [ ] Subscribe market.data dari dua exchange sekaligus
- [x] Hitung spread antar exchange
- [ ] Eksekusi simultaneous jika spread > threshold dan dalam batas waktu
- [ ] Unit test: spread calculation, execution timing

**Integration Test Fase 5**
- [ ] Start bot → subscribe market data → generate signal → order terkirim ke risk → ke exchange (testnet)
- [ ] Bot stop command → task berhenti dengan bersih
- [ ] Multiple bot concurrent — tidak ada race condition

---

### 📋 Fase 6 — Data Service & UI (Estimasi: 2 minggu)

**Data Service Backend**
- [ ] Subscribe semua topic broker
- [ ] Persist `order.fill` → tabel `trades`
- [ ] Agregasi OHLCV dari `market.data` → tabel `candles`
- [ ] Snapshot PnL setiap 1 menit → tabel `pnl_snapshots`
- [ ] Implementasi WebSocket connection pool (per user)
- [ ] Push events ke semua client yang subscribe channel relevan
- [ ] REST endpoints: `GET /trades`, `GET /pnl`, `GET /candles`
- [ ] Unit test: aggregasi OHLCV, PnL calculation

**UI — Setup & Auth**
- [ ] Init project: Vite + React + TypeScript + TailwindCSS
- [ ] Setup Axios client dengan JWT interceptor (auto refresh)
- [ ] Implementasi WebSocket hook dengan reconnect dan state management
- [ ] Halaman Login (form, validasi, error handling)
- [ ] Protected route (redirect ke login jika belum auth)

**UI — Dashboard**
- [ ] Overview card: total PnL, active bots, daily return
- [ ] Equity chart (Recharts LineChart) dari data `pnl_snapshots`
- [ ] List bot summary (status badge, PnL hari ini, simbol)
- [ ] Realtime update saat `pnl_snapshot` event masuk

**UI — Bot List & Detail**
- [ ] Tabel bot dengan kolom: nama, exchange, simbol, strategi, status, PnL hari ini
- [ ] Tombol Start/Stop/Edit per bot
- [ ] Halaman detail: konfigurasi, trade history table, PnL chart, log aktivitas
- [ ] Realtime update status dan PnL

**UI — Create Bot Wizard**
- [ ] Step 1: Pilih exchange + API key
- [ ] Step 2: Pilih simbol dan strategi
- [ ] Step 3: Konfigurasi parameter strategi (form dinamis per strategi)
- [ ] Step 4: Konfigurasi risk (drawdown %, daily loss limit)
- [ ] Step 5: Review dan konfirmasi
- [ ] Validasi semua field, feedback error yang jelas

**UI — Risk Monitor**
- [ ] Tabel semua bot dengan drawdown % (color coded: hijau/kuning/merah)
- [ ] Daily PnL per bot
- [ ] Log risk alert terbaru
- [ ] Notifikasi toast saat `risk_alert` event masuk

**Integration Test Fase 6**
- [ ] E2E: Login → buat bot → start bot → lihat price update di UI
- [ ] E2E: Bot generate order → fill → tampil di trade history UI
- [ ] E2E: Risk alert terpicu → UI menampilkan notifikasi + bot status berubah

---

### 📋 Fase 7 — Monitoring & Hardening (Estimasi: 1 minggu)

**Monitoring**
- [ ] Setup Prometheus scraping dari semua service (`/metrics` endpoint)
- [ ] Implementasi semua metric yang didefinisikan di bagian 11
- [ ] Import Grafana dashboard template untuk Rust service metrics
- [ ] Buat custom Grafana dashboard: PnL per bot, order latency, broker depth
- [ ] Setup alert rules di Grafana untuk kondisi kritis

**Logging**
- [ ] Pastikan semua service output JSON structured log
- [ ] Setup log aggregation (Loki atau ELK stack di docker-compose)
- [ ] Tambahkan `trace_id` di semua log per request/order

**Security Hardening**
- [ ] Audit semua endpoint: pastikan auth tidak terlewat
- [ ] Pastikan API key exchange terenkripsi AES-256 di DB
- [ ] Rate limit stress test
- [ ] Dependency audit: `cargo audit`
- [ ] Pastikan tidak ada secret di log

**Performa**
- [ ] Load test API Gateway (k6 atau wrk): target 1000 req/s
- [ ] Latency test order path: target p99 < 50ms (gateway → risk → exchange)
- [ ] Profiling bot service saat 50 bot concurrent berjalan
- [ ] Memory leak check: jalankan 24 jam dan monitor RSS

---

### 📋 Fase 8 — Testing & QA Akhir (Estimasi: 1 minggu)

**Integration Testing**
- [ ] Skenario happy path: bot running → order → fill → UI update
- [ ] Skenario failover: Redis mati → service tetap jalan (degraded)
- [ ] Skenario failover: Exchange WS disconnect → reconnect tanpa kehilangan data
- [ ] Skenario failover: Bot crash → tidak memengaruhi bot lain
- [ ] Skenario risk: drawdown exceeded → bot pause otomatis

**User Acceptance Testing (UAT)**
- [ ] Test semua halaman UI di desktop dan mobile
- [ ] Test create, edit, start, stop bot
- [ ] Test monitoring realtime > 30 menit tanpa disconnect
- [ ] Test notifikasi risk alert

**Documentation**
- [ ] Update `API.md` dengan semua endpoint final
- [ ] Buat `RUNBOOK.md`: cara start/stop service, cara restart bot, cara clear Redis
- [ ] README.md: cara setup development environment

---

### 📋 Fase 9 — Deployment Production (Estimasi: 3–5 hari)

**Infrastructure**
- [ ] Siapkan server / VPS (rekomendasi: minimal 8 core, 16GB RAM)
- [ ] Setup domain + SSL certificate (Let's Encrypt)
- [ ] Konfigurasi Nginx sebagai reverse proxy + WS proxy
- [ ] Setup production `docker-compose.prod.yml`

**Database Production**
- [ ] Jalankan migrations di production DB
- [ ] Setup TimescaleDB continuous aggregates untuk OHLCV
- [ ] Setup backup otomatis harian (pg_dump ke object storage)

**Deployment**
- [ ] Build semua Docker image dengan tag versi
- [ ] Deploy ke server production
- [ ] Verifikasi semua service healthy (`/health` endpoints)
- [ ] Smoke test: login, buat bot (testnet), start bot

**Go-Live**
- [ ] Switch exchange API key dari testnet ke mainnet
- [ ] Monitor 24 jam pertama dengan intensif
- [ ] Siapkan rollback plan jika ada masalah kritis

---

### 📊 Ringkasan Estimasi Waktu

| Fase | Deskripsi | Estimasi |
|---|---|---|
| Fase 0 | Persiapan & Setup | 1 minggu |
| Fase 1 | Core Infrastructure (Broker, Redis, DB) | 2 minggu |
| Fase 2 | API Gateway | 2 minggu |
| Fase 3 | Exchange Connector | 2 minggu |
| Fase 4 | Risk Service | 1 minggu |
| Fase 5 | Bot Service + Strategies | 3 minggu |
| Fase 6 | Data Service + UI | 2 minggu |
| Fase 7 | Monitoring & Hardening | 1 minggu |
| Fase 8 | Testing & QA | 1 minggu |
| Fase 9 | Deployment Production | 3–5 hari |
| **Total** | | **~15–16 minggu** |

> **Catatan:** Estimasi untuk tim 1–2 developer Rust berpengalaman. Untuk tim yang baru dengan Rust, tambahkan 30–50% buffer.

---

## 13. Keputusan Arsitektur (ADR)

### ADR-001: Custom Message Broker vs NATS/Kafka

**Keputusan:** Gunakan custom in-process broker berbasis `tokio::broadcast`

**Alasan:**
- Menghilangkan network hop antar service untuk skenario single-process / colocated
- Latensi sub-microsecond vs 1–5ms untuk NATS
- Tidak ada ketergantungan infrastruktur tambahan untuk development
- Implementasi lebih sederhana untuk tim kecil

**Trade-off:**
- Tidak bisa scale horizontal lintas server (untuk itu, ganti ke NATS)
- Tidak ada persistence pesan (message hilang jika process crash)

**Mitigasi:** Interface broker diabstraksikan via trait, sehingga bisa diganti ke NATS di masa depan tanpa mengubah service lain.

---

### ADR-002: Setiap Bot = Tokio Task (bukan OS Thread)

**Keputusan:** Gunakan `tokio::spawn` untuk setiap bot instance

**Alasan:**
- Bisa menjalankan ratusan bot dengan overhead memori minimal (~8KB stack per task vs 2–8MB per thread)
- Cooperative scheduling memudahkan cancellation (`JoinHandle::abort()`)
- Ekosistem Tokio matang untuk async I/O

**Trade-off:** Strategi yang compute-heavy (misal backtesting) bisa memblokir scheduler — harus offload ke `tokio::task::spawn_blocking`

---

### ADR-003: TimescaleDB untuk Data Time-Series

**Keputusan:** Gunakan PostgreSQL + ekstensi TimescaleDB

**Alasan:**
- Query SQL standar (tidak perlu bahasa query baru)
- Hypertable auto-partitioning berdasarkan waktu
- Continuous aggregates untuk OHLCV gratis
- Satu database untuk semua kebutuhan (simplicity)

**Trade-off:** Lebih lambat dari ClickHouse atau InfluxDB untuk analitik besar, tapi cukup untuk skala platform ini.

---

### ADR-004: Redis sebagai Cache, bukan Database Utama

**Keputusan:** Redis hanya untuk hot data dan koordinasi, PostgreSQL sebagai source of truth

**Alasan:**
- Redis in-memory tidak durable by default
- Memisahkan concern: Redis untuk kecepatan, PostgreSQL untuk ketahanan

**Implikasi:** Setiap service harus bisa reconstruct state dari DB jika Redis hilang (graceful degradation).

---

### ADR-005: WSS Private Channel sebagai Jalur Utama Order Placement

**Keputusan:** Gunakan WebSocket Private Channel exchange untuk `place_order` dan `cancel_order`, dengan REST sebagai fallback otomatis.

**Alasan:**
- Koneksi WebSocket bersifat **persistent** — tidak ada overhead TCP handshake + TLS per request
- Pengiriman order = satu frame WebSocket teks (~1–5ms) vs REST request (~10–30ms dengan keep-alive, ~50–150ms cold)
- Semua exchange target (Binance, Bybit, OKX) telah menyediakan WebSocket API untuk private order operations
- Satu koneksi WS dapat melayani banyak order concurrent via `pending: DashMap<RequestId, oneshot::Sender>` — tidak ada thread blocking

**Trade-off:**
- Kompleksitas implementasi lebih tinggi: harus mengelola auth frame, reconnect, pending map cleanup
- WSS trading channel bisa disconnect sewaktu-waktu — diperlukan fallback REST yang robust
- Debugging lebih sulit dibanding REST (tidak ada curl sederhana untuk tes)

**Mitigasi:**
- Fallback otomatis ke REST jika WSS tidak terkoneksi (`is_trading_ws_connected()` check)
- Metric `order_rest_fallback_total` untuk monitoring frekuensi fallback
- Semua pending request di-reject cleanly saat disconnect (tidak ada silent hang)
- Integration test wajib mencakup skenario: WSS down → REST fallback → WSS kembali up

**Kompatibilitas Exchange:**

| Exchange | WSS Trading API | Catatan |
|---|---|---|
| Binance Futures | `wss://ws-api.binance.com:443/ws-api/v3` | Perlu `session.logon` dengan signature |
| Bybit V5 | `wss://stream.bybit.com/v5/private` | Auth via `op: auth` frame |
| OKX | `wss://ws.okx.com:8443/ws/v5/private` | Auth via `op: login` frame |

---

## 14. Risiko & Mitigasi

| Risiko | Probabilitas | Dampak | Mitigasi |
|---|---|---|---|
| Exchange API rate limit terlampaui | Sedang | Tinggi | Implementasi request queue + rate limiter per exchange |
| WebSocket exchange disconnect saat posisi terbuka | Tinggi | Tinggi | Reconnect otomatis, state disimpan di Redis, fallback REST polling |
| **WSS trading channel disconnect saat order in-flight** | **Sedang** | **Tinggi** | **Pending map di-reject cleanly saat disconnect, fallback REST otomatis, monitor `order_rest_fallback_total`** |
| Bot mengeksekusi order saat kondisi pasar ekstrem (flash crash) | Rendah | Sangat Tinggi | Circuit breaker: volatility threshold, stop semua bot jika harga bergerak >X% dalam Ys |
| Memory leak di long-running bot task | Sedang | Sedang | Profiling rutin, limit bot per instance, monitor RSS |
| API key exchange bocor | Rendah | Sangat Tinggi | Enkripsi AES-256, tidak pernah log key, audit access |
| Race condition saat bot stop sambil order in-flight | Sedang | Sedang | Graceful shutdown: tunggu `order.fill` sebelum task exit |
| Database penuh akibat data historis tidak dibersihkan | Sedang | Sedang | TimescaleDB data retention policy (hapus data > 1 tahun) |
| Redis unavailable → rate limit tidak berjalan | Rendah | Sedang | Fallback ke fixed in-memory counter, alert dan reconnect |
| WSS trading channel auth expire (token/listen key expiry) | Sedang | Tinggi | Refresh listen key / re-auth periodik sebelum expire (setiap 30 menit) |

---

*Dokumen ini adalah referensi engineering utama. Update setiap kali ada perubahan arsitektur signifikan.*

**Terakhir diupdate:** 2024 (v1.3.0)  
**Penulis:** Engineering Team  
**Review berikutnya:** Sebelum Fase 3

---

## 15. Admin Panel

### 15.1 Admin Service

**Tanggung Jawab:** Menyediakan API khusus untuk administrator platform — mengelola user, bot, invoice, dan konfigurasi sistem.

**Teknologi:** Rust · Axum · SQLx · JWT (terpisah dari user JWT)

**Prinsip Desain:**
- Admin service berjalan di port dan JWT secret yang **berbeda** dari user API gateway
- Role-based access: `superadmin` (semua akses), `operator` (view + bot management), `finance` (invoice + payment)
- Semua aksi admin dicatat di `audit_log`
- Admin tidak bisa mengakses exchange API key user (terenkripsi dan tidak pernah dikirim ke admin)

**Admin Auth Flow:**
```
POST /admin/auth/login { username, password }
    → bcrypt verify password_hash
    → issue Admin JWT (payload: admin_id, role, exp)
    → return { access_token, expires_in }

Middleware AdminAuthLayer:
    → verify Admin JWT
    → extract AdminClaims { admin_id, role }
    → inject ke request extension
    → RoleGuard: periksa role sesuai endpoint
```

---

### 15.2 Admin API Endpoints

**Base URL Admin:** `https://admin.yourdomain.com/api/v1`

#### Auth Admin

| Method | Path | Role | Deskripsi |
|---|---|---|---|
| `POST` | `/admin/auth/login` | Public | Login admin, return JWT |
| `POST` | `/admin/auth/logout` | Any Admin | Invalidate session |

#### Manage Users

| Method | Path | Role | Deskripsi |
|---|---|---|---|
| `GET` | `/admin/users` | operator, superadmin | List semua user (paginated, searchable) |
| `GET` | `/admin/users/:id` | operator, superadmin | Detail user (profil, bot list, invoice history) |
| `PATCH` | `/admin/users/:id` | superadmin | Update user (status aktif/nonaktif, email) |
| `DELETE` | `/admin/users/:id` | superadmin | Soft delete user (set is_active = false) |
| `GET` | `/admin/users/:id/bots` | operator, superadmin | Semua bot milik user |
| `GET` | `/admin/users/:id/invoices` | finance, superadmin | Semua invoice user |

#### Manage Bots

| Method | Path | Role | Deskripsi |
|---|---|---|---|
| `GET` | `/admin/bots` | operator, superadmin | List semua bot di platform (paginated, filter by status/user) |
| `GET` | `/admin/bots/:id` | operator, superadmin | Detail bot (config, status, trade history) |
| `POST` | `/admin/bots/:id/force-stop` | operator, superadmin | Force stop bot (admin override) |
| `GET` | `/admin/bots/stats` | operator, superadmin | Statistik bot: total active, per strategi, per exchange |

#### Manage Invoices

| Method | Path | Role | Deskripsi |
|---|---|---|---|
| `GET` | `/admin/invoices` | finance, superadmin | List semua invoice (paginated, filter by status/chain/user) |
| `GET` | `/admin/invoices/:id` | finance, superadmin | Detail invoice + payment record |
| `POST` | `/admin/invoices` | finance, superadmin | Buat invoice baru untuk user tertentu |
| `POST` | `/admin/invoices/:id/cancel` | finance, superadmin | Cancel invoice (hanya yang masih pending) |
| `GET` | `/admin/invoices/pending` | finance, superadmin | Semua invoice pending (dimonitor payment monitor) |
| `GET` | `/admin/payments` | finance, superadmin | List semua payment yang terdeteksi |

**Request body untuk buat invoice:**
```json
{
  "user_id": "uuid",
  "invoice_type_code": "SUBSCRIPTION",
  "chain": "bsc",
  "network": "mainnet",
  "amount_usdt": "49.99",
  "description": "Paket Pro — 1 bulan",
  "due_hours": 48,
  "metadata": {
    "plan": "pro",
    "period_start": "2024-02-01",
    "period_end": "2024-03-01"
  }
}
```

#### System Settings

| Method | Path | Role | Deskripsi |
|---|---|---|---|
| `GET` | `/admin/settings` | superadmin | Lihat semua system settings |
| `GET` | `/admin/settings/:key` | superadmin | Lihat satu setting |
| `PUT` | `/admin/settings/:key` | superadmin | Update satu setting (langsung efektif) |
| `GET` | `/admin/settings/blockchain` | superadmin | Lihat semua config blockchain (RPC, USDT address, confirmations) |
| `PUT` | `/admin/settings/blockchain` | superadmin | Update batch blockchain config |

---

### 15.3 Admin UI Pages

Admin UI adalah aplikasi React **terpisah** (subdomain: `admin.yourdomain.com`) untuk keamanan — user biasa tidak bisa mengakses.

| Halaman | Deskripsi |
|---|---|
| **Admin Dashboard** | Overview: total user aktif, bot running, invoice pending, revenue bulan ini |
| **Manage Users** | Tabel user dengan search, filter, aksi aktif/nonaktif, link ke detail |
| **User Detail** | Profil, list bot, history invoice, status akun |
| **Manage Bots** | Tabel semua bot platform dengan status, PnL, tombol force-stop |
| **Manage Invoices** | Tabel invoice dengan filter status/chain, tombol buat/cancel invoice |
| **Invoice Detail** | Detail invoice, wallet address, QR code, payment record |
| **Payment Monitor** | Live view invoice pending + TX yang sedang di-confirm |
| **System Settings** | Form konfigurasi blockchain (RPC URL, USDT address, mode testnet/mainnet) |

---

### 15.4 System Settings — Blockchain Configuration

Admin dapat mengkonfigurasi semua parameter blockchain dari UI tanpa perlu restart service. Setting disimpan di tabel `system_settings` dan di-cache di Redis dengan TTL pendek (60 detik) agar perubahan cepat terpropagate.

**Key yang dapat dikonfigurasi:**

| Key | Default | Deskripsi |
|---|---|---|
| `blockchain_mode` | `testnet` | Mode global: `mainnet` atau `testnet` |
| `eth_mainnet_rpc_url` | - | RPC endpoint ETH mainnet (Infura/Alchemy) |
| `eth_testnet_rpc_url` | - | RPC endpoint ETH testnet (Sepolia) |
| `eth_mainnet_usdt_address` | `0xdAC17F958D2...` | USDT ERC20 contract di ETH mainnet |
| `eth_testnet_usdt_address` | - | USDT contract di ETH testnet |
| `bsc_mainnet_rpc_url` | `https://bsc-dataseed1...` | RPC endpoint BSC mainnet |
| `bsc_testnet_rpc_url` | - | RPC endpoint BSC testnet |
| `bsc_mainnet_usdt_address` | `0x55d398326f99...` | USDT BEP20 contract di BSC mainnet |
| `bsc_testnet_usdt_address` | - | USDT BEP20 contract di BSC testnet |
| `trx_mainnet_rpc_url` | `https://api.trongrid.io` | Tron API endpoint mainnet |
| `trx_testnet_rpc_url` | `https://api.nileex.io` | Tron API endpoint testnet (Nile) |
| `trx_mainnet_usdt_address` | `TR7NHqjeKQxGTCi8q8ZY4...` | USDT TRC20 di Tron mainnet |
| `trx_testnet_usdt_address` | - | USDT TRC20 di Tron testnet |
| `payment_confirmations_mainnet` | `12` | Jumlah konfirmasi blok mainnet |
| `payment_confirmations_testnet` | `1` | Jumlah konfirmasi blok testnet |
| `payment_scan_blocks` | `3000` | Jumlah blok yang di-scan ke belakang |
| `payment_poll_interval_secs` | `15` | Interval polling pending invoice |
| `invoice_default_expiry_hours` | `24` | TTL default invoice sebelum expired |

**Cara Payment Monitor membaca setting:**
```rust
pub struct BlockchainConfig {
    pub mode: NetworkMode,   // Mainnet | Testnet
    pub eth: ChainConfig,
    pub bsc: ChainConfig,
    pub trx: ChainConfig,
    pub confirmations_required: u32,
    pub scan_blocks: u64,
}

pub struct ChainConfig {
    pub rpc_url: String,
    pub usdt_address: String,
}

impl BlockchainConfig {
    pub async fn load_from_db(pool: &PgPool) -> Result<Self> {
        let settings = fetch_all_settings(pool).await?;
        let mode = settings.get("blockchain_mode")
            .map(|v| if v == "mainnet" { NetworkMode::Mainnet } else { NetworkMode::Testnet })
            .unwrap_or(NetworkMode::Testnet);

        let confirmations = match mode {
            NetworkMode::Mainnet => settings.get("payment_confirmations_mainnet")
                .and_then(|v| v.parse().ok()).unwrap_or(12),
            NetworkMode::Testnet => settings.get("payment_confirmations_testnet")
                .and_then(|v| v.parse().ok()).unwrap_or(1),
        };
        // ...
        Ok(Self { mode, confirmations_required: confirmations, /* ... */ })
    }
}
```

---

## 16. Invoice & Payment System

### 16.1 Konsep & Tipe Invoice

**Konsep:** Setiap tagihan ke user direpresentasikan sebagai **Invoice**. Invoice memiliki tipe yang mendefinisikan jenis tagihan, dan sebuah wallet address unik yang di-derive dari HD wallet platform.

**Tipe Invoice (kode tetap, data di tabel `invoice_types`):**

| Kode | Nama | Contoh Penggunaan |
|---|---|---|
| `SUBSCRIPTION` | Langganan Platform | Biaya bulanan/tahunan akses platform |
| `BOT_USAGE` | Biaya Penggunaan Bot | Fee berbasis jumlah bot aktif atau trade count |
| `API_ACCESS` | Akses API | Biaya akses API key untuk integrasi 3rd party |
| `TOP_UP` | Top Up Saldo | User mengisi saldo internal untuk fee trading |
| `PENALTY` | Penalti / Denda | Pelanggaran ketentuan platform |
| `CUSTOM` | Kustom | Tagihan khusus yang dibuat admin secara manual |

**Status Invoice:**

```
created
    │
    ▼
  pending ←──── (payment monitor mulai memantau wallet)
    │
    ├── paid        ← TX ditemukan + confirmed
    ├── underpaid   ← TX ditemukan tapi jumlah < amount_usdt
    ├── expired     ← due_at terlewat, belum ada payment
    └── cancelled   ← dibatalkan oleh admin
```

---

### 16.2 HD Wallet Derivation — One Wallet Per Invoice

**Konsep:** Platform menggunakan satu **HD (Hierarchical Deterministic) Wallet** master. Setiap invoice mendapatkan satu wallet address yang di-derive secara unik menggunakan index dari sequence database.

**Mengapa HD Wallet:**
- Deterministik — address yang sama selalu bisa di-derive ulang dari mnemonic + index
- Tidak perlu menyimpan private key per invoice (hanya index)
- Mendukung multi-chain dari satu mnemonic (BIP44)
- Mudah melakukan sweeping dana ke hot wallet

**Derivation Path (BIP44):**

| Chain | Derivation Path | Coin Type |
|---|---|---|
| ETH | `m/44'/60'/0'/0/{wallet_index}` | 60 (Ethereum) |
| BSC | `m/44'/60'/0'/0/{wallet_index}` | 60 (BSC kompatibel dengan ETH path) |
| TRX | `m/44'/195'/0'/0/{wallet_index}` | 195 (Tron) |

> **Catatan:** ETH dan BSC menggunakan derivation path yang sama (coin type 60) karena BSC menggunakan format address yang identik dengan Ethereum (EVM-compatible). Satu index menghasilkan address yang sama di ETH dan BSC — namun context chain berbeda (wallet_address tetap unik per invoice karena chain disimpan di kolom `chain`).

**Implementasi Rust (wallet_derive.rs):**

```rust
use bip32::{Mnemonic, XPrv, Language};
use tiny_keccak::{Hasher, Keccak};

pub struct HdWalletDeriver {
    root_key: XPrv,
}

impl HdWalletDeriver {
    pub fn from_mnemonic(mnemonic_phrase: &str) -> Result<Self> {
        let mnemonic = Mnemonic::new(mnemonic_phrase, Language::English)?;
        let seed = mnemonic.to_seed("");
        let root_key = XPrv::new(&seed)?;
        Ok(Self { root_key })
    }

    /// Derive wallet address untuk ETH / BSC
    /// Path: m/44'/60'/0'/0/{index}
    pub fn derive_evm_address(&self, index: u32) -> Result<String> {
        let path = format!("m/44'/60'/0'/0/{}", index);
        let child_key = self.root_key.derive_child_path(&path)?;
        let public_key = child_key.public_key();
        let address = evm_address_from_public_key(public_key.as_bytes());
        Ok(format!("0x{}", hex::encode(address)))
    }

    /// Derive wallet address untuk TRX
    /// Path: m/44'/195'/0'/0/{index}
    pub fn derive_tron_address(&self, index: u32) -> Result<String> {
        let path = format!("m/44'/195'/0'/0/{}", index);
        let child_key = self.root_key.derive_child_path(&path)?;
        let public_key = child_key.public_key();
        tron_address_from_public_key(public_key.as_bytes())
    }
}

/// Konversi public key → EVM address (last 20 bytes dari keccak256(pubkey))
fn evm_address_from_public_key(pubkey_bytes: &[u8]) -> [u8; 20] {
    // Drop prefix byte (0x04 untuk uncompressed) — ambil 64 bytes raw x,y
    let uncompressed = &pubkey_bytes[1..];
    let mut keccak = Keccak::v256();
    keccak.update(uncompressed);
    let mut hash = [0u8; 32];
    keccak.finalize(&mut hash);
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&hash[12..]);
    addr
}

/// Konversi public key → Tron address (Base58Check dengan prefix 0x41)
fn tron_address_from_public_key(pubkey_bytes: &[u8]) -> Result<String> {
    let evm_addr = evm_address_from_public_key(pubkey_bytes);
    // Tron prefix: 0x41 + 20 bytes address
    let mut raw = [0u8; 21];
    raw[0] = 0x41;
    raw[1..].copy_from_slice(&evm_addr);
    Ok(bs58::encode(raw).with_check().into_string())
}
```

**Flow pembuatan invoice dengan wallet derivation:**
```rust
pub async fn create_invoice(
    db: &PgPool,
    deriver: &HdWalletDeriver,
    req: CreateInvoiceRequest,
) -> Result<Invoice> {
    // 1. Ambil index unik dari sequence database
    let wallet_index: i64 = sqlx::query_scalar(
        "SELECT nextval('invoice_wallet_index_seq')"
    ).fetch_one(db).await?;

    // 2. Derive wallet address berdasarkan chain dan index
    let wallet_address = match req.chain.as_str() {
        "eth" | "bsc" => deriver.derive_evm_address(wallet_index as u32)?,
        "trx"         => deriver.derive_tron_address(wallet_index as u32)?,
        _ => return Err(AppError::UnsupportedChain),
    };

    // 3. Generate invoice number: INV-202401-00001
    let invoice_number = generate_invoice_number(db).await?;

    // 4. Hitung due_at
    let due_at = Utc::now() + Duration::hours(req.due_hours.unwrap_or(24));

    // 5. Simpan ke DB
    let invoice = sqlx::query_as!(Invoice,
        r#"INSERT INTO invoices
           (invoice_number, user_id, invoice_type_id, chain, network,
            amount_usdt, wallet_index, wallet_address, due_at, description, metadata)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
           RETURNING *"#,
        invoice_number, req.user_id, req.invoice_type_id,
        req.chain, req.network, req.amount_usdt,
        wallet_index, wallet_address, due_at,
        req.description, req.metadata,
    ).fetch_one(db).await?;

    Ok(invoice)
}
```

---

### 16.3 Chain & Token Configuration

**ETH (Ethereum):**

| Parameter | Mainnet | Testnet (Sepolia) |
|---|---|---|
| Chain ID | 1 | 11155111 |
| RPC | Infura/Alchemy | Infura Sepolia |
| USDT Contract | `0xdAC17F958D2ee523a2206206994597C13D831ec7` | `0x7169D38820dfd117C3FA1f22a697dBA58d90BA06` |
| Token Standard | ERC-20 | ERC-20 |
| Decimals | 6 | 6 |
| Explorer | etherscan.io | sepolia.etherscan.io |

**BSC (Binance Smart Chain):**

| Parameter | Mainnet | Testnet |
|---|---|---|
| Chain ID | 56 | 97 |
| RPC | bsc-dataseed1.binance.org | data-seed-prebsc-1-s1.binance.org:8545 |
| USDT Contract | `0x55d398326f99059fF775485246999027B3197955` | `0x337610d27c682E347C9cD60BD4b3b107C9d34dDd` |
| Token Standard | BEP-20 (ERC-20 compatible) | BEP-20 |
| Decimals | 18 | 18 |
| Explorer | bscscan.com | testnet.bscscan.com |

> ⚠️ **Perbedaan Decimals BSC vs ETH:** USDT di BSC memiliki 18 desimal, sedangkan USDT di ETH memiliki 6 desimal. Scanner harus normalisasi sesuai chain.

**TRX (Tron):**

| Parameter | Mainnet | Testnet (Nile) |
|---|---|---|
| Network | Tron Mainnet | Nile Testnet |
| API Endpoint | `https://api.trongrid.io` | `https://api.nileex.io` |
| USDT Contract | `TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t` | `TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf` |
| Token Standard | TRC-20 | TRC-20 |
| Decimals | 6 | 6 |
| Explorer | tronscan.org | nile.tronscan.org |

---

### 16.4 Invoice Lifecycle Flow

```
Admin / System
    │
    ▼
POST /admin/invoices { user_id, type, chain, amount_usdt, ... }
    │
    ├─ 1. Ambil nextval('invoice_wallet_index_seq') → wallet_index
    ├─ 2. Derive wallet_address dari HD master + wallet_index + chain
    ├─ 3. Simpan invoice ke DB (status: pending)
    ├─ 4. Publish event ke broker [payment.event]: "invoice.created"
    │
    ▼
User melihat invoice di UI:
    - Invoice number, jumlah USDT, chain
    - Wallet address tujuan (satu invoice = satu address)
    - QR Code untuk scan pembayaran
    - Countdown timer (due_at)
    │
    ▼
User transfer USDT ke wallet_address
    │
    ▼
Payment Monitor (background service, polling setiap 15 detik)
    │
    ├─ Scan 3000 blok ke belakang dari block height terkini
    ├─ Temukan TX Transfer USDT ke wallet_address invoice
    ├─ Simpan ke tabel payments (status: confirming)
    │
    ▼
Confirmer Loop:
    ├─ Cek confirmations tiap 15 detik
    ├─ Testnet: confirmed setelah 1 konfirmasi
    ├─ Mainnet: confirmed setelah 12 konfirmasi
    │
    ▼
Settler:
    ├─ Verifikasi amount_usdt ≥ invoice.amount_usdt
    │   ├─ OK → update invoice status = 'paid', paid_at = now()
    │   └─ Kurang → update invoice status = 'underpaid'
    ├─ Publish event [payment.event]: "invoice.paid"
    └─ Trigger aksi downstream (aktifkan subscription, top up balance, dll)
```

---

### 16.5 Payment Service

**Tanggung Jawab:** REST API untuk manajemen invoice dari sisi user (lihat invoice, cek status) dan sisi admin (create, cancel).

**User Endpoints (via API Gateway, auth JWT user):**

| Method | Path | Deskripsi |
|---|---|---|
| `GET` | `/invoices` | List invoice milik user |
| `GET` | `/invoices/:id` | Detail invoice + status pembayaran |
| `GET` | `/invoices/:id/payment` | Info payment (tx_hash, confirmations) |

**Response detail invoice (user):**
```json
{
  "id": "uuid",
  "invoice_number": "INV-202401-00001",
  "invoice_type": { "code": "SUBSCRIPTION", "name": "Langganan Platform" },
  "chain": "bsc",
  "network": "mainnet",
  "amount_usdt": "49.99",
  "wallet_address": "0xAbCd...1234",
  "status": "pending",
  "due_at": "2024-02-02T00:00:00Z",
  "description": "Paket Pro — 1 bulan",
  "payment": null
}
```

**Response setelah pembayaran terdeteksi:**
```json
{
  "id": "uuid",
  "invoice_number": "INV-202401-00001",
  "status": "paid",
  "paid_at": "2024-02-01T14:23:00Z",
  "payment": {
    "tx_hash": "0x9f3a...",
    "block_number": 35678901,
    "amount_usdt": "49.99",
    "confirmations": 12,
    "confirmed_at": "2024-02-01T14:27:00Z"
  }
}
```

---

## 17. Payment Monitor

### 17.1 Arsitektur Payment Monitor

Payment Monitor adalah service background yang berjalan terus-menerus, memantau semua invoice berstatus `pending`, dan mendeteksi transaksi USDT yang masuk ke wallet invoice masing-masing.

```
┌─────────────────────────────────────────────────────────────────┐
│                    Payment Monitor Service                       │
│                                                                  │
│  ┌──────────────────┐    ┌──────────────────────────────────┐   │
│  │  Polling Loop    │    │     Config Loader                │   │
│  │  (15s interval)  │◄───│  (baca system_settings dari DB) │   │
│  └────────┬─────────┘    └──────────────────────────────────┘   │
│           │                                                      │
│           │ fetch pending invoices                               │
│           ▼                                                      │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │              Pending Invoice Fetcher                      │   │
│  │  SELECT * FROM invoices WHERE status = 'pending'          │   │
│  │    AND due_at > NOW()                                     │   │
│  │    GROUP BY chain, network                                │   │
│  └──┬──────────────────────┬───────────────────┬────────────┘   │
│     │ ETH/BSC pending       │ TRX pending       │                │
│     ▼                       ▼                   │                │
│  ┌────────────┐     ┌────────────┐              │                │
│  │ EVM Scanner│     │ TRX Scanner│              │                │
│  │ (eth_getLogs)    │(TronGrid) │              │                │
│  └──────┬─────┘     └─────┬──────┘              │                │
│         │                 │                     │                │
│         └────────┬────────┘                     │                │
│                  │                              │                │
│                  ▼                              │                │
│  ┌──────────────────────────────────┐           │                │
│  │  TX Matcher                      │           │                │
│  │  (cocokkan TX dengan wallet       │           │                │
│  │   address invoice pending)        │           │                │
│  └──────────────────┬───────────────┘           │                │
│                     │ match found                │                │
│                     ▼                            │                │
│  ┌──────────────────────────────────┐            │                │
│  │  Confirmer                       │            │                │
│  │  (cek block confirmations)        │            │                │
│  │  testnet: >= 1 konfirmasi         │            │                │
│  │  mainnet: >= 12 konfirmasi        │            │                │
│  └──────────────────┬───────────────┘            │                │
│                     │ confirmed                  │                │
│                     ▼                            │                │
│  ┌──────────────────────────────────┐            │                │
│  │  Settler                         │            │                │
│  │  - Update payment status          │            │                │
│  │  - Update invoice status          │            │                │
│  │  - Publish payment.event          │            │                │
│  └──────────────────────────────────┘            │                │
│                                                  │                │
│  ┌──────────────────────────────────┐            │                │
│  │  Expiry Checker (tiap polling)   │◄───────────┘                │
│  │  due_at < NOW() → status=expired │                              │
│  └──────────────────────────────────┘                              │
└─────────────────────────────────────────────────────────────────┘
```

---

### 17.2 Polling Loop — 15 Detik Interval

```rust
pub async fn run_monitor(
    db: Arc<PgPool>,
    broker: Arc<Broker>,
) -> Result<()> {
    let mut interval = tokio::time::interval(Duration::from_secs(15));
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        interval.tick().await;

        // 1. Reload config dari DB (cache 60 detik di Redis, tidak query DB tiap 15s)
        let config = BlockchainConfig::load_cached(&db).await?;

        // 2. Ekspirasi invoice yang melewati due_at
        expire_overdue_invoices(&db).await?;

        // 3. Fetch semua invoice pending yang belum expired
        let pending = fetch_pending_invoices(&db).await?;
        if pending.is_empty() {
            continue;
        }

        // 4. Kelompokkan per chain + network
        let groups = group_by_chain_network(pending);

        // 5. Jalankan scanner secara concurrent per group
        let tasks: Vec<_> = groups.into_iter().map(|(key, invoices)| {
            let db = db.clone();
            let config = config.clone();
            let broker = broker.clone();
            tokio::spawn(async move {
                scan_chain_group(key, invoices, &config, &db, &broker).await
            })
        }).collect();

        // 6. Tunggu semua selesai, log error tapi jangan crash loop
        for task in tasks {
            if let Err(e) = task.await {
                tracing::error!("Scanner task error: {:?}", e);
            }
        }
    }
}

async fn expire_overdue_invoices(db: &PgPool) -> Result<()> {
    sqlx::query!(
        "UPDATE invoices SET status = 'expired', updated_at = NOW()
         WHERE status = 'pending' AND due_at < NOW()"
    ).execute(db).await?;
    Ok(())
}
```

---

### 17.3 Block Scanner — ETH / BSC (EVM)

**Strategi:** Gunakan `eth_getLogs` dengan filter Transfer event USDT ke dalam kumpulan wallet address invoice pending. Ini **jauh lebih efisien** dari scan blok satu per satu — satu RPC call untuk semua wallet sekaligus.

```rust
pub struct EvmScanner {
    rpc_url: String,
    client: reqwest::Client,
}

impl EvmScanner {
    /// Scan 3000 blok ke belakang untuk semua wallet address invoice pending
    /// Menggunakan eth_getLogs dengan filter multi-address
    pub async fn scan(
        &self,
        wallet_addresses: &[String],
        usdt_address: &str,
        scan_blocks: u64,
    ) -> Result<Vec<EvmTransferLog>> {
        // 1. Dapatkan block height terkini
        let current_block = self.eth_block_number().await?;
        let from_block = current_block.saturating_sub(scan_blocks);

        // 2. Build topics filter untuk USDT Transfer event
        // Transfer(address indexed from, address indexed to, uint256 value)
        // topic[0] = Transfer event signature
        // topic[2] = "to" address (wallet invoice) — filter OR untuk semua wallet
        let transfer_sig = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

        // Pad setiap wallet address ke 32 bytes (topic format)
        let to_topics: Vec<String> = wallet_addresses.iter()
            .map(|addr| {
                let addr = addr.trim_start_matches("0x");
                format!("0x{:0>64}", addr)
            })
            .collect();

        // 3. eth_getLogs request
        let params = serde_json::json!([{
            "fromBlock": format!("0x{:x}", from_block),
            "toBlock":   "latest",
            "address":   usdt_address,
            "topics": [
                transfer_sig,    // topic[0]: Transfer event
                null,            // topic[1]: from (any)
                to_topics        // topic[2]: to = wallet invoice (OR semua wallet)
            ]
        }]);

        let result = self.rpc_call("eth_getLogs", params).await?;

        // 4. Parse log → EvmTransferLog
        let logs: Vec<EvmLog> = serde_json::from_value(result)?;
        let transfers = logs.into_iter()
            .filter_map(|log| parse_evm_transfer_log(log))
            .collect();

        Ok(transfers)
    }

    async fn eth_block_number(&self) -> Result<u64> {
        let result = self.rpc_call("eth_blockNumber", serde_json::json!([])).await?;
        let hex: String = serde_json::from_value(result)?;
        Ok(u64::from_str_radix(hex.trim_start_matches("0x"), 16)?)
    }

    async fn rpc_call(&self, method: &str, params: Value) -> Result<Value> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params
        });
        let resp = self.client.post(&self.rpc_url)
            .json(&body)
            .send().await?
            .json::<Value>().await?;
        Ok(resp["result"].clone())
    }
}

pub struct EvmTransferLog {
    pub tx_hash:      String,
    pub block_number: u64,
    pub from_address: String,
    pub to_address:   String,
    pub amount_raw:   String,     // raw uint256 string
    pub amount_usdt:  Decimal,    // normalized (÷ 10^decimals)
}

fn parse_evm_transfer_log(log: EvmLog) -> Option<EvmTransferLog> {
    // topics[1] = from address (bytes32, take last 20 bytes)
    // topics[2] = to address (bytes32, take last 20 bytes)
    // data = amount (uint256)
    let from = evm_address_from_topic(&log.topics.get(1)?)?;
    let to   = evm_address_from_topic(&log.topics.get(2)?)?;
    let amount_raw = log.data.trim_start_matches("0x").to_string();
    let raw_u256 = U256::from_str_radix(&amount_raw, 16).ok()?;
    // Decimals: ETH USDT = 6, BSC USDT = 18 → normalisasi berdasarkan chain
    Some(EvmTransferLog {
        tx_hash: log.transaction_hash,
        block_number: u64::from_str_radix(
            log.block_number.trim_start_matches("0x"), 16).ok()?,
        from_address: from,
        to_address: to,
        amount_raw: raw_u256.to_string(),
        amount_usdt: Decimal::ZERO, // akan diisi oleh normalize_amount()
    })
}
```

**Normalisasi Amount per Chain:**
```rust
fn normalize_usdt_amount(raw: &U256, chain: &str) -> Decimal {
    let decimals = match chain {
        "eth" => 6,   // USDT ERC-20: 6 desimal
        "bsc" => 18,  // USDT BEP-20: 18 desimal
        _     => 6,
    };
    let divisor = U256::from(10u64).pow(U256::from(decimals));
    // Konversi ke Decimal
    Decimal::from_str(&(raw / divisor).to_string()).unwrap_or(Decimal::ZERO)
}
```

---

### 17.4 Block Scanner — TRX (Tron)

**Strategi:** TronGrid menyediakan REST API yang lebih mudah digunakan untuk mendapatkan transaksi TRC20. Scanner menggunakan endpoint `GET /v1/accounts/{address}/transactions/trc20` dengan filter `contract_address` dan `block_range`.

Namun untuk keperluan scan 3000 blok ke belakang secara eksplisit, kita menggunakan kombinasi:
1. `wallet/getnowblock` → dapatkan block number terkini
2. Iterate block range → `wallet/getblockbynum` per blok **tidak efisien untuk 3000 blok**
3. Pendekatan optimal: gunakan TronGrid event API dengan `min_block_timestamp` dari block (`current_block - 3000`)

```rust
pub struct TronScanner {
    api_url: String,
    client:  reqwest::Client,
}

impl TronScanner {
    /// Scan TRC20 USDT transfers ke wallet address invoice pending
    pub async fn scan(
        &self,
        wallet_addresses: &[String],
        usdt_contract: &str,
        scan_blocks: u64,
    ) -> Result<Vec<TronTransferEvent>> {
        // 1. Dapatkan block terkini
        let now_block = self.get_now_block().await?;
        let from_block_num = now_block.block_header.raw_data.number
            .saturating_sub(scan_blocks);

        // 2. Dapatkan timestamp dari block awal scan (untuk filter API)
        let from_block = self.get_block_by_num(from_block_num).await?;
        let from_timestamp = from_block.block_header.raw_data.timestamp;

        // 3. Untuk setiap wallet address, query TRC20 transactions
        // TronGrid API mendukung filter per contract_address dan timestamp
        let mut all_events = Vec::new();
        for wallet in wallet_addresses {
            let events = self.fetch_trc20_transfers(
                wallet, usdt_contract, from_timestamp
            ).await?;
            all_events.extend(events);
        }

        Ok(all_events)
    }

    /// TronGrid: GET /v1/accounts/{address}/transactions/trc20
    async fn fetch_trc20_transfers(
        &self,
        wallet: &str,
        contract_address: &str,
        min_timestamp: u64,
    ) -> Result<Vec<TronTransferEvent>> {
        let url = format!(
            "{}/v1/accounts/{}/transactions/trc20\
             ?contract_address={}&min_timestamp={}&limit=200&order_by=block_timestamp,asc",
            self.api_url, wallet, contract_address, min_timestamp
        );

        let resp: TronTrc20Response = self.client.get(&url)
            .header("TRON-PRO-API-KEY", &self.api_key)
            .send().await?
            .json().await?;

        let events: Vec<TronTransferEvent> = resp.data.into_iter()
            .filter(|tx| {
                // Filter hanya yang "to" adalah wallet kita
                tx.to == *wallet
                && tx.confirmed
                && tx.token_info.address == contract_address
            })
            .map(|tx| TronTransferEvent {
                tx_hash:      tx.transaction_id,
                block_number: tx.block_timestamp / 3000, // approx block (Tron ~3s/blok)
                from_address: tx.from,
                to_address:   tx.to,
                amount_raw:   tx.value.clone(),
                amount_usdt:  normalize_trc20_amount(&tx.value, 6), // TRC20 USDT = 6 desimal
            })
            .collect();

        Ok(events)
    }

    async fn get_now_block(&self) -> Result<TronBlock> {
        let resp = self.client
            .post(format!("{}/wallet/getnowblock", self.api_url))
            .json(&serde_json::json!({}))
            .send().await?
            .json().await?;
        Ok(resp)
    }

    async fn get_block_by_num(&self, num: u64) -> Result<TronBlock> {
        let resp = self.client
            .post(format!("{}/wallet/getblockbynum", self.api_url))
            .json(&serde_json::json!({ "num": num }))
            .send().await?
            .json().await?;
        Ok(resp)
    }
}

pub struct TronTransferEvent {
    pub tx_hash:      String,
    pub block_number: u64,
    pub from_address: String,
    pub to_address:   String,
    pub amount_raw:   String,
    pub amount_usdt:  Decimal,
}
```

---

### 17.5 Konfirmasi & Settlement

Setelah TX ditemukan oleh scanner, proses konfirmasi dan settlement berjalan:

```rust
/// Dipanggil setiap polling loop untuk TX yang masih 'confirming'
pub async fn run_confirmer(db: &PgPool, config: &BlockchainConfig) -> Result<()> {
    // Ambil semua payment yang masih dalam proses konfirmasi
    let confirming = sqlx::query_as!(Payment,
        "SELECT * FROM payments WHERE status = 'confirming'"
    ).fetch_all(db).await?;

    for payment in confirming {
        let current_block = get_current_block(&payment.chain, config).await?;
        let confirmations = current_block.saturating_sub(payment.block_number);

        // Update confirmations di DB
        sqlx::query!(
            "UPDATE payments SET confirmations = $1 WHERE id = $2",
            confirmations as i32, payment.id
        ).execute(db).await?;

        // Cek apakah sudah mencapai threshold
        if confirmations >= config.confirmations_required as u64 {
            settle_payment(db, &payment, config).await?;
        }
    }
    Ok(())
}

async fn settle_payment(
    db: &PgPool,
    payment: &Payment,
    config: &BlockchainConfig,
) -> Result<()> {
    // 1. Ambil invoice
    let invoice = sqlx::query_as!(Invoice,
        "SELECT * FROM invoices WHERE id = $1", payment.invoice_id
    ).fetch_one(db).await?;

    // 2. Cek apakah amount cukup
    let new_invoice_status = if payment.amount_usdt >= invoice.amount_usdt {
        "paid"
    } else {
        "underpaid"
    };

    // 3. Update payment status
    sqlx::query!(
        "UPDATE payments SET status = 'confirmed', confirmed_at = NOW() WHERE id = $1",
        payment.id
    ).execute(db).await?;

    // 4. Update invoice status
    sqlx::query!(
        "UPDATE invoices SET status = $1, paid_at = NOW(), updated_at = NOW()
         WHERE id = $2",
        new_invoice_status, invoice.id
    ).execute(db).await?;

    tracing::info!(
        invoice_id = %invoice.id,
        tx_hash = %payment.tx_hash,
        amount = %payment.amount_usdt,
        status = new_invoice_status,
        "Invoice settled"
    );

    Ok(())
}
```

**Konfirmasi yang dibutuhkan (dari `system_settings`):**

| Mode | Key | Default | Alasan |
|---|---|---|---|
| Testnet | `payment_confirmations_testnet` | `1` | Testnet cepat, cukup 1 blok |
| Mainnet | `payment_confirmations_mainnet` | `12` | ~3 menit di ETH/BSC, cukup aman untuk USDT |

---

### 17.6 Payment Monitor State Machine

```
Invoice created (status: pending)
         │
         │ [Payment Monitor polling setiap 15 detik]
         │
         ├─ due_at terlewat? → status: expired  ──────────────┐
         │                                                    │
         ▼                                                    │
  Scanner menemukan TX Transfer                               │
  ke wallet_address invoice                                   │
         │                                                    │
         ▼                                                    │
  Simpan ke tabel payments                                    │
  status: confirming                                          │
         │                                                    │
         │ [Confirmer, tiap polling]                          │
         ▼                                                    │
  cek block confirmations:                                    │
  confirmations >= required?                                  │
         │                                                    │
   NO ───┤ (tunggu polling berikutnya)                        │
         │                                                    │
   YES ──►                                                    │
         │                                                    │
         ▼                                                    │
  amount_usdt >= invoice.amount_usdt?                        │
         │                                                    │
   YES → payment: confirmed                                   │
         invoice: paid ◄────────────────────────────────────┘
         publish: payment.event "invoice.paid"
         │
   NO  → payment: confirmed
         invoice: underpaid
         publish: payment.event "invoice.underpaid"
         (admin dapat membuat invoice baru untuk sisa kekurangan)
```

**Metric Payment Monitor:**

| Metric | Tipe | Label | Deskripsi |
|---|---|---|---|
| `payment_monitor_polls_total` | Counter | — | Total polling cycle |
| `payment_invoices_pending_gauge` | Gauge | chain, network | Invoice pending yang dimonitor |
| `payment_tx_detected_total` | Counter | chain, network | TX yang berhasil dideteksi |
| `payment_settled_total` | Counter | chain, network, status | Invoice yang di-settle (paid/underpaid) |
| `payment_scan_duration_ms` | Histogram | chain | Durasi scan per chain |
| `payment_rpc_errors_total` | Counter | chain | Error RPC per chain |

---

## 18. Fase 10 — Admin, Invoice & Payment System

### 📋 Fase 10 — Admin Panel + Invoice + Payment (Estimasi: 3–4 minggu)

#### Admin Service & UI

- [ ] Setup `admin-service` crate baru di workspace Cargo
- [ ] Implementasi Admin JWT auth (secret terpisah, role-based)
- [ ] Buat `AdminClaims` struct: `admin_id`, `role`, `exp`
- [ ] Implementasi `AdminAuthLayer` middleware (Axum)
- [ ] Implementasi `RoleGuard` middleware (check role per handler)
- [ ] Handler: `POST /admin/auth/login` → verify bcrypt + issue JWT
- [ ] Handler: `POST /admin/auth/logout` → invalidate session Redis
- [ ] Handler: `GET /admin/users` dengan pagination + search + filter
- [ ] Handler: `GET /admin/users/:id` → profil + bot list + invoice history
- [ ] Handler: `PATCH /admin/users/:id` → update status aktif/nonaktif
- [ ] Handler: `GET /admin/bots` → semua bot platform (paginated, filter)
- [ ] Handler: `POST /admin/bots/:id/force-stop` → kill bot task via broker
- [ ] Handler: `GET /admin/bots/stats` → statistik platform
- [ ] Audit log: semua aksi admin masuk ke tabel `audit_log`
- [ ] Setup `admin-ui` React app (port terpisah)
- [ ] Halaman: AdminDashboard, ManageUsers, ManageBots, ManageInvoices
- [ ] Halaman: SystemSettings (form konfigurasi blockchain)
- [ ] Integration test: admin login → akses endpoint → unauthorized jika role salah

#### System Settings

- [ ] Implementasi `system_settings` repository (`get`, `set`, `list`)
- [ ] Redis cache untuk settings dengan TTL 60 detik
- [ ] Handler: `GET /admin/settings` dan `PUT /admin/settings/:key`
- [ ] Handler: `GET /admin/settings/blockchain` (tampilkan semua blockchain config)
- [ ] Handler: `PUT /admin/settings/blockchain` (batch update)
- [ ] Seed migration `004_admin_invoice_payment.sql`:
  - [ ] `invoice_types` default (SUBSCRIPTION, BOT_USAGE, API_ACCESS, TOP_UP, PENALTY, CUSTOM)
  - [ ] `system_settings` default (semua RPC URL, USDT address, confirmations)
  - [ ] `payment_scan_checkpoints` awal per chain

#### HD Wallet & Invoice System

- [ ] Implementasi `HdWalletDeriver` di `shared/utils/hd_wallet.rs`
- [ ] Implementasi `derive_evm_address(index)` (BIP44 `m/44'/60'/0'/0/{index}`)
- [ ] Implementasi `derive_tron_address(index)` (BIP44 `m/44'/195'/0'/0/{index}`)
- [ ] Unit test: derive address sama untuk index yang sama, berbeda untuk index berbeda
- [ ] Setup `payment-service` crate baru
- [ ] Implementasi `create_invoice()`:
  - [ ] `nextval('invoice_wallet_index_seq')` → wallet_index
  - [ ] Derive wallet_address dari chain + index
  - [ ] Simpan ke DB, return invoice
- [ ] Implementasi `generate_invoice_number()` (format: `INV-YYYYMM-{seq:05}`)
- [ ] Handler admin: `POST /admin/invoices` (buat invoice untuk user)
- [ ] Handler admin: `POST /admin/invoices/:id/cancel`
- [ ] Handler admin: `GET /admin/invoices` (paginated, filter)
- [ ] Handler user: `GET /invoices` dan `GET /invoices/:id`
- [ ] Handler user: `GET /invoices/:id/payment` (status TX + confirmations)
- [ ] UI user: halaman Invoice list + detail + QR code wallet address
- [ ] Integration test: buat invoice → verify wallet_index unik dan address benar

#### Payment Monitor

- [ ] Setup `payment-monitor` crate baru
- [ ] Implementasi `BlockchainConfig::load_cached()` (DB + Redis cache 60s)
- [ ] Implementasi polling loop (Tokio interval 15 detik)
- [ ] Implementasi `expire_overdue_invoices()` (tiap tick)
- [ ] Implementasi `EvmScanner`:
  - [ ] `eth_blockNumber()` → dapatkan block terkini
  - [ ] `eth_getLogs()` dengan filter Transfer event + multi-wallet topics
  - [ ] `parse_evm_transfer_log()` + `normalize_usdt_amount()` (perhatikan decimals ETH=6 vs BSC=18)
  - [ ] Unit test: parse log dengan mock response
- [ ] Implementasi `TronScanner`:
  - [ ] `get_now_block()` → Tron API
  - [ ] `fetch_trc20_transfers()` via TronGrid `/v1/accounts/{addr}/transactions/trc20`
  - [ ] Filter by `contract_address` + `min_timestamp`
  - [ ] Unit test: mock response TronGrid
- [ ] Implementasi TX Matcher:
  - [ ] Match TX `to_address` dengan `wallet_address` invoice pending
  - [ ] Hindari duplikat: cek `UNIQUE(chain, tx_hash)` sebelum insert
  - [ ] Simpan ke tabel `payments` (status: confirming)
- [ ] Implementasi `Confirmer`:
  - [ ] Tiap polling: cek semua payments `confirming`
  - [ ] Hitung confirmations = `current_block - payment.block_number`
  - [ ] Bandingkan dengan `required_confirmations` dari system_settings
  - [ ] Jika cukup → panggil `settle_payment()`
- [ ] Implementasi `Settler`:
  - [ ] Update `payments.status = 'confirmed'`
  - [ ] Update `invoices.status = 'paid'` atau `'underpaid'`
  - [ ] Publish ke broker `[payment.event]`: `"invoice.paid"` / `"invoice.underpaid"`
- [ ] Test end-to-end (testnet):
  - [ ] Buat invoice chain BSC testnet
  - [ ] Transfer USDT BSC testnet ke wallet address
  - [ ] Verifikasi Payment Monitor mendeteksi TX dalam 15 detik
  - [ ] Verifikasi confirmations = 1 → invoice status = paid
- [ ] Implementasi semua metric Prometheus Payment Monitor
- [ ] Admin UI: halaman Payment Monitor (live view pending + confirming TX)
- [ ] Alert Grafana: `payment_rpc_errors_total > 5/min` → WARNING

#### Estimasi Tambahan Waktu Fase 10

| Sub-fase | Estimasi |
|---|---|
| Admin Service + UI | 1.5 minggu |
| System Settings | 3 hari |
| HD Wallet + Invoice System | 1 minggu |
| Payment Monitor (EVM + TRX) | 1 minggu |
| Integration Test + QA | 3 hari |
| **Total Fase 10** | **~3.5–4 minggu** |

### 📊 Timeline Lengkap (Updated v1.3.0)

| Fase | Deskripsi | Estimasi |
|---|---|---|
| Fase 0 | Persiapan & Setup | 1 minggu |
| Fase 1 | Core Infrastructure (Broker, Redis, DB) | 2 minggu |
| Fase 2 | API Gateway | 2 minggu |
| Fase 3 | Exchange Connector | 2 minggu |
| Fase 4 | Risk Service | 1 minggu |
| Fase 5 | Bot Service + Strategies | 3 minggu |
| Fase 6 | Data Service + UI | 2 minggu |
| Fase 7 | Monitoring & Hardening | 1 minggu |
| Fase 8 | Testing & QA | 1 minggu |
| Fase 9 | Deployment Production | 3–5 hari |
| **Fase 10** | **Admin Panel + Invoice + Payment Monitor** | **3.5–4 minggu** |
| **Total** | | **~19–20 minggu** |

---

### ADR-006: HD Wallet untuk Payment Address Derivation

**Keputusan:** Gunakan BIP44 HD Wallet derivation untuk menghasilkan satu wallet address unik per invoice.

**Alasan:**
- Deterministik — address bisa di-derive ulang kapan saja dari `wallet_index` tanpa menyimpan private key per invoice
- Satu master seed → unlimited invoice wallet → tidak perlu provisioning key baru
- Standard industri (BIP32/BIP44) dengan library Rust yang stabil (`bip32`, `k256`)
- Mendukung multi-chain dari satu mnemonic (ETH/BSC path 60, TRX path 195)

**Trade-off:**
- Kehilangan mnemonic master = kehilangan akses ke semua dana. Wajib backup offline + HSM di production
- Scanner harus polling — tidak ada push notifikasi dari blockchain (trade-off yang diterima)

**Mitigasi:**
- Mnemonic disimpan di secret manager (Vault/AWS Secrets Manager), tidak di env file production
- `wallet_index` disimpan di DB → address selalu bisa di-re-derive jika dibutuhkan
- Sweep otomatis dana dari wallet invoice ke hot wallet setelah confirmed

---

### ADR-007: eth_getLogs vs Block-by-Block Scan untuk EVM

**Keputusan:** Gunakan `eth_getLogs` dengan multi-topic filter untuk scan semua wallet invoice pending sekaligus.

**Alasan:**
- Satu RPC call untuk scan 3000 blok × N wallet address sekaligus → sangat efisien
- `eth_getLogs` sudah dioptimasi di semua EVM node (Geth/Erigon) dengan bloom filter
- Scan blok satu per satu = 3000 RPC calls vs 1 call dengan eth_getLogs

**Trade-off:**
- Beberapa RPC provider membatasi `fromBlock-toBlock` range dan jumlah topic filter
- Solusi: jika range terlalu besar, bagi menjadi beberapa batch (1000 blok per call)

---

### ADR-008: TronGrid REST API untuk TRX Scanner

**Keputusan:** Gunakan TronGrid REST API (`/v1/accounts/{addr}/transactions/trc20`) untuk TRX, bukan scan blok raw.

**Alasan:**
- Tron raw block scan (`wallet/getblockbynum`) tidak efisien untuk 3000 blok (~9000 transaksi per blok)
- TronGrid menyediakan filter per `contract_address` dan `min_timestamp` yang cukup untuk keperluan ini
- Equivalent fungsinya dengan `eth_getLogs` di EVM

**Trade-off:**
- Ketergantungan pada TronGrid API (pihak ketiga) — bisa fallback ke node Tron sendiri
- Rate limit TronGrid free tier (50 req/detik) — cukup untuk skala awal

---

*Dokumen ini adalah referensi engineering utama. Update setiap kali ada perubahan arsitektur signifikan.*

**Terakhir diupdate:** 2024 (v1.3.0 — Admin Panel, Invoice, Payment Monitor)  
**Penulis:** Engineering Team  
**Review berikutnya:** Sebelum Fase 10
