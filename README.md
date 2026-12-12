# Crypto-HFT-Engine

BTC-only public market data and low-latency convergence research, written in Rust. **Read-only: no private API keys, order submission, or claimed paper fills.**

## Run
Requires Rust 1.85+ and network access to production public WebSockets.

```sh
cargo test
cargo build --release
mkdir -p data
./target/release/crypto-hft-engine capture data/btc.ticks 1000000
./target/release/crypto-hft-engine replay data/btc.ticks
./target/release/crypto-hft-engine bench 1000000
```

Capture creates a new file only; Ctrl+C drains the bounded journal queue and flushes. Default maximum is 10 million records (~580 MB plus header). A full queue terminates the run rather than silently dropping events. Use external process supervision and disk quotas; capture does not rotate files automatically. Journals from separate runs have distinct monotonic time origins and must not be concatenated.

## Design
- One Tokio runtime thread, three public WebSockets, and one buffered journal writer thread.
- BTCUSD Delta India L1, BTCUSDT Binance USD-M book ticker, BTCUSDT Bybit linear L1. No candles or REST polling.
- Fixed-point micro-price units, native venue size units scaled by 1e8 (Delta contracts are NOT BTC quantities).
- Local monotonic nanosecond receive timestamps, source timestamps normalized to ns, fixed-size 58-byte records, deterministic replay in journal order.
- Fixed three-slot quote state; no per-event core allocations; bounded event/journal queues; stale quote and inter-feed skew rejection; invalidate on disconnect; exponential reconnect backoff.
- Core latency benchmark excludes sockets, TLS, decoding, queueing and disk; actual end-to-end latency and RSS must be measured on target hardware.

## Research signal
The two reference-vs-Delta directional convergence detectors compare reference bid/ask with the executable Delta side and subtract assumed round-trip fees and a cost buffer. They do not predict or guarantee convergence, and candidate counts are NOT trade counts. Signals are disabled by default because USD and USDT differ.

For a controlled hypothesis only, use explicit conversion and expected basis (micro-USD):
```sh
HFT_USDT_USD=1.0 HFT_BASIS_MICRO_USD=0 HFT_FEE_PPM=1180 HFT_EXTRA_COST_PPM=100 ./target/release/crypto-hft-engine replay data/btc.ticks
```
The 1180 ppm is an assumed 0.05% taker fee per side plus 18% GST; verify current account rates. No Scalper Offer assumed. Funding, actual depth, dynamic FX/basis, fill latency, execution and liquidation are not modeled. Static FX is not suitable for automated live decisions. Source sequence numbers are not assumed contiguous on L1.

## Official protocol references
- https://docs.delta.exchange/ (ob_l1, new public endpoint; published 100 ms interval)
- https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Individual-Symbol-Book-Ticker-Streams
- https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook

## Milestones
- M1-M3: first implementation of public L1 adapters, normalized recording, top-of-book state.
- M4-M6: synthetic core benchmark, quote replay, two fee-aware convergence signal detectors implemented initially.
- Pending: CI/live protocol smoke verification, lockfile, raw trade ticks and full depth with sequence recovery, persistent UTC anchors, end-to-end histograms, dynamic FX/basis, more strategies, fill simulator with latency/depth/funding/fees, risk and authenticated execution (disabled until separately validated), dashboard and production resource benchmark.


## Additional research commands (v0.2)
```sh
# Explicit static FX assumption is for research only.
HFT_USDT_USD=1.0 ./target/release/crypto-hft-engine live-paper data/live.ticks 100000
HFT_USDT_USD=1.0 ./target/release/crypto-hft-engine paper data/live.ticks
./target/release/crypto-hft-engine raw-capture data/raw.ticks 60
```
Paper execution models a future Delta L1 quote after assumed 100ms order latency, IOC size check, adverse 50 ppm slippage, full assumed taker fees, 1x $100 capital cap, one 0.001 BTC lot, 5s target hold, stop/take trigger, loss cap and trade-count cap. No instant signal-price fills. Disconnect cancels pending entry; open positions remain unresolved until a subsequent executable quote. Closed P&L excludes unresolved inventory and funding. No maker fills or exchange liquidation are modeled. These are explicitly unvalidated research defaults.

Optional raw recorder preserves received text frames from Delta depth/trades/quotes/funding/index, Binance depth/book ticker/aggregate trades/mark price and Bybit depth/trades/ticker. Binance aggregate trades are not individual matching-engine fills. Raw format: 8-byte HFTRAW01 magic, u64 UTC epoch anchor, then u8 source (0 Delta,1 Binance public,2 Binance market,3 Bybit), u64 local monotonic ns, u32 length, payload (little endian). Zero-length frame denotes a disconnect. Delta depth checks consecutive sequence and CRC32; any failure reconnects and starts with a new snapshot. Binance and Bybit raw depth reconstruction is not yet implemented. Recorder is bounded to 512 MiB and 64 frames per queue; no automatic deletion or retention. Raw data is not yet ingested into paper replay.

Feature module computes L1 imbalance, microprice offset, best-level order flow imbalance, quote momentum and fresh Binance/Bybit consensus; these are research features, not separately tested strategy P&Ls. No authenticated orders or maker queue simulation. A sample systemd unit with a 256 MiB memory cap and 80% CPU quota is provided; review disk capacity and binary installation before enabling. It stops at the record cap instead of restarting indefinitely.

### Strategy selection and raw conversion

`HFT_STRATEGY` selects one independent paper hypothesis: convergence (default), consensus, imbalance, microprice, orderflow, momentum. Non-convergence thresholds are research defaults and have no demonstrated expectancy. Each paper run has one position at most. Set HFT_CAPITAL_USD, HFT_LOTS, HFT_LATENCY_MS (must remain below the 500ms entry timeout), HFT_HOLD_MS and HFT_SLIP_PPM for sensitivity tests. Default costs are charged even for directional feature hypotheses.

```sh
./target/release/crypto-hft-engine raw-to-l1 data/raw.ticks data/converted.ticks
HFT_STRATEGY=imbalance ./target/release/crypto-hft-engine paper data/converted.ticks
```

Raw conversion reads only valid L1 quotes plus disconnect markers; raw trade, depth and funding data are retained for subsequent research, not yet consumed by the simulator. Historical raw files without Bybit L1 subscriptions will lack Bybit L1 quotes. Converted journals do not retain the raw UTC anchor, so preserve the source file.

### Dashboard and latency metrics

Set HFT_STATUS_PATH to an independent JSON file in an existing directory. Live capture sends status snapshots to the existing journal writer every 10 seconds, while replay writes a final snapshot. No HTTP server runs in the hot path.

```sh
mkdir -p data
cp dashboard/index.html data/index.html
HFT_STATUS_PATH=data/status.json HFT_STRATEGY=imbalance ./target/release/crypto-hft-engine live-paper data/monitor.ticks 100000
# Optional separate local process; never expose to the public internet:
# python3 -m http.server 8080 --bind 127.0.0.1 --directory data
```

Status includes approximate power-of-two core and ingress latency percentiles. Ingress means userspace frame delivery to core entry, not exchange-to-host delay. Dashboard polls every three seconds and marks running status stale after 25 seconds. Public smoke workflow separately verifies real quote delivery and raw capture (may fail due to GitHub runner geographic restrictions). CI measures synthetic core process RSS with GNU time. Neither is a substitute for target VPS soak testing.

### Versioned journals and deployment package

New L1 files use HFTL1V02 magic plus an eight-byte UTC nanosecond anchor followed by the unchanged 58-byte event records. Legacy HFTL1V01 journals remain readable. Raw conversion now preserves the source anchor. This timestamp mapping is a local wall-clock approximation, not proof of exchange-to-host latency.

CI packages a Linux x86_64 binary, SHA256 checksum, service unit, install script and dashboard. Extract the artifact, then run install.sh as root only on the intended VPS. Installation never starts a service automatically. The optional read-only service rotates approximately 58MB quote segments and stops before exceeding a 512MiB data directory budget or falling below 1GiB free disk space. No retention deletion is enabled. Do not use it on a shared live trading VPS without measuring contention first.

Timed capture: `crypto-hft-engine capture PATH MAX_RECORDS SECONDS` exits normally at either limit. Raw ingress/disk queues apply bounded async backpressure (2s timeout); a prolonged stall fails the session visibly. The normalized hot path retains fail-fast bounded queues. No lossless claim is made about exchange-side buffering or frames not yet received by userspace.

### Trade-aware raw paper replay

`raw-paper RAW_FILE [SETTLEMENT_CSV]` reads received Delta trade prints and L1 quotes from the three venues. With no HFT_USDT_USD override it consumes the Delta .DEUSDTUSD index and disables cross-currency entries on stale (15s) or missing index data. Index is not an executable conversion quote. Static basis still applies.

Set HFT_MAKER_FEE_PPM explicitly to enable a one-lot maker entry, taker exit hypothesis. Post-only limit is chosen from the last observed Delta quote, rejected if it is no longer at the same best price at modeled arrival. The model waits for opposite-aggressor prints at the limit to consume all displayed size ahead plus one lot; no quote-touch fills, no cancellation credit, no trade-through inference. Exchange trade time must exceed arrival UTC estimate plus 50ms guard. This is an intentionally conservative approximate FIFO model; exact queue position, cancellation latency, hidden liquidity, exchange clock offset and actual fills remain unknown. Maker order lifetime uses existing 500ms timeout. A raw trade print's buyer role is interpreted per Delta documentation.

Optional settlement file: headerless CSV `utc_epoch_nanoseconds,signed_rate_ppm,mark_price_usd`, strictly ascending, externally verified realized settlement inputs only. Positive rate means longs pay. Cash flows apply to open positions at settlement and enter realized P&L upon exit. No settlement coverage is assumed when the file is absent; predicted funding rates are never treated as settled. Validate coverage separately. This is a historical research model only.

```sh
HFT_STRATEGY=convergence HFT_MAKER_FEE_PPM=236 ./target/release/crypto-hft-engine raw-paper data/raw.ticks
./target/release/crypto-hft-engine raw-paper data/raw.ticks data/verified-funding.csv
```

Fee above is an illustrative research input, not a verified current account rate. All strategy signals remain unvalidated.

Two additional selectable hypotheses: `leadlag` requires a reference quote move in the same direction as a fee-filtered executable spread; `spread-reversion` uses a causal, 1-second-sampled EWMA reference basis with 60 samples warm-up and cost threshold. Both are directional Delta-only hypotheses, not riskless two-leg arbitrage. The spread baseline resets on disconnect. Raw replay supports these with dynamic FX.

### Optional isolated authenticated testnet adapter

Build separately: `cargo build --release --features testnet-execution --bin delta-testnet`.
The main capture binary never uses the adapter and has no production order-writing mode. Endpoint is hard-coded to Delta India testnet. Credentials are supplied only via HFT_TESTNET_API_KEY and HFT_TESTNET_API_SECRET; do not put them in GitHub or logs. Read commands are open and reconcile. Explicit manual testnet writes require HFT_TESTNET_WRITE=YES, a one-lot BTCUSD price-bounded limit order, and a new durable audit file. A maker order may rest until explicitly cancelled; IOC may partially fill. A timeout is an unknown outcome, never retried automatically; reconcile via client order ID. No automatic strategy-to-order routing is enabled. Account-specific authentication, balances, position reconciliation, fills, exchange risk controls and testnet order lifecycle must be validated with separate testnet credentials before any production adapter is considered.

The optional testnet adapter CI uses Rust 1.88+ for its HTTP dependency tree; the default data engine continues to build with Rust 1.85. No authenticated calls are made in CI.

`live-raw-paper PATH [SECONDS]` uses the same trade-aware simulation as raw replay while recording actual public data, including dynamic FX and optional one-lot maker entries. It remains simulation-only, and does not estimate or apply live funding settlements. The combined raw parser is outside the normalized L1 fast path; benchmark its CPU/RAM independently. An interrupted or overloaded session can terminate with an explicit error; keep the original raw file for audit.

Raw-only hypotheses: `trade-leadlag` compares consecutive reference trade prices and requires a fresh fee-aware executable quote spread in the same direction; `spot-basis` compares Delta BTC index and executable perpetual quotes, using the configured basis offset. These are single-leg directional research, not guaranteed spot/futures or latency arbitrage. Raw parser counts funding publications, not realized funding settlements. The BTC research soak workflow runs a 120s L1 capture, 60s raw capture and all ten hypotheses in taker and maker modes. No strategy profitability is assumed. True multi-venue hedged funding arbitrage and simultaneous two-sided market making remain separate execution models, not implemented as fake one-leg substitutes.

Raw ingress reserves bounded queue capacity before reading a websocket frame. Timestamping and enqueue then happen without an await, preserving userspace receive order even under backpressure. The writer rejects any regression rather than changing timestamps. Kernel/exchange arrival times are not inferred.

`HFT_STRATEGY=market-making HFT_MAKER_FEE_PPM=236` enables a separate two-sided raw paper simulator. It quotes one lot on each side only when estimated spread exceeds both maker commissions plus buffer, reserves capital for both orders, models both original post-only prices at arrival, requires trade-print depletion of queue ahead on each side, permits the remaining opposite order to close inventory, and falls back to a delayed taker exit after modeled cancellation. A Delta gap with outstanding orders/inventory invalidates the simulation rather than assuming a fill or cancellation. Initial pair acceptance is an explicitly narrow simultaneous-arrival simulation; actual venue acknowledgments, cancel races, hidden liquidity and exchange queue position are not established. This is not live order routing. Set capital sufficient for both order reserves; no returns are guaranteed.

The BTC spot reference also accepts the documented BTCUSD ticker spot-price field as a fallback; excess sub-micro-USD precision in index values is truncated for reference calculations only. Funding publication coverage remains subject to the source feed and is not equivalent to realized funding.

### Shared VPS deployment (BTC research only)

The first-deployment workflow is guarded by exact host name delta-demo-trading, x86_64, user systemd linger, available RAM/load/disk and absence of any existing project installation. It builds on Ubuntu 22.04 for older glibc compatibility, verifies checksums, pilots all three production public feeds, then installs three unprivileged user services under ~/.local/share/crypto-hft-engine. No sudo, exchange credentials, testnet adapter, or production orders. Existing trading units are not modified. Re-deployment refuses to overwrite an existing installation.

The collector uses a single set of production connections, rotating 120-second raw segments. Each completed segment feeds 21 independent sequential paper configurations (ten taker and ten maker-entry configurations plus two-sided market making). Each segment starts a fresh simulated account, with unresolved inventory reported rather than silently credited as profit. This is periodic paper replay, not continuous live order state across segment boundaries. There are reconnect gaps between segments. Default research capital $100 per directional model, $200 for market making; taker 1180 ppm round trip, maker-entry fee 236 ppm, latency 100ms, adverse slip 50 ppm. Fees are model assumptions; realized funding settlements are not supplied.

Capture/worker/dashboard resource caps are respectively 55%/35%/5% of one CPU and 192/128/48 MiB. Raw history is losslessly gzip-compressed after replay and SHA256 identity verification. No historical data expiration/deletion: collector stops before 8 GiB data budget or 4 GiB free disk floor (with extra workspace reservation). Capture pauses when memory or load crosses guards. Failed sessions are preserved. Latest dashboard binds only to 127.0.0.1:18765. Access through an SSH tunnel, not a public listener. Data is under ~/.local/share/crypto-hft-engine/data.

### Continuous tick paper upgrade

`live-portfolio DATA_DIR STATUS_PATH [ROTATE_SECONDS] [DURATION_SECONDS]` decodes each raw production frame once into a typed event and fans it out to 21 independent simulation lanes (10 taker, 10 maker-entry, 1 two-sided). Four WebSocket connections across three venues; no duplicate per-strategy feeds. The portfolio and monotonic clock remain alive when the asynchronous writer rotates raw files every 120 seconds or 128 MiB. Each raw file retains the same process UTC anchor and global monotonic timestamps. A separate low-priority worker verifies lossless gzip archives. No historical deletion. The latest dashboard updates every 2 seconds and indicates stale data, session identity, freshness and evaluation latency percentiles. This measures userspace evaluation, not exchange order latency.

Risk/account state is preserved across rotations, not across process restarts. A new process starts a clearly labeled new run; previous final status and journals remain separate. The continuous service does not automatically restart after a crash or storage exhaustion. Existing 100-closed-trade and $10 loss/drawdown caps are cumulative per lane/run (not daily resets), so individual lanes can halt while collection continues. Actual funding settlements and real order execution are absent. The upgrade workflow pilots short rotations before stopping only the two HFT units, keeps the old release for rollback, and verifies real production rotation without resetting counters. CPU caps 75% + 20% + 5% of one core; RAM caps 224 + 128 + 48 MiB. No changes to other applications.

### Durable restart recovery and scheduled paper funding

The resilience upgrade stores full 21-lane state, indicators, positions, pending orders, risk counters and original UTC anchor in a versioned checkpoint every two seconds. The writer syncs corresponding raw events first, commits a cursor with the checkpoint atomically, and recovers subsequent recorded complete frames from raw or gzip segments. Truncated terminal frames are explicitly reported, never converted into fills. A process restart preserves the portfolio and uses a new recording-run directory with its original anchor; unknown downtime cancels pending directional entries, forces existing directional positions to exit on a fresh executable quote with modeled latency, and invalidates ambiguous market-maker inventory. No invented fills during downtime. The initial upgrade replays the legacy run and compares its final report before continuing. The service restarts on failure with bounded retries, never resets accounts on corrupt or missing recovery input. Storage caps remain deliberate. A failed migration stops instead of starting an old resetting engine.

The paper funding model activates prospectively at the upgrade, follows BTCUSD next funding realization/interval when available (documented eight-hour UTC schedule as fallback), and calculates a paper funding charge at the boundary using only fresh previously received Delta rate and mark observations. Rates are percentage units converted to ppm. Missing or ambiguous exposed settlements are counted per lane, and flat boundaries are counted separately. These are estimates for hypothetical positions, not actual exchange settlements. Existing realized P&L is not retroactively changed; the pre-upgrade epoch remains without verified settlement coverage. Verified external settlement CSV remains supported by single-strategy raw replay. Funding coverage and actual execution cannot be certified from public feeds. The dashboard reports cumulative risk halt status, modeled funding and missing events. Profitability is an empirical outcome, not a deployment criterion.

### Retired research configurations / single candidate

The 21 original configurations are retired, never deleted or reactivated. Historical account reports remain in the durable checkpoint and a private cutover backup. Pending entries cancel, any known directional inventory exits only at a fresh valid quote, and ambiguous market-making inventory is retained as unresolved. Live collection, archival, HTTPS, and recovery remain operational.

The new candidate is `cross-impact-ols-1s`, an L1 adaptation of Albers, Cucuringu, Howison and Shestopaloff (2022), DOI 10.1080/1350486X.2022.2080083. Use causal 500ms returns and queue imbalance at Delta, Binance, Bybit; evaluate at most every 500ms on valid Delta quotes; train one fixed linear forecast on 60% of elapsed chronological data, purge labels crossing the split, test untouched final 40%. Simulate entry after 100ms, exit after one second holding plus 100ms modeled latency, first valid executable Delta quote with one-lot depth on both sides. Missed entries rejected, missing exit or feed gap explicitly unresolved. Normal taker fees 590ppm per side including GST, adverse slippage 50ppm/side, double-slip stress, conditional zero closing-fee sensitivity. One nonoverlapping position. No parameter search, no guaranteed profit. The model's directional forecast must exceed spread, commissions, slippage and a fixed 1bp buffer.

`research-crossimpact DATA_DIR REPORT_PATH` streams completed archived journals with gaps and original UTC anchors, builds causal samples, runs a fixed chronological holdout, reports coefficients and realized simulated net/gross/fees, R2, and coverage. An approved model requires at least seven days span, three six-hour training days, at least 10,000 labels, 100 holdout trades, three six-hour profitable holdout days, all traded test days profitable under normal fees and doubled slippage, no unresolved fills, drawdown below $10. No promotion-dependent approval. A candidate failing the gate stays disabled. Even a passing report does not automatically activate it: separately review and copy the validated model to the private data/crossimpact-approved.json, then restart. New live paper entries after the held-out period only. No real orders. Full L2 reproduction, actual execution, and guaranteed profitability are not claimed.

### Experimental paper gate (supersedes seven-day activation requirement)
Three separate candidates: cross-impact (500ms features, 1s hold), Cont-style aggregated depth-normalized order-flow imbalance (5s features, 15s hold), and aggressive signed trade-volume flow (60s features, 60s hold, inspired by https://link.springer.com/article/10.1007/s42521-023-00095-9). All are adaptations, not paper replications. Independent fits, fees, risk, and results; no old strategy reactivation. Initial chronological 60/40 test uses the latest 30 completed archives, at least 200 training and 100 holdout labels, no unresolved selected trades, nonnegative normal-fee and double-slip P&L, drawdown below $10. Zero selected trades permits exploratory paper observation, not validated expectancy. Seven days and 100 profitable-validation trades remain a separate reliability standard, not a paper activation gate. No real orders. Model coefficients are frozen after initial training and live orders must still cover modeled costs. Evaluation and signal counts expose why no trades occur. No guaranteed profitability.

### Expanded directional research families
Seven additional independent fitted candidates: five-level OFI (verified Delta sequence/CRC depth), FX-adjusted cross-exchange statistical basis, liquidity sweep reversal and vacuum breakout proxies using actual observed depth and trades, momentum continuation, mean reversion and trading-range/volatility breakout. Their windows and holds are predeclared research settings, not optimized results. Breakout and directional reversal constraints are enforced separately. Normal and conditional promo fees are tested separately; experimental activation still requires the initial gate. Existing model coefficients and accounts are never overwritten. Market making, VPIN, ETH cross-asset, executable spot-futures and funding arbitrage are separate work: do not relabel a directional prediction as a two-leg arbitrage. See Xu et al. arXiv:1907.06230, intraday return predictability (S1062940822000833), Corbet et al. (S1544612319300315).


### Dislocation/convergence paper V2 — S1–S10, taker and maker-entry

The twenty independent BTCUSD forward paper configurations now use observable cross-venue dislocations rather than a fitted future-return predictor. The original BTC/ETH Lead-Lag B and authenticated Demo execution are unchanged. The legacy forecast accounts are retained in each row's `legacy_forecast` report and the private durable checkpoint. Old open inventory is retired on a fresh executable quote; unresolved old inventory blocks the corresponding new lane. V2 results start at zero once per migrated lane and persist across restart.

- S1 cross-impact: both reference markets lead Delta in the same direction.
- S2 L1 OFI: directional Binance/Bybit quote flow and reference book imbalance corroborate lag.
- S3 signed trade flow: actual signed Binance aggregate trades and Bybit public trades corroborate lag.
- S4 multi-level OFI: at least three of five Delta depth levels corroborate the observed dislocation alongside reference L1 pressure.
- S5 statistical spread: prior-basis deviation exceeds two standard deviations.
- S6 liquidity sweep reversal: Delta signed flow, depleted consumed-side depth and a move against stable reference markets.
- S7 liquidity vacuum: reference movement, Delta lag and depleted target-side depth.
- S8 momentum continuation: directional reference returns with Delta lag.
- S9 mean reversion: Delta overreaction against relatively stable references.
- S10 volatility breakout: reference break of its prior range with Delta lag.

All use synchronized fresh quotes, the observed .DEUSDTUSD conversion, a 120-second strictly prior basis window (minimum 60 samples, sampled once per second), and a fresh funding schedule. Entry targets use conservative reference bid/ask prices adjusted for basis and 1 bp residual convergence. They must cover modeled taker 5.9 bp/side or maker-entry 2.36 bp plus taker exit, 0.5 bp slippage per marketable side, and at least 1 bp additional expected edge. Reference consensus is limited to 5 bp disagreement. Entry decisions are evaluated at most every 50 ms; risk/exit checks run on valid Delta quotes. Taker entries simulate a 100 ms arrival and a 5 bp IOC limit; maker entries require actual trade-print queue consumption with simulated cancellation latency. Exits are triggered by convergence, reference invalidation/staleness, funding proximity, 25 bp net adverse stop or the strategy's original maximum hold, then use a later executable bid/ask after modeled latency. No fabricated terminal fill. These are initial research defaults, not tuned or validated parameters. Model quantity remains the existing one-lot BTC paper quantity and capital $100.

`cargo run --release --features testnet-execution --bin crypto-hft-engine -- replay-dislocations DATA_DIR REPORT_PATH 30` replays all twenty configurations chronologically on the selected latest verified raw archives. The report includes raw coverage, gaps, signed reference trades, FX and depth/funding observations; the SHA256 of each decompressed archive is verified. Historical raw coverage ends before the checkpoint-only collector period unless new raw data has been recorded. No claim of profitability or real execution. The existing strategy deployment and journal formats are preserved; no Demo order permissions are added.
