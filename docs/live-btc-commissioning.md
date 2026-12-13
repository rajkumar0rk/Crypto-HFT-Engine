# BTC live commissioning

This is the same Crypto-HFT-Engine application and collector. The existing Demo service and five-lot configuration are unchanged. A second private Unix datagram socket delivers only BTC production signals; the service never starts an additional WebSocket feed.

## Configuration
- Asset BTCUSD, one lot (verified against the production contract), minimum $10 available dedicated USD API wallet, capped $10 strategy allocation, isolated 10x.
- Original 100-point entry / 25-point exit predicates.
- Existing bounded IOC order builder; preview includes provisional mark-triggered bracket stop. A live mark and exchange liquidation/stop verification are still needed before real execution.
- Production URL is pinned to https://api.india.delta.exchange. The default commissioning build supports GET only. A separate opt-in `live-orders` build contains the BTC IOC writer and journal owner; it is deployed separately by the candidate staging and read-only cutover workflows, with execution disabled.
- The collector deployment packages and installs the read-only systemd unit and dashboard. Set up a dedicated isolated account and a separate read-only API key in the private environment file `~/.config/crypto-hft-engine/live-btc.env` (0600). Variables: HFT_LIVE_ACCOUNT_ID, HFT_LIVE_API_KEY, HFT_LIVE_API_SECRET. Never paste credentials into chat or commit them.
- The product and wallet must report USD units explicitly; another settlement currency fails closed until supported. The account must be flat with no open orders and auto-topup disabled.
- The service emits `public/live-btc.json` and private `data/live-btc/last-candidate.json`. Actual trade counts and P&L remain null; previews are not fills.
- HFT_LIVE_WRITE=NO is mandatory for commissioning. The original commissioning build contains no POST implementation. The installed production candidate does contain the writer, but its read-only cutover unit explicitly forces HFT_LIVE_WRITE=NO at launch. Keep this guard in place pending live protection review.

## Commissioning steps
1. Build collector and live-btc-execution binary with the existing testnet-execution dependency feature; verify tests and separate IPC.
2. Install the collector update using existing checkpoint-only deployment, preserving Demo and paper history.
3. Install the read-only unit and validate product, account, leverage, wallet, and fresh BTC signals.
4. The opt-in owner implements single-lot IOC submission, durable pending ownership, terminal order and fill reconciliation, protective-stop verification and reduce-only emergency exit, exact posted USD wallet cashflow reconciliation, and a proposed $1 daily realized-loss entry halt. The bracket is planned with a $1 loss budget including estimated fees and slippage, not a guaranteed loss cap. Confirmed execution ownership is now independent of delayed fee history. The durable two-leg deferred queue blocks fresh entries, not exits. Native stop recovery matches the durably recorded exchange stop ID, including a cancelled zero-fill IOC exit racing the stop. An entry and stop that both fill before the stop ID can be observed may be reconciled only with unique exact bracket history, an independently verified flat position with no residual orders, a matching terminal receipt and complete fill evidence. This discovery path halts for manual review before re-entry. Ambiguous evidence and unverified live response schemas remain activation blockers. Never infer fills or resubmit unknown orders.
5. Review real-account product, account and stop responses, prove recovery and execution/accounting integration, then separately approve activation. Never enable real orders merely by changing the base URL on the Demo executor.

## Verified commissioning evidence — 2026-12-13
- [Candidate staging](https://github.com/rajkumar0rk/Crypto-HFT-Engine/actions/runs/49097499312): offline tests, checksum, non-executable staging passed.
- [Read-only cutover](https://github.com/rajkumar0rk/Crypto-HFT-Engine/actions/runs/49099155714): installed candidate checksum, running process environment, account and fresh signals, unchanged Demo/collector PIDs passed.
- [GET-only account audit](https://github.com/rajkumar0rk/Crypto-HFT-Engine/actions/runs/49099420310): BTC contract, USD settlement asset, account isolation, leverage, flat/no residual orders, wallet precision, minimum available balance, public mark field and fill/order-history/wallet-transaction response envelopes passed. All three history queries returned empty rows in the observed window.
- These checks do not establish nonempty production order/fill/stop receipt compatibility, live mark/stop protection at submission, liquidation boundary, or actual posted P&L. No production orders were submitted by the audit. Keep runtime authorization disabled; do not claim production execution validation or activation complete from these checks.

## Environment configuration (candidate; requires a tested deployment)
The Rust candidate parses immutable integer configuration once at startup. No environment parsing or extra network requests are performed for configuration on each signal. Defaults retain the original behavior.

```env
HFT_LIVE_CAPITAL_USD=10
HFT_LIVE_LEVERAGE=10
HFT_LIVE_LOTS=1
HFT_LIVE_MARGIN_MODE=isolated
HFT_LIVE_ENTRY_GAP=100
HFT_LIVE_EXIT_GAP=25
HFT_LIVE_DAILY_LOSS_USD=1
```

Supported capital $1–$1,000; leverage 1–10x (must match the exchange; no automatic leverage write); entry gap 1–10,000 points; exit gap nonnegative and less than entry; daily loss greater than zero and no more than capital. One to five lots are supported by the candidate, bounded by the existing receipt validators. Isolated remains required. Partial IOC entries/exits use actual filled quantity; entry and exit receipt legs are retained until the entire position closes. Missing or ambiguous exchange protection halts new entries. Terminal partial native stops are recovered only from a known stop ID, matching fills and independently observed smaller position. Residual exposure enters the existing reduce-only recovery path with new entries halted; ambiguous or nonterminal exposure still requires manual review. Cross margin is not supported. Per-trade planned risk remains $1, distinct from the daily loss halt. Configuration changes require a reconciled flat journal and verified account at startup; preserve journal, baseline and prior halt. No live service deployment or activation is performed by this change.

Staging workflow is manual-only and accepts a fresh read-only or live service snapshot. It verifies the existing process, on-disk binary hash and Demo/collector PIDs remain unchanged, and copies the candidate into a non-executable staged directory. Staging does not authorize or restart trading. The legacy read-only cutover workflow is not an upgrade procedure for an armed service with a durable live journal.
