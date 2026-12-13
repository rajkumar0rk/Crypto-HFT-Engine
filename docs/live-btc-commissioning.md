# BTC live commissioning

This is the same Crypto-HFT-Engine application and collector. The existing Demo service and five-lot configuration are unchanged. A second private Unix datagram socket delivers only BTC production signals; the service never starts an additional WebSocket feed.

## Configuration
- Asset BTCUSD, one lot (verified against the production contract), minimum $10 available dedicated USD API wallet, capped $10 strategy allocation, isolated 10x.
- Original 100-point entry / 25-point exit predicates.
- Existing bounded IOC order builder; preview includes provisional mark-triggered bracket stop. A live mark and exchange liquidation/stop verification are still needed before real execution.
- Production URL is pinned to https://api.india.delta.exchange. The default commissioning build supports GET only. A separate opt-in `live-orders` build contains the BTC IOC writer and journal owner; it is not deployed by the commissioning workflow.
- The collector deployment packages and installs the read-only systemd unit and dashboard. Set up a dedicated isolated account and a separate read-only API key in the private environment file `~/.config/crypto-hft-engine/live-btc.env` (0600). Variables: HFT_LIVE_ACCOUNT_ID, HFT_LIVE_API_KEY, HFT_LIVE_API_SECRET. Never paste credentials into chat or commit them.
- The product and wallet must report USD units explicitly; another settlement currency fails closed until supported. The account must be flat with no open orders and auto-topup disabled.
- The service emits `public/live-btc.json` and private `data/live-btc/last-candidate.json`. Actual trade counts and P&L remain null; previews are not fills.
- HFT_LIVE_WRITE=NO is mandatory for commissioning. Even if a different flag is supplied, the deployed commissioning binary cannot send a POST. Do not deploy the opt-in writer until its account-specific verification and live protection are reviewed.

## Commissioning steps
1. Build collector and live-btc-execution binary with the existing testnet-execution dependency feature; verify tests and separate IPC.
2. Install the collector update using existing checkpoint-only deployment, preserving Demo and paper history.
3. Install the read-only unit and validate product, account, leverage, wallet, and fresh BTC signals.
4. The opt-in owner implements single-lot IOC submission, durable pending ownership, terminal order and fill reconciliation, protective-stop verification and reduce-only emergency exit, exact posted USD wallet cashflow reconciliation, and a proposed $1 daily realized-loss entry halt. The bracket is planned with a $1 loss budget including estimated fees and slippage, not a guaranteed loss cap. Confirmed execution ownership is now independent of delayed fee history. The durable two-leg deferred queue blocks fresh entries, not exits. Native stop recovery matches the durably recorded exchange stop ID, including a cancelled zero-fill IOC exit racing the stop. An entry and stop that both fill before the stop ID can be observed may be reconciled only with unique exact bracket history, an independently verified flat position with no residual orders, a matching terminal receipt and complete fill evidence. This discovery path halts for manual review before re-entry. Ambiguous evidence and unverified live response schemas remain activation blockers. Never infer fills or resubmit unknown orders.
5. Review real-account product, account and stop responses, prove recovery and execution/accounting integration, then separately approve activation. Never enable real orders merely by changing the base URL on the Demo executor.
