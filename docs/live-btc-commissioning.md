# BTC live commissioning

This is the same Crypto-HFT-Engine application and collector. The existing Demo service and five-lot configuration are unchanged. A second private Unix datagram socket delivers only BTC production signals; the service never starts an additional WebSocket feed.

## Configuration
- Asset BTCUSD, one lot (verified against the production contract), $10 maximum dedicated USD API wallet, isolated 10x.
- Original 100-point entry / 25-point exit predicates.
- Existing bounded IOC order builder; preview includes provisional mark-triggered bracket stop. A live mark and exchange liquidation/stop verification are still needed before real execution.
- Production URL is pinned to https://api.india.delta.exchange. The commissioning adapter supports GET only.
- The systemd unit is not installed automatically. Set up a dedicated isolated account and a separate read-only API key in the private environment file `~/.config/crypto-hft-engine/live-btc.env` (0600). Variables: HFT_LIVE_ACCOUNT_ID, HFT_LIVE_API_KEY, HFT_LIVE_API_SECRET. Never paste credentials into chat or commit them.
- The product and wallet must report USD units explicitly; another settlement currency fails closed until supported. The account must be flat with no open orders and auto-topup disabled.
- The service emits `public/live-btc.json` and private `data/live-btc/last-candidate.json`. Actual trade counts and P&L remain null; previews are not fills.
- HFT_LIVE_WRITE=NO is mandatory. Even if a different flag is supplied, this binary cannot send a POST.

## Commissioning steps
1. Build collector and live-btc-execution binary with the existing testnet-execution dependency feature; verify tests and separate IPC.
2. Install the collector update using existing checkpoint-only deployment, preserving Demo and paper history.
3. Install the read-only unit and validate product, account, leverage, wallet, and fresh BTC signals.
4. Complete separate live order transport, durable order intent ownership, unknown-order reconciliation, verified protective exits, actual fill and funding accounting, daily loss control, dashboard rendering, and integration tests before separately approving activation. Never enable real orders merely by changing the base URL on the Demo executor.
