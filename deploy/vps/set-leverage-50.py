#!/usr/bin/env python3
"""Guarded Delta Exchange leverage updater. Changes leverage only; never submits orders."""
import argparse
import hashlib
import hmac
import json
import os
import pathlib
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from decimal import Decimal

LIVE_BASE = "https://api.india.delta.exchange"
DEMO_BASE = "https://cdn-ind.testnet.deltaex.org"
TARGET = Decimal("50")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def number(value):
    try:
        d = Decimal(str(value))
        if not d.is_finite():
            raise ValueError()
        return d
    except Exception as exc:
        raise RuntimeError("invalid numeric exchange field") from exc


class Delta:
    def __init__(self, mode):
        self.mode = mode
        if mode == "live":
            self.base = LIVE_BASE
            self.key = os.environ["HFT_LIVE_API_KEY"]
            self.secret = os.environ["HFT_LIVE_API_SECRET"].encode()
            self.account = int(os.environ["HFT_LIVE_ACCOUNT_ID"])
            self.symbols = (("BTCUSD", Decimal("0.001")),)
        else:
            self.base = DEMO_BASE
            self.key = os.environ["DELTA_DEMO_API_KEY"]
            self.secret = os.environ["DELTA_DEMO_API_SECRET"].encode()
            self.account = int(os.environ["EXPECTED_DELTA_ACCOUNT_ID"])
            main_account = int(os.environ["EXPECTED_DELTA_MAIN_ACCOUNT_ID"])
            other_account = int(os.environ["EXPECTED_DELTA_OTHER_ACCOUNT_ID"])
            if min(self.account, main_account, other_account) <= 0 or len({self.account, main_account, other_account}) != 3:
                raise RuntimeError("Demo account isolation identity collision")
            self.symbols = (("BTCUSD", Decimal("0.001")), ("ETHUSD", Decimal("0.01")))
        if not self.key or not self.secret or self.account <= 0:
            raise RuntimeError("account credentials or identity unavailable")
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, method, path, params=None, payload=None, public=False):
        query = "?" + urllib.parse.urlencode(params) if params else ""
        body = json.dumps(payload, separators=(",", ":")) if payload is not None else ""
        ts = str(int(time.time()))
        headers = {"Accept": "application/json", "User-Agent": "crypto-hft-leverage-50-migration"}
        if body:
            headers["Content-Type"] = "application/json"
        if not public:
            message = method + ts + path + query + body
            signature = hmac.new(self.secret, message.encode(), hashlib.sha256).hexdigest()
            headers.update({"api-key": self.key, "timestamp": ts, "signature": signature})
        request = urllib.request.Request(self.base + path + query, data=body.encode() if body else None,
                                         headers=headers, method=method)
        try:
            with self.opener.open(request, timeout=8) as response:
                if response.status != 200:
                    raise RuntimeError("exchange returned unexpected HTTP status")
                value = json.loads(response.read(1_048_576))
        except urllib.error.HTTPError as exc:
            raise RuntimeError("exchange request rejected with HTTP " + str(exc.code)) from exc
        except Exception as exc:
            raise RuntimeError("exchange request failed: " + type(exc).__name__) from exc
        if value.get("success") is not True or "result" not in value:
            raise RuntimeError("exchange response was unsuccessful")
        if path in ("/v2/orders", "/v2/positions/margined"):
            meta = value.get("meta") or {}
            after = meta.get("after")
            if after not in (None, ""):
                raise RuntimeError("exchange account response was paginated and could not be fully verified")
        return value["result"]

    def profile_check(self):
        profile = self.request("GET", "/v2/profile")
        prefs = self.request("GET", "/v2/users/trading_preferences")
        profile_id = int(profile.get("id", 0))
        prefs_id = int(prefs.get("user_id", 0))
        if profile_id != self.account or prefs_id != self.account:
            raise RuntimeError("account identity mismatch")
        if profile.get("margin_mode") != "isolated":
            raise RuntimeError("account margin mode is not isolated")
        if prefs.get("default_auto_topup") is not False:
            raise RuntimeError("automatic margin top-up is not disabled")

    def rows(self, value, label):
        if not isinstance(value, list):
            raise RuntimeError(label + " response is not a list")
        return value

    def flat_no_orders(self, product_ids):
        if self.mode == "live":
            for pid in product_ids:
                position = self.request("GET", "/v2/positions", {"product_id": pid})
                if not isinstance(position, dict) or number(position.get("size", "NaN")) != 0:
                    raise RuntimeError("Live production position is not flat")
                orders = self.rows(self.request("GET", "/v2/orders",
                    {"state": "open,pending", "page_size": 100}), "Live active orders")
                if orders:
                    raise RuntimeError("Live production has active or pending orders")
        else:
            positions = self.rows(self.request("GET", "/v2/positions/margined"), "Demo positions")
            if any(number(row.get("size", "NaN")) != 0 for row in positions):
                raise RuntimeError("Demo account has an open or unknown position")
            orders = self.rows(self.request("GET", "/v2/orders",
                {"state": "open,pending", "page_size": 100}), "Demo active orders")
            if orders:
                raise RuntimeError("Demo account has active or pending orders")

    def discover(self):
        found = []
        for symbol, expected_contract in self.symbols:
            product = self.request("GET", "/v2/products/" + symbol, public=True)
            if product.get("symbol") != symbol or number(product.get("contract_value", "NaN")) != expected_contract:
                raise RuntimeError(symbol + " contract identity mismatch")
            if product.get("state") != "live" or product.get("trading_status") != "operational":
                raise RuntimeError(symbol + " contract is not operational")
            if product.get("contract_type") != "perpetual_futures":
                raise RuntimeError(symbol + " is not the expected perpetual contract")
            pid = int(product.get("id", 0))
            if pid <= 0:
                raise RuntimeError("invalid product ID")
            leverage = self.request("GET", f"/v2/products/{pid}/orders/leverage")
            if int(leverage.get("product_id", 0)) != pid:
                raise RuntimeError(symbol + " leverage product ID mismatch")
            current = number(leverage.get("leverage", "NaN"))
            if current <= 0 or current > 200:
                raise RuntimeError(symbol + " leverage outside supported contract range")
            found.append({"symbol": symbol, "product_id": pid, "path": f"/v2/products/{pid}/orders/leverage",
                          "previous": str(current)})
        if len({x["product_id"] for x in found}) != len(found):
            raise RuntimeError("duplicate product identity")
        return found

    def wallet_check(self):
        rows = self.rows(self.request("GET", "/v2/wallet/balances"), "Wallet")
        usd = [r for r in rows if r.get("asset_symbol") == "USD"]
        if len(usd) != 1 or int(usd[0].get("user_id", self.account)) != self.account:
            raise RuntimeError("USD wallet identity unavailable")
        minimum = Decimal("10") if self.mode == "live" else Decimal("100")
        if number(usd[0].get("available_balance", "NaN")) < minimum:
            raise RuntimeError("available USD below configured allocation")

    def require_safe_account(self, product_ids, check_wallet=True):
        self.profile_check()
        self.flat_no_orders(product_ids)
        if check_wallet:
            self.wallet_check()

    def set_one(self, item, leverage):
        pid = item["product_id"]
        path = item["path"]
        current = self.request("GET", path)
        if int(current.get("product_id", 0)) != pid:
            raise RuntimeError("leverage product ID mismatch before update")
        if number(current.get("leverage", "NaN")) != leverage:
            try:
                self.request("POST", path, payload={"leverage": int(leverage)})
            except Exception:
                # POST outcome can be uncertain; GET determines whether the
                # setting took effect before any retry is considered.
                observed = self.request("GET", path)
                if number(observed.get("leverage", "NaN")) != leverage:
                    raise
        verified = self.request("GET", path)
        if int(verified.get("product_id", 0)) != pid or number(verified.get("leverage", "NaN")) != leverage:
            raise RuntimeError(item["symbol"] + " leverage verification failed")

    def run(self, action, state_path):
        self.profile_check()
        products = self.discover()
        ids = [x["product_id"] for x in products]
        if action != "verify":
            self.require_safe_account(ids, check_wallet=(action != "restore"))
        if action == "check":
            self.print_result(products, "CHECK_ONLY")
            return
        if action == "verify":
            self.print_result(products, "READ_ONLY_VERIFY")
            return
        state_path = pathlib.Path(state_path)
        if action == "apply":
            state = {"mode": self.mode, "account": self.account, "products": products}
            state_path.parent.mkdir(parents=True, exist_ok=True)
            fd, temp_name = tempfile.mkstemp(prefix=".leverage-state-", dir=str(state_path.parent))
            try:
                with os.fdopen(fd, "w") as f:
                    json.dump(state, f, separators=(",", ":"))
                    f.flush()
                    os.fsync(f.fileno())
                os.chmod(temp_name, 0o600)
                os.replace(temp_name, state_path)
            finally:
                if os.path.exists(temp_name):
                    os.unlink(temp_name)
            for item in products:
                self.set_one(item, TARGET)
            self.print_result(products, "APPLIED_AND_VERIFIED")
            return
        if action == "restore":
            state = json.loads(state_path.read_text())
            if state.get("mode") != self.mode or int(state.get("account", 0)) != self.account:
                raise RuntimeError("rollback account identity mismatch")
            previous = {int(x["product_id"]): x for x in state.get("products", [])}
            if set(previous) != set(ids):
                raise RuntimeError("rollback product identity mismatch")
            for item in products:
                prior = number(previous[item["product_id"]]["previous"])
                self.set_one(item, prior)
            restored = [{**x, "previous": x["previous"]} for x in products]
            self.print_result(restored, "PREVIOUS_LEVERAGE_RESTORED")
            return
        raise RuntimeError("unsupported action")

    def print_result(self, products, status):
        rows = []
        for item in products:
            value = self.request("GET", item["path"])
            rows.append({"symbol": item["symbol"], "product_id": item["product_id"],
                         "leverage": str(number(value["leverage"]))})
        print(json.dumps({"mode": self.mode, "status": status, "products": rows,
                          "orders_submitted": 0, "order_cancellations": 0}, separators=(",", ":")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("live", "demo"), required=True)
    parser.add_argument("--action", choices=("check", "apply", "restore", "verify"), required=True)
    parser.add_argument("--state-file", default="")
    args = parser.parse_args()
    if args.action in ("apply", "restore") and not args.state_file:
        parser.error("--state-file is required for apply and restore")
    try:
        Delta(args.mode).run(args.action, args.state_file)
    except Exception as exc:
        print("LEVERAGE_MIGRATION_FAILED: " + str(exc), file=sys.stderr)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
