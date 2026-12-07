"""Explicit candidate risk/accounting models. Never writes exchange orders.
These models require time-stamped evidence and do not alter frozen P&L.
"""
import math
from dataclasses import dataclass

@dataclass(frozen=True)
class FundingEvidence:
    observed_at:float
    settlement_at:float
    rate:float
    mark:float
    def validate(self,settlement,max_age=300):
        return (all(math.isfinite(v) for v in (self.observed_at,self.settlement_at,self.rate,self.mark,settlement))
            and self.settlement_at==settlement and 0<settlement-self.observed_at<=max_age
            and self.mark>0)

def modeled_funding(side,quantity,settlement,evidence):
    if side not in (-1,1) or not math.isfinite(quantity) or quantity<=0:raise ValueError("invalid position")
    if evidence is None or not evidence.validate(settlement):return None
    return -side*quantity*evidence.mark*evidence.rate

def isolated_margin_estimate(side,quantity,entry,mark,isolated_collateral,
                             maintenance_margin_rate,close_fee_rate,funding_cash=0):
    """Proxy only; caller must supply the product's applicable margin tier."""
    vals=(quantity,entry,mark,isolated_collateral,maintenance_margin_rate,close_fee_rate,funding_cash)
    if side not in (-1,1) or not all(math.isfinite(v) for v in vals) or min(quantity,entry,mark,isolated_collateral)<=0 or not 0<=maintenance_margin_rate<1 or not 0<=close_fee_rate<1:raise ValueError("invalid liquidation evidence")
    equity=isolated_collateral+side*quantity*(mark-entry)+funding_cash
    required=quantity*mark*(maintenance_margin_rate+close_fee_rate)
    return dict(equity_usd=equity,maintenance_and_close_fee_usd=required,
                margin_deficit_usd=max(0.,required-equity),at_risk=equity<=required,
                verified_exchange_liquidation=False)

def portfolio_entry_gate(snapshot,max_open_positions=None,min_paper_equity=None):
    """Optional candidate admission gate. Existing stops never use this gate."""
    if max_open_positions is None and min_paper_equity is None:return (True,"disabled")
    if max_open_positions is not None and (not isinstance(max_open_positions,int) or max_open_positions<1):raise ValueError("invalid maximum positions")
    if min_paper_equity is not None and (not math.isfinite(min_paper_equity) or min_paper_equity<=0):raise ValueError("invalid equity floor")
    if snapshot.get("unhealthy") or snapshot.get("incomplete_equity_lanes") or snapshot.get("paper_equity_usd") is None:return (False,"incomplete_risk_evidence")
    if max_open_positions is not None and snapshot["paper_open_positions"]>=max_open_positions:return (False,"position_limit")
    if min_paper_equity is not None and snapshot["paper_equity_usd"]<min_paper_equity:return (False,"equity_floor")
    return (True,"eligible")
