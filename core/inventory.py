from dataclasses import dataclass


@dataclass
class Inventory:
    """Tracks Up/Down share inventory for a single buy-winners window."""

    up_shares: float = 0
    down_shares: float = 0
    usdc_spent: float = 0
    usdc_redeemed: float = 0

    def apply_buy(self, side: str, size: float, price: float):
        if side == "Up":
            self.up_shares += size
        else:
            self.down_shares += size
        self.usdc_spent += size * price

    def apply_redeem(self, amount: float, side: str = "Up"):
        self.usdc_redeemed += amount
        if side == "Up":
            self.up_shares = max(0, self.up_shares - amount)
        else:
            self.down_shares = max(0, self.down_shares - amount)

    def compute_pnl(self) -> float:
        return self.usdc_redeemed - self.usdc_spent

    def summary(self) -> dict:
        return {
            "up_shares": self.up_shares,
            "down_shares": self.down_shares,
            "buys_cost": self.usdc_spent,
            "redeem_value": self.usdc_redeemed,
            "pnl": self.compute_pnl(),
        }
