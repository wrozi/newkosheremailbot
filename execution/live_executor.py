"""
Live Executor – EMAIL USER VERSION (POLY_PROXY signature_type=1)

Architecture:
- Proxy wallet holds all funds (email login creates a proxy automatically)
- CLOB orders use funder=proxy_address with signature_type=1 (POLY_PROXY)
- On-chain approvals handled at init (USDC + CTF → Exchange)
- No split/merge/redeem — buy_winners only needs CLOB orders

Contract addresses (Polygon):
  CTF: 0x4D97DCd97eC945f40cF65F87097ACe5EA0476045
  NEG_RISK_CTF_EXCHANGE: 0xC5d563A36AE78145C45a50134d48A1215220f80a
  USDC: 0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174
"""

import asyncio
import logging
import os
import time
from typing import Callable, Optional

from web3 import Web3
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY

log = logging.getLogger(__name__)

# ── Contract addresses (Polygon mainnet) ──────────────────────
CTF_ADDRESS = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
NEG_RISK_EXCHANGE = "0xC5d563A36AE78145C45a50134d48A1215220f80a"
USDC_ADDRESS = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"

MAX_UINT256 = 2**256 - 1

# Minimal ABIs — only what we need for balance checks and approvals
USDC_ABI = [
    {"inputs": [{"name": "spender", "type": "address"}, {"name": "amount", "type": "uint256"}], "name": "approve", "outputs": [{"name": "", "type": "bool"}], "stateMutability": "nonpayable", "type": "function"},
    {"inputs": [{"name": "owner", "type": "address"}, {"name": "spender", "type": "address"}], "name": "allowance", "outputs": [{"name": "", "type": "uint256"}], "stateMutability": "view", "type": "function"},
    {"inputs": [{"name": "account", "type": "address"}], "name": "balanceOf", "outputs": [{"name": "", "type": "uint256"}], "stateMutability": "view", "type": "function"},
]

CTF_APPROVAL_ABI = [
    {"inputs": [{"name": "operator", "type": "address"}, {"name": "approved", "type": "bool"}], "name": "setApprovalForAll", "outputs": [], "stateMutability": "nonpayable", "type": "function"},
    {"inputs": [{"name": "account", "type": "address"}, {"name": "operator", "type": "address"}], "name": "isApprovedForAll", "outputs": [{"name": "", "type": "bool"}], "stateMutability": "view", "type": "function"},
]

SAFE_ABI = [
    {"inputs": [{"name": "to", "type": "address"}, {"name": "value", "type": "uint256"}, {"name": "data", "type": "bytes"}, {"name": "operation", "type": "uint8"}, {"name": "safeTxGas", "type": "uint256"}, {"name": "baseGas", "type": "uint256"}, {"name": "gasPrice", "type": "uint256"}, {"name": "gasToken", "type": "address"}, {"name": "refundReceiver", "type": "address"}, {"name": "signatures", "type": "bytes"}], "name": "execTransaction", "outputs": [{"name": "success", "type": "bool"}], "stateMutability": "payable", "type": "function"},
    {"inputs": [], "name": "nonce", "outputs": [{"name": "", "type": "uint256"}], "stateMutability": "view", "type": "function"},
    {"inputs": [], "name": "getThreshold", "outputs": [{"name": "", "type": "uint256"}], "stateMutability": "view", "type": "function"},
    {"inputs": [], "name": "getOwners", "outputs": [{"name": "", "type": "address[]"}], "stateMutability": "view", "type": "function"},
    {"inputs": [{"name": "to", "type": "address"}, {"name": "value", "type": "uint256"}, {"name": "data", "type": "bytes"}, {"name": "operation", "type": "uint8"}, {"name": "safeTxGas", "type": "uint256"}, {"name": "baseGas", "type": "uint256"}, {"name": "gasPrice", "type": "uint256"}, {"name": "gasToken", "type": "address"}, {"name": "refundReceiver", "type": "address"}, {"name": "_nonce", "type": "uint256"}], "name": "getTransactionHash", "outputs": [{"name": "", "type": "bytes32"}], "stateMutability": "view", "type": "function"},
]


class LiveExecutor:
    """Handles CLOB orders + on-chain approvals via Gnosis Safe proxy.

    Buy-winners only: no split/merge/redeem needed.
    Uses native py-clob-client create_and_post_order for fastest execution.
    """

    def __init__(self):
        # Web3 setup — try multiple RPCs for reliability
        rpc = os.getenv("POLYGON_RPC_URL", "")
        rpc_candidates = [rpc] if rpc else []
        rpc_candidates += [
            "https://polygon-rpc.com",
            "https://rpc.ankr.com/polygon",
            "https://1rpc.io/matic",
        ]
        self.w3 = None
        for url in rpc_candidates:
            if not url:
                continue
            try:
                _w3 = Web3(Web3.HTTPProvider(url, request_kwargs={"timeout": 15}))
                if _w3.is_connected():
                    self.w3 = _w3
                    log.info("Connected to RPC: %s", url)
                    break
            except Exception:
                continue
        if not self.w3:
            self.w3 = Web3(Web3.HTTPProvider("https://polygon-rpc.com"))

        # Signer wallet (EOA)
        self.private_key = os.getenv("POLYMARKET_PRIVATE_KEY", "")
        if not self.private_key:
            self.private_key = os.getenv("PRIVATE_KEY", "")
        self.account = self.w3.eth.account.from_key(self.private_key)
        self.address = self.account.address

        # Proxy wallet (Gnosis Safe)
        self.proxy_address = os.getenv("POLYMARKET_PROXY_ADDRESS", "")
        if not self.proxy_address:
            raise ValueError("POLYMARKET_PROXY_ADDRESS is required")
        self.proxy_address = Web3.to_checksum_address(self.proxy_address)

        self._fill_callbacks: list[Callable] = []
        self._cached_gas_price = None
        self._gas_price_time = 0

        # Contract instances
        self.usdc = self.w3.eth.contract(
            address=Web3.to_checksum_address(USDC_ADDRESS), abi=USDC_ABI,
        )
        self.ctf = self.w3.eth.contract(
            address=Web3.to_checksum_address(CTF_ADDRESS), abi=CTF_APPROVAL_ABI,
        )
        self.safe = self.w3.eth.contract(
            address=self.proxy_address, abi=SAFE_ABI,
        )

        # CLOB client — initialized in initialize()
        self._clob_host = os.getenv("CLOB_API_URL", "https://clob.polymarket.com")
        self._chain_id = int(os.getenv("CHAIN_ID", "137"))
        self.clob = None
        self._initialized = False

    # ── Async initialization ──────────────────────────────────
    async def initialize(self):
        """Parallelized init — Safe verification + CLOB setup run concurrently."""
        if self._initialized:
            return
        if not self.w3.is_connected():
            raise RuntimeError("Cannot connect to Polygon RPC")

        log.info("Connected to Polygon | Signer: %s | Proxy: %s",
                 self.address, self.proxy_address)

        loop = asyncio.get_event_loop()

        async def _verify_safe():
            try:
                owners_task = loop.run_in_executor(None, self.safe.functions.getOwners().call)
                threshold_task = loop.run_in_executor(None, self.safe.functions.getThreshold().call)
                owners, threshold = await asyncio.gather(owners_task, threshold_task)
                log.info("Safe owners: %s | Threshold: %d", owners, threshold)
                if self.address.lower() not in [o.lower() for o in owners]:
                    log.error("CRITICAL: Signer %s is NOT a Safe owner!", self.address)
                else:
                    log.info("Signer confirmed as Safe owner")
            except Exception as e:
                log.warning("Could not verify Safe: %s", e)

        async def _setup_approvals():
            try:
                await loop.run_in_executor(None, self._ensure_proxy_approvals)
            except Exception as e:
                log.error("Approval setup failed: %s", e)

        # Phase 1: Safe verification + CLOB setup in parallel
        await asyncio.gather(_verify_safe(), self._setup_clob_client())

        # Phase 2: Approvals + balance check in parallel
        async def _log_balances():
            try:
                balances = await self.check_balances()
                log.info("Balances — MATIC: %.4f (signer) | USDC: $%.2f (proxy)",
                         balances["matic"], balances["usdc"])
            except Exception as e:
                log.warning("Could not fetch balances: %s", e)

        await asyncio.gather(_setup_approvals(), _log_balances())
        self._initialized = True

    async def _setup_clob_client(self):
        api_key = os.getenv("POLYMARKET_API_KEY", "")
        api_secret = os.getenv("POLYMARKET_API_SECRET", "")
        api_passphrase = os.getenv("POLYMARKET_API_PASSPHRASE", "")

        if api_key and api_secret and api_passphrase:
            from py_clob_client.clob_types import ApiCreds
            creds = ApiCreds(
                api_key=api_key, api_secret=api_secret, api_passphrase=api_passphrase,
            )
            self.clob = ClobClient(
                self._clob_host, key=self.private_key, chain_id=self._chain_id,
                creds=creds, funder=self.proxy_address, signature_type=1,
            )
            log.info("CLOB client initialized with API credentials")
        else:
            log.info("No CLOB API creds — attempting to derive...")
            try:
                temp_client = ClobClient(
                    self._clob_host, key=self.private_key, chain_id=self._chain_id,
                    funder=self.proxy_address, signature_type=1,
                )
                loop = asyncio.get_event_loop()
                try:
                    creds = await loop.run_in_executor(None, temp_client.create_or_derive_api_creds)
                except AttributeError:
                    creds = await loop.run_in_executor(None, temp_client.derive_api_key)
                log.info("Derived CLOB API credentials successfully")
                self.clob = ClobClient(
                    self._clob_host, key=self.private_key, chain_id=self._chain_id,
                    creds=creds, funder=self.proxy_address, signature_type=1,
                )
                try:
                    self.clob.set_api_creds(creds)
                except Exception:
                    pass
            except Exception as e:
                log.warning("Could not derive CLOB API creds: %s", e)
                self.clob = ClobClient(
                    self._clob_host, key=self.private_key, chain_id=self._chain_id,
                    funder=self.proxy_address, signature_type=1,
                )

    async def check_balances(self) -> dict:
        """Run both balance checks in parallel."""
        loop = asyncio.get_event_loop()

        async def _get_matic():
            wei = await loop.run_in_executor(None, self.w3.eth.get_balance, self.address)
            return float(self.w3.from_wei(wei, "ether"))

        async def _get_usdc():
            raw = await loop.run_in_executor(None, self.usdc.functions.balanceOf(self.proxy_address).call)
            return raw / 1e6

        matic, usdc = await asyncio.gather(_get_matic(), _get_usdc())
        return {"matic": matic, "usdc": usdc}

    def on_fill(self, callback: Callable):
        self._fill_callbacks.append(callback)

    # ── CLOB: Place limit buy order ───────────────────────────
    async def place_limit_order(
        self, token_id: str, side: str, price: float, size: float,
        post_only: bool = False
    ) -> Optional[str]:
        """Uses native create_and_post_order for fastest single-call execution."""
        if not self.clob:
            log.error("CLOB client not initialized")
            return None
        try:
            order_args = OrderArgs(
                price=price, size=round(size, 2), side=BUY, token_id=token_id,
            )

            def _create_and_post():
                try:
                    # Native combined method — fastest path
                    return self.clob.create_and_post_order(order_args)
                except (AttributeError, TypeError):
                    # Fallback: separate create + post
                    signed = self.clob.create_order(order_args)
                    return self.clob.post_order(signed, OrderType.GTC)

            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(None, _create_and_post)
            order_id = resp.get("orderID") or resp.get("id") or str(resp)
            log.info("ORDER BUY: %s %.2f @ %.4f | id: %s",
                     token_id[:8], size, price, order_id)
            return order_id
        except Exception as e:
            log.error("ORDER FAILED (buy %.2f @ %.4f): %s", size, price, e)
            return None

    # ── CLOB: REST API price fallback ─────────────────────────
    async def get_last_trade_price(self, token_id: str) -> Optional[float]:
        if not self.clob:
            return None
        try:
            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(
                None, self.clob.get_last_trade_price, token_id
            )
            price = float(resp.get("price", 0))
            if price > 0:
                log.debug("REST last_trade_price for %s: %.4f", token_id[:8], price)
                return price
            return None
        except Exception as e:
            log.debug("get_last_trade_price(%s) failed: %s", token_id[:8], e)
            return None

    async def get_orderbook_rest(self, token_id: str) -> Optional[dict]:
        """Fetch orderbook from REST — fallback when WS is stale."""
        if not self.clob:
            return None
        try:
            loop = asyncio.get_event_loop()
            book = await loop.run_in_executor(
                None, self.clob.get_order_book, token_id
            )
            if book:
                result = {
                    "best_bid": float(book.bids[0].price) if book.bids else None,
                    "best_ask": float(book.asks[0].price) if book.asks else None,
                    "last_trade": None,
                }
                if book.asks:
                    result["ask_depth"] = sum(float(a.size) for a in book.asks[:3])
                if book.bids:
                    result["bid_depth"] = sum(float(b.size) for b in book.bids[:3])
                try:
                    if book.last_trade_price:
                        result["last_trade"] = float(book.last_trade_price)
                except (AttributeError, TypeError):
                    pass
                return result
            return None
        except Exception as e:
            log.debug("get_orderbook_rest(%s) failed: %s", token_id[:8], e)
            return None

    async def cancel_order(self, order_id: str) -> bool:
        if not self.clob:
            return False
        try:
            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(None, self.clob.cancel, order_id)
            if isinstance(resp, dict):
                not_canceled = resp.get("not_canceled", {})
                if not_canceled:
                    log.info("CANCEL SKIP: %s already filled/expired", order_id[:16])
                    return False
            log.info("CANCEL OK: %s", order_id[:16])
            return True
        except Exception as e:
            err = str(e).lower()
            if "not found" in err or "already" in err or "expired" in err:
                log.info("CANCEL SKIP: %s (already gone)", order_id[:16])
                return False
            log.error("CANCEL FAILED (%s): %s", order_id[:16], e)
            return False

    async def cancel_all(self) -> bool:
        if not self.clob:
            return False
        try:
            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(None, self.clob.cancel_all)
            log.info("CANCEL ALL: %s", resp)
            return True
        except Exception as e:
            log.error("CANCEL ALL FAILED: %s", e)
            return False

    async def get_order_status(self, order_id: str) -> Optional[dict]:
        """Get order status — normalizes field names for fill polling."""
        if not self.clob:
            return None
        try:
            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(None, self.clob.get_order, order_id)
            if not resp:
                return None
            if "size_matched" not in resp:
                resp["size_matched"] = (
                    resp.get("sizeMatched")
                    or resp.get("matched_amount")
                    or resp.get("filledSize")
                    or resp.get("filled_size")
                    or 0
                )
            if "price" not in resp:
                resp["price"] = resp.get("average_price") or resp.get("avgPrice") or 0
            return resp
        except Exception as e:
            log.debug("get_order_status(%s): %s", order_id[:16], e)
            return None

    # ── Proxy approvals via Safe ──────────────────────────────
    def _ensure_proxy_approvals(self):
        """Ensure proxy has approved USDC and CTF tokens to the exchange.

        Required for buy_winners:
        1. CTF tokens → NEG_RISK_EXCHANGE (for CLOB order settlement)
        2. USDC → NEG_RISK_EXCHANGE (for CLOB buy orders)
        """
        exchange_addr = Web3.to_checksum_address(NEG_RISK_EXCHANGE)
        self._ensure_ctf_approval(exchange_addr, "Exchange")
        self._ensure_usdc_approval(exchange_addr, "Exchange (for buys)")

    def _ensure_usdc_approval(self, spender: str, label: str):
        try:
            current = self.usdc.functions.allowance(self.proxy_address, spender).call()
            if current < 10**12:
                log.info("Approving USDC: proxy → %s (%s)...", spender[:10], label)
                call_data = self._encode_fn_call(
                    self.usdc, "approve", [spender, MAX_UINT256]
                )
                tx_hash = self._exec_safe_tx(
                    Web3.to_checksum_address(USDC_ADDRESS), call_data,
                    f"USDC_approve→{label}"
                )
                log.info("USDC approved for %s: %s", label, tx_hash)
            else:
                log.info("USDC already approved for %s", label)
        except Exception as e:
            log.error("USDC approval for %s FAILED: %s", label, e)

    def _ensure_ctf_approval(self, operator: str, label: str):
        try:
            approved = self.ctf.functions.isApprovedForAll(
                self.proxy_address, operator
            ).call()
            if not approved:
                log.info("Approving CTF: proxy → %s (%s)...", operator[:10], label)
                call_data = self._encode_fn_call(
                    self.ctf, "setApprovalForAll", [operator, True]
                )
                tx_hash = self._exec_safe_tx(
                    Web3.to_checksum_address(CTF_ADDRESS), call_data,
                    f"CTF_approve→{label}"
                )
                log.info("CTF approved for %s: %s", label, tx_hash)
            else:
                log.info("CTF already approved for %s", label)
        except Exception as e:
            log.error("CTF approval for %s FAILED: %s", label, e)

    # ── Gnosis Safe transaction helpers ───────────────────────
    def _encode_fn_call(self, contract, fn_name: str, args: list) -> bytes:
        try:
            hex_data = contract.encodeABI(fn_name=fn_name, args=args)
        except (AttributeError, TypeError):
            fn = getattr(contract.functions, fn_name)(*args)
            try:
                hex_data = fn._encode_transaction_data()
            except AttributeError:
                tx = fn.build_transaction({
                    "from": self.address, "gas": 0, "gasPrice": 0, "nonce": 0,
                })
                hex_data = tx["data"]
        if isinstance(hex_data, bytes):
            return hex_data
        return bytes.fromhex(str(hex_data).replace("0x", ""))

    def _ecdsa_sign_safe_hash(self, safe_tx_hash: bytes) -> bytes:
        try:
            signed = self.account.unsafe_sign_hash(safe_tx_hash)
        except AttributeError:
            try:
                signed = self.account.signHash(safe_tx_hash)
            except AttributeError:
                from eth_account import Account
                signed = Account._sign_hash(safe_tx_hash, self.private_key)
        r_bytes = signed.r.to_bytes(32, "big")
        s_bytes = signed.s.to_bytes(32, "big")
        v_byte = bytes([signed.v])
        return r_bytes + s_bytes + v_byte

    def _exec_safe_tx(self, to: str, call_data: bytes, label: str = "") -> str:
        """Execute a transaction through the Gnosis Safe proxy."""
        to_addr = Web3.to_checksum_address(to)
        zero = Web3.to_checksum_address("0x0000000000000000000000000000000000000000")

        safe_nonce = self.safe.functions.nonce().call()
        safe_tx_hash = self.safe.functions.getTransactionHash(
            to_addr, 0, call_data, 0, 0, 0, 0, zero, zero, safe_nonce,
        ).call()

        sig = self._ecdsa_sign_safe_hash(safe_tx_hash)
        tx = self.safe.functions.execTransaction(
            to_addr, 0, call_data, 0, 0, 0, 0, zero, zero, sig,
        ).build_transaction(self._tx_params(gas=500_000))

        return self._sign_and_send(tx, label or "safe_exec")

    def _get_gas_price(self) -> int:
        now = time.time()
        if self._cached_gas_price and (now - self._gas_price_time) < 30:
            return self._cached_gas_price
        try:
            base = self.w3.eth.gas_price
            boosted = int(base * 1.5)
            result = max(35_000_000_000, min(boosted, 300_000_000_000))
            self._cached_gas_price = result
            self._gas_price_time = now
            return result
        except Exception:
            return self._cached_gas_price or 50_000_000_000

    def _tx_params(self, gas: int = 300_000) -> dict:
        return {
            "from": self.address,
            "nonce": self.w3.eth.get_transaction_count(self.address, "latest"),
            "gas": gas,
            "gasPrice": self._get_gas_price(),
            "value": 0,
            "chainId": self._chain_id,
        }

    def _sign_and_send(self, tx: dict, label: str, retries: int = 2) -> str:
        last_error = None
        for attempt in range(retries + 1):
            try:
                if attempt > 0:
                    log.info("[%s] retry %d/%d", label, attempt, retries)
                    time.sleep(0.3)
                    fresh = self._tx_params(gas=tx.get("gas", 300_000))
                    fresh["gasPrice"] = int(fresh["gasPrice"] * (1.5 + 0.5 * attempt))
                    tx.update(fresh)

                signed = self.account.sign_transaction(tx)
                tx_hash = self.w3.eth.send_raw_transaction(signed.raw_transaction)
                log.info("[%s] sent: %s (gas=%d gwei, nonce=%d)",
                         label, tx_hash.hex(),
                         tx.get("gasPrice", 0) // 10**9,
                         tx.get("nonce", -1))

                receipt = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=20)
                if receipt["status"] != 1:
                    raise RuntimeError(f"{label} reverted: {tx_hash.hex()}")

                log.info("[%s] confirmed block %d (gas used: %d)",
                         label, receipt["blockNumber"], receipt["gasUsed"])
                return tx_hash.hex()

            except Exception as e:
                last_error = e
                err = str(e).lower()
                if "replacement transaction underpriced" in err or "nonce too low" in err:
                    continue
                elif "already known" in err:
                    time.sleep(0.5)
                    continue
                elif attempt < retries:
                    continue
                else:
                    raise

        raise RuntimeError(f"{label} failed after {retries + 1} attempts: {last_error}")
