#!/usr/bin/env python3
"""DomainRegistry v2 helper for the AdaptixC2 MCP server (no web3.py).

Reads the on-chain callback list with plain JSON-RPC `eth_call`s and builds/signs
`setEndpoints(string[])` transactions. Used by the MCP tools `chain_info` and
`chain_publish`; also runnable as a CLI:

    python mcp/chainctl.py info    --contract 0x.. [--chain-id 11155111] [--rpc URL,...]
    python mcp/chainctl.py publish --contract 0x.. --endpoints a.onion:4444,b.onion:4444 \
                                   [--key-env ETH_OWNER_KEY] [--chain-id 11155111]

Without an owner key `publish` only returns the calldata so the transaction can be
signed by an external wallet (hardware wallet, safe, etc.).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

SEL_ENDPOINTS = "0x3e94325d"       # endpoints()
SEL_ENDPOINT_COUNT = "0xa14a9c73"  # endpointCount()
SEL_VERSION = "0x54fd4d50"         # version()
SEL_SET_ENDPOINTS = "0x52b7f77b"   # setEndpoints(string[])
SEL_DOMAIN = "0xc2fb26a6"          # domain()
SEL_ENABLED = "0x238dafe0"         # enabled()
SEL_OWNER = "0x8da5cb5b"           # owner()

DEFAULT_CHAIN_ID = 11155111  # Sepolia
DEFAULT_RPC_URLS = [
    "https://ethereum-sepolia-rpc.publicnode.com",
    "https://rpc.sepolia.org",
    "https://sepolia.drpc.org",
]
MAX_ENDPOINTS = 16


class ChainError(RuntimeError):
    pass


# ----------------------------------------------------------------- JSON-RPC

def rpc_urls_from_env() -> list[str]:
    raw = os.environ.get("ETH_RPC_URLS") or os.environ.get("ETH_RPC_URL") or ""
    urls = [u.strip() for u in raw.split(",") if u.strip()]
    return urls or list(DEFAULT_RPC_URLS)


def rpc_call(rpc_url: str, method: str, params: list) -> object:
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(rpc_url, data=body, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = json.loads(resp.read().decode())
    except urllib.error.URLError as e:
        raise ChainError(f"rpc {rpc_url}: {e.reason}") from e
    except ValueError as e:
        raise ChainError(f"rpc {rpc_url}: bad json") from e
    if "error" in payload:
        raise ChainError(str(payload["error"].get("message", payload["error"])))
    return payload.get("result")


def jsonrpc(method: str, params: list, rpc_urls: list[str]):
    """Try each RPC in order; the first error that is not a connection error is raised
    (an 'execution reverted' must not be masked by the next RPC)."""
    last: Exception | None = None
    for url in rpc_urls:
        try:
            return rpc_call(url, method, params)
        except ChainError as e:
            last = e
            msg = str(e).lower()
            if "revert" in msg or "execution" in msg:
                raise
    raise ChainError(f"all rpc endpoints failed ({last})")


# ----------------------------------------------------------------- ABI

def _word(v: int) -> str:
    return f"{v & 0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff:064x}"


def _pad(data: bytes) -> str:
    return data.hex() + "0" * (64 - len(data) * 2 % 64)


def encode_string(s: str) -> str:
    return _word(32) + _word(len(s.encode())) + _pad(s.encode())


def encode_string_array(items: list[str]) -> str:
    out = _word(32) + _word(len(items))
    cur = 32 * len(items)
    for s in items:
        out += _word(cur)
        cur += 32 + 32 * ((len(s.encode()) + 31) // 32)
    for s in items:
        out += _word(len(s.encode())) + _pad(s.encode())
    return out


def encode_set_endpoints(endpoints: list[str]) -> str:
    validate_endpoints(endpoints)
    return SEL_SET_ENDPOINTS + encode_string_array(list(endpoints))


def validate_endpoints(endpoints: list[str]) -> None:
    if len(endpoints) > MAX_ENDPOINTS:
        raise ValueError(f"too many endpoints (max {MAX_ENDPOINTS})")
    for e in endpoints:
        b = e.encode()
        if len(b) < 3 or len(b) > 253 or any(c < 0x21 or c > 0x7E for c in b) or not (":" in e or "/" in e):
            raise ValueError(f"invalid endpoint {e!r}")


class _Decoder:
    def __init__(self, data: bytes):
        if len(data) % 32:
            raise ChainError("abi: data not word aligned")
        self.data = data

    def word(self, i: int) -> int:
        return int.from_bytes(self.data[i:i + 32], "big")

    def uint(self) -> int:
        return self.word(0)

    def bool_(self) -> bool:
        return self.word(0) != 0

    def address_(self) -> str:
        return "0x" + self.data[12:32].hex()

    def string(self) -> str:
        off = self.word(0)
        size = self.word(off)
        return self.data[off + 32:off + 32 + size].decode()

    def string_array(self) -> list[str]:
        arr = self.word(0)
        count = self.word(arr)
        if count > MAX_ENDPOINTS:
            raise ChainError("abi: too many endpoints")
        out = []
        for i in range(count):
            soff = arr + 32 + self.word(arr + 32 + 32 * i)
            size = self.word(soff)
            out.append(self.data[soff + 32:soff + 32 + size].decode())
        return out


def _decode(hexdata: str) -> _Decoder:
    if not isinstance(hexdata, str) or not hexdata.startswith("0x"):
        raise ChainError("abi: expected 0x-prefixed data")
    return _Decoder(bytes.fromhex(hexdata[2:]))


# ----------------------------------------------------------------- registry

def _call(rpc_urls: list[str], contract: str, selector: str):
    return jsonrpc("eth_call", [{"to": contract, "data": selector}, "latest"], rpc_urls)


def read_registry(contract: str, chain_id: int | None = None, rpc_urls: list[str] | None = None) -> dict:
    """Return the registry state: chain_id, endpoints, domain, enabled, version, owner."""
    rpc_urls = rpc_urls or rpc_urls_from_env()
    got_chain = int(jsonrpc("eth_chainId", [], rpc_urls), 16)
    want = chain_id or DEFAULT_CHAIN_ID
    if got_chain != want:
        raise ChainError(f"chain id mismatch: rpc reports {got_chain}, expected {want}")
    try:
        endpoints = _decode(_call(rpc_urls, contract, SEL_ENDPOINTS)).string_array()
    except ChainError as e:
        if "revert" in str(e).lower() or "execution" in str(e).lower():
            endpoints = []  # v1 contract
        else:
            raise
    domain = _decode(_call(rpc_urls, contract, SEL_DOMAIN)).string()
    enabled = _decode(_call(rpc_urls, contract, SEL_ENABLED)).bool_()
    version = _decode(_call(rpc_urls, contract, SEL_VERSION)).uint()
    owner = _decode(_call(rpc_urls, contract, SEL_OWNER)).address_()
    return {
        "contract": contract,
        "chain_id": got_chain,
        "endpoints": endpoints,
        "domain": domain,
        "enabled": enabled,
        "version": version,
        "owner": owner,
    }


def send_raw_transaction(raw: str, rpc_urls: list[str]) -> str:
    return jsonrpc("eth_sendRawTransaction", [raw], rpc_urls)


PRIORITY_FEE_WEI = 1_500_000_000  # 1.5 gwei; Sepolia drops lower-fee txs into a stuck queue


def wait_for_receipt(tx_hash: str, rpc_urls: list[str], timeout: float = 90.0) -> dict | None:
    """Poll eth_getTransactionReceipt until the tx is mined or the timeout passes."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        rc = jsonrpc("eth_getTransactionReceipt", [tx_hash], rpc_urls)
        if rc:
            return rc
        time.sleep(3)
    return None


def publish(contract: str, endpoints: list[str], key: str | None, chain_id: int | None = None,
            rpc_urls: list[str] | None = None, nonce: int | None = None, wait: bool = False) -> dict:
    """Write the endpoint list. With a private key the tx is signed (EIP-1559) and broadcast;
    otherwise the calldata is returned for an external signer. nonce overrides the account
    nonce (to replace a stuck transaction); wait=True blocks until the tx is mined."""
    rpc_urls = rpc_urls or rpc_urls_from_env()
    chain_id = chain_id or DEFAULT_CHAIN_ID
    data = encode_set_endpoints(endpoints)
    if not key:
        return {"tx_hash": None, "to": contract, "calldata": data, "chain_id": chain_id,
                "note": "no owner key: sign+send this calldata from the owner wallet"}
    try:
        from eth_account import Account
    except ImportError as e:  # pragma: no cover
        raise ChainError("eth-account is required for signing (pip install eth-account)") from e
    acct = Account.from_key(key)
    if nonce is None:
        nonce = int(jsonrpc("eth_getTransactionCount", [acct.address, "pending"], rpc_urls), 16)
    gas = int(jsonrpc("eth_estimateGas", [{"from": acct.address, "to": contract, "data": data}], rpc_urls), 16)
    base = int(jsonrpc("eth_gasPrice", [], rpc_urls), 16)
    tx = {
        "chainId": chain_id,
        "nonce": nonce,
        "to": contract,
        "value": 0,
        "gas": gas + 20000,
        "maxFeePerGas": base * 2 + PRIORITY_FEE_WEI,       # EIP-1559: survives base-fee swings
        "maxPriorityFeePerGas": PRIORITY_FEE_WEI,
        "data": data,
    }
    signed = acct.sign_transaction(tx)
    raw = "0x" + signed.raw_transaction.hex()
    tx_hash = send_raw_transaction(raw, rpc_urls)
    out = {"tx_hash": tx_hash, "to": contract, "calldata": data, "chain_id": chain_id, "from": acct.address, "nonce": nonce}
    if wait:
        rc = wait_for_receipt(tx_hash, rpc_urls)
        out["mined"] = bool(rc)
        out["status"] = (int(rc["status"], 16) if rc and rc.get("status") not in (None, "") else None)
    return out


# ----------------------------------------------------------------- CLI

def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    i = sub.add_parser("info")
    i.add_argument("--contract", required=True)
    c = sub.add_parser("publish")
    c.add_argument("--contract", required=True)
    c.add_argument("--endpoints", required=True, help="comma separated; empty string clears")
    c.add_argument("--key-env", default="ETH_OWNER_KEY")
    c.add_argument("--nonce", type=int, default=None, help="replace a stuck tx with this nonce")
    c.add_argument("--wait", action="store_true", help="wait for the receipt (up to 90s)")
    for sp in (i, c):
        sp.add_argument("--chain-id", type=int, default=DEFAULT_CHAIN_ID)
        sp.add_argument("--rpc", default=None, help="comma separated rpc urls")
    a = p.parse_args(argv)
    urls = [u.strip() for u in a.rpc.split(",")] if a.rpc else None
    try:
        if a.cmd == "info":
            out = read_registry(a.contract, a.chain_id, urls)
        else:
            eps = [e.strip() for e in a.endpoints.split(",") if e.strip()]
            out = publish(a.contract, eps, os.environ.get(a.key_env) or None, a.chain_id, urls, nonce=a.nonce, wait=a.wait)
    except (ChainError, ValueError) as e:
        print(json.dumps({"ok": False, "error": str(e)}))
        return 1
    print(json.dumps({"ok": True, **out}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
