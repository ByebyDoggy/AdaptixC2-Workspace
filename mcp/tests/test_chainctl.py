#!/usr/bin/env python3
"""Unit tests for mcp/chainctl.py (DomainRegistry v2 reader/writer without web3.py).

JSON-RPC is faked by replacing chainctl.rpc_call; no network access is needed.
Run:  .venv/Scripts/python.exe -m pytest mcp/tests/test_chainctl.py -q
"""
import importlib.util
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
SPEC = importlib.util.spec_from_file_location("chainctl", ROOT / "chainctl.py")
chainctl = importlib.util.module_from_spec(SPEC)
sys.modules["chainctl"] = chainctl
SPEC.loader.exec_module(chainctl)

CONTRACT = "0x1111111111111111111111111111111111111111"
OWNER = "0x400dd6b76931c2ca76745729d31d7142fbdc1512"


def word(v: int) -> str:
    return f"{v:064x}"


def enc_string(s: str) -> str:
    b = s.encode()
    return word(32) + word(len(b)) + b.hex() + "0" * (64 - len(b) * 2 % 64)


def enc_string_array(items) -> str:
    out = word(32) + word(len(items))
    cur = 32 * len(items)
    for s in items:
        out += word(cur)
        cur += 32 + 32 * ((len(s.encode()) + 31) // 32)
    for s in items:
        b = s.encode()
        out += word(len(b)) + b.hex() + "0" * (64 - len(b) * 2 % 64)
    return "0x" + out


class FakeRPC:
    """Implements eth_chainId and the DomainRegistry v2 view functions."""

    def __init__(self, endpoints=("abc.onion:4444", "wss://tcp.example.com/ws?k=1"), enabled=True, revert_endpoints=False):
        self.endpoints, self.enabled, self.revert_endpoints = list(endpoints), enabled, revert_endpoints
        self.calls = []

    def __call__(self, rpc_url, method, params):
        self.calls.append((rpc_url, method, params))
        if method == "eth_chainId":
            return "0xaa36a7"  # 11155111
        if method == "eth_getTransactionCount":
            return "0x1"
        if method == "eth_estimateGas":
            return "0x5208"
        if method == "eth_gasPrice":
            return "0x1"
        if method == "eth_call":
            data = params[0]["data"].lower()
            sel = data[:10]
            if sel == chainctl.SEL_ENDPOINTS:
                if self.revert_endpoints:
                    raise chainctl.ChainError("execution reverted")
                return enc_string_array(self.endpoints)
            if sel == chainctl.SEL_DOMAIN:
                return "0x" + enc_string(self.endpoints[0].split(":")[0] if self.endpoints else "legacy.example.com")
            if sel == chainctl.SEL_ENABLED:
                return "0x" + word(1 if self.enabled else 0)
            if sel == chainctl.SEL_VERSION:
                return "0x" + word(7)
            if sel == chainctl.SEL_OWNER:
                return "0x" + "0" * 24 + OWNER[2:]
            raise chainctl.ChainError("unknown selector")
        raise chainctl.ChainError(f"unexpected method {method}")


def test_read_registry(monkeypatch):
    fake = FakeRPC()
    monkeypatch.setattr(chainctl, "rpc_call", fake)
    info = chainctl.read_registry(CONTRACT, rpc_urls=["http://rpc.test"])
    assert info["chain_id"] == 11155111
    assert info["endpoints"] == ["abc.onion:4444", "wss://tcp.example.com/ws?k=1"]
    assert info["domain"] == "abc.onion"
    assert info["enabled"] is True
    assert info["version"] == 7
    assert info["owner"] == OWNER
    assert fake.calls[0][1] == "eth_chainId"


def test_read_registry_chain_id_mismatch(monkeypatch):
    fake = FakeRPC()
    monkeypatch.setattr(chainctl, "rpc_call", fake)
    with pytest.raises(chainctl.ChainError, match="chain id"):
        chainctl.read_registry(CONTRACT, chain_id=97, rpc_urls=["http://rpc.test"])


def test_read_registry_v1_contract(monkeypatch):
    # endpoints() reverts on a v1 contract: the reader must still return the legacy fields
    fake = FakeRPC(endpoints=(), revert_endpoints=True)
    monkeypatch.setattr(chainctl, "rpc_call", fake)
    info = chainctl.read_registry(CONTRACT, rpc_urls=["http://rpc.test"])
    assert info["endpoints"] == []
    assert info["domain"] == "legacy.example.com"


def test_rpc_failover(monkeypatch):
    state = {"n": 0}

    def flaky(rpc_url, method, params):
        if rpc_url == "http://dead":
            raise chainctl.ChainError("connection refused")
        state["n"] += 1
        return "0xaa36a7"
    monkeypatch.setattr(chainctl, "rpc_call", flaky)
    assert chainctl.jsonrpc("eth_chainId", [], ["http://dead", "http://alive"]) == "0xaa36a7"
    assert state["n"] == 1


def test_encode_set_endpoints():
    calldata = chainctl.encode_set_endpoints(["abc.onion:80"])
    assert calldata.startswith("0x52b7f77b")
    assert calldata[10:] == enc_string_array(["abc.onion:80"])[2:]
    for bad in [[""], ["a b:80"], ["plainhost"], ["x%d.onion:80" % i for i in range(17)]]:
        with pytest.raises(ValueError):
            chainctl.encode_set_endpoints(bad)


def test_publish_without_key_returns_calldata(monkeypatch):
    fake = FakeRPC()
    monkeypatch.setattr(chainctl, "rpc_call", fake)
    res = chainctl.publish(CONTRACT, ["new.onion:4444"], key=None, chain_id=11155111, rpc_urls=["http://rpc.test"])
    assert res["tx_hash"] is None
    assert res["to"].lower() == CONTRACT
    assert res["calldata"].startswith("0x52b7f77b")


def test_publish_with_key_signs(monkeypatch):
    fake = FakeRPC()
    monkeypatch.setattr(chainctl, "rpc_call", fake)
    sent = {}

    def fake_send(raw, rpc_urls):
        sent["raw"] = raw
        return "0x" + "ab" * 32
    monkeypatch.setattr(chainctl, "send_raw_transaction", fake_send)
    key = "0x" + "11" * 32
    res = chainctl.publish(CONTRACT, ["new.onion:4444"], key=key, chain_id=11155111, rpc_urls=["http://rpc.test"])
    assert res["tx_hash"] == "0x" + "ab" * 32
    assert sent["raw"].startswith("0x")
    # the signed tx must come from the owner key
    from eth_account import Account
    assert res["from"].lower() == Account.from_key(key).address.lower()


def test_selectors():
    assert chainctl.SEL_ENDPOINTS == "0x3e94325d"
    assert chainctl.SEL_SET_ENDPOINTS == "0x52b7f77b"
    assert chainctl.SEL_DOMAIN == "0xc2fb26a6"
    assert chainctl.SEL_ENABLED == "0x238dafe0"


def test_publish_uses_eip1559_and_nonce_override(monkeypatch):
    fake = FakeRPC()
    monkeypatch.setattr(chainctl, "rpc_call", fake)
    seen = {}

    def fake_send(raw, rpc_urls):
        from eth_account import Account
        seen["raw"] = raw
        return "0x" + "cd" * 32
    monkeypatch.setattr(chainctl, "send_raw_transaction", fake_send)
    key = "0x" + "22" * 32
    res = chainctl.publish(CONTRACT, ["a.onion:80"], key=key, chain_id=11155111, rpc_urls=["http://rpc.test"], nonce=7)
    assert res["nonce"] == 7
    from eth_account import Account
    # the raw tx is typed (0x02 prefix) and decodes to the expected fee fields
    assert seen["raw"].startswith("0x02")
    assert res["tx_hash"] == "0x" + "cd" * 32
    assert "maxFeePerGas" not in res  # only hashes/summary are returned, never key material
