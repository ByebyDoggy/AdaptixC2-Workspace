#!/usr/bin/env python3
"""Stealth-transport schema assertions for the single-file MCP server (tor_mode listeners,
tor_* gopher fields, chain_info/chain_publish tools). AST-based: the server module is
never imported (it needs the mcp package and a live teamserver).
Run:  .venv/Scripts/python.exe -m pytest mcp/tests/test_stealth_schemas.py -q
"""
import ast
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "AdaptixC2_mcp.py"
TREE = ast.parse(SRC.read_text(encoding="utf-8"))


def _dict_literal(name):
    for node in TREE.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
            return node.value
    raise AssertionError(f"{name} not found")


def _keys(node):
    return {k.value for k in node.keys}


def _sub(value, key):
    for k, v in zip(value.keys, value.values):
        if k.value == key:
            return v
    raise AssertionError(f"{key} not found")


def test_gopher_listener_has_tor_fields():
    schemas = _dict_literal("LISTENER_SCHEMAS")
    gopher = _sub(schemas, "GopherTCP")
    fields = _sub(gopher, "fields")
    keys = _keys(fields)
    assert {"tor_mode", "tor_binary", "onion_host", "tor_proxy"} <= keys, keys
    # tor_mode is a choice field with exactly the two supported modes
    tor_mode = _sub(fields, "tor_mode")
    choices = ast.literal_eval(_sub(tor_mode, "choices"))
    assert choices == ["managed", "external"], choices
    # tor_mode is not editable in place (the extender rejects it)
    editable = ast.literal_eval(_sub(gopher, "editable"))
    assert "tor_mode" not in editable


def test_gopher_agent_has_tor_fields():
    schemas = _dict_literal("AGENT_SCHEMAS")
    gopher = _sub(schemas, "gopher")
    keys = _keys(_sub(gopher, "fields"))
    assert {"tor_enabled", "tor_socks_host", "tor_socks_port"} <= keys, keys


def test_chain_tools_exist():
    names = {n.name for n in TREE.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    assert {"chain_info", "chain_publish"} <= names, sorted(names)


def test_chain_tools_use_chainctl():
    text = SRC.read_text(encoding="utf-8")
    assert "chainctl" in text
    assert re.search(r"def chain_info\(", text) and re.search(r"def chain_publish\(", text)
    # the owner key comes ONLY from the server environment variable ETH_OWNER_KEY
    pub = text[text.index("def chain_publish("):]
    pub = pub[: pub.index("\n\n\n")] if "\n\n\n" in pub else pub
    assert 'os.environ.get("ETH_OWNER_KEY")' in pub
    assert "key_env" not in pub and "private_key" not in pub
    env_example = (ROOT / "mcp.env.example").read_text(encoding="utf-8")
    assert "ETH_OWNER_KEY=" in env_example


def test_kharon_listener_and_agent_schemas():
    aliases = _dict_literal("LISTENER_TYPE_ALIASES")
    assert _sub(aliases, "kharon").value == "KharonHTTP"
    agent_aliases = _dict_literal("AGENT_TYPE_ALIASES")
    assert _sub(agent_aliases, "kharon").value == "kharon"
    compat = _dict_literal("AGENT_LISTENER_TYPES")
    assert [e.value for e in _sub(compat, "kharon").elts] == ["KharonHTTP"]
    kh = _sub(_dict_literal("LISTENER_SCHEMAS"), "KharonHTTP")
    keys = _keys(_sub(kh, "fields"))
    assert {"tor_mode", "onion_host", "tor_proxy", "uploaded_file", "encrypt_key"} <= keys, keys
    assert _sub(kh, "callback_field") is None or getattr(_sub(kh, "callback_field"), "value", None) is None
    agent = _sub(_sub(_dict_literal("AGENT_SCHEMAS"), "kharon"), "fields")
    assert {"sleep", "jitter", "spawnto", "guardrails_ip"} <= _keys(agent)


def test_mcp_diagnostic_exists():
    names = {n.name for n in TREE.body if isinstance(n, ast.FunctionDef)}
    assert "mcp_diagnostic" in names


def test_global_config_tools():
    names = {n.name for n in TREE.body if isinstance(n, ast.FunctionDef)}
    assert {"global_config_get", "global_config_set"} <= names
    fields = None
    for node in TREE.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "GLOBAL_CONFIG_FIELDS" for t in node.targets):
            fields = ast.literal_eval(node.value)
    assert fields and {"chain_rpc" not in fields} and {"rpc", "chain_id", "contract", "tor_socks_host", "tor_socks_port", "tor_proxy", "tor_relay", "tor_relay_pin"} <= set(fields)
