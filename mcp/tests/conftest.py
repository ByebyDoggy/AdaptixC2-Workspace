"""pytest bootstrap for the MCP tests.

AdaptixC2_mcp.py imports fcntl (POSIX only) for its single-instance lock. On Windows the
module is replaced by a no-op stub so the pure-Python tests (config normalization,
inventory, stealth schemas) run locally; on Linux/macOS the real module is used.
"""
import sys
import types

try:
    import fcntl  # noqa: F401
except ImportError:  # Windows
    stub = types.ModuleType("fcntl")
    stub.fcntl = lambda *a, **k: None
    stub.ioctl = lambda *a, **k: None
    stub.LOCK_EX = 2
    stub.LOCK_NB = 4
    sys.modules["fcntl"] = stub
