"""Browser wallet sends and pool-row styling, run under Node."""
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[1] / "src" / "rhpools" / "static"
NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="node is not installed")


def js_function(source: str, name: str) -> str:
    match = re.search(rf"(?:async\s+)?function {name}\(", source)
    assert match, f"{name} is not defined"
    depth, index = 0, source.index("{", match.end())
    for position in range(index, len(source)):
        depth += {"{": 1, "}": -1}.get(source[position], 0)
        if depth == 0:
            return source[match.start():position + 1]
    raise AssertionError(f"{name} has no closing brace")


def js_const(source: str, name: str) -> str:
    match = re.search(rf"const {name} = [^;]+;", source)
    assert match, f"{name} is not defined"
    return match.group(0)


def run_node(script: str):
    done = subprocess.run([NODE, "-e", script], capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_trade_sends_pin_chain_and_refuse_a_switched_wallet():
    source = (STATIC / "lp_trade.js").read_text()
    # Every send goes through the chain-checked helper.
    assert source.count("eth_sendTransaction") == 1
    script = "\n".join([
        js_const(source, "CHAIN_ID"), js_const(source, "CHAIN_HEX"),
        "const sent = []; let chain = '0x1237';",
        "const window = { ethereum: { request: async ({ method, params }) => {",
        "  if (method === 'eth_chainId') return chain;",
        "  sent.push(params[0]); return '0xhash'; } } };",
        js_function(source, "sendOnChain"),
        "(async () => {",
        "  const tx = { from: '0xa', to: '0xb', data: '0x', value: '0x1', gas: '0x5208' };",
        "  await sendOnChain(tx);",
        "  chain = '0x1';",
        "  let refused = null;",
        "  try { await sendOnChain(tx); } catch (error) { refused = String(error.message); }",
        "  console.log(JSON.stringify({ sent, refused }));",
        "})();",
    ])
    result = run_node(script)
    assert result["sent"] == [{"from": "0xa", "to": "0xb", "data": "0x", "value": "0x1",
                               "gas": "0x5208", "chainId": "0x1237"}]
    assert result["refused"] and "chain 1" in result["refused"]


def test_pool_rows_are_live_only_after_a_recent_swap():
    source = (STATIC / "workbench.js").read_text()
    script = "\n".join([
        js_const(source, "LIVE_SWAP_MS"),
        js_function(source, "timestampMs"),
        js_function(source, "swapIsLive"),
        "const now = Date.UTC(2026, 10, 28, 12);",
        "console.log(JSON.stringify([",
        "  swapIsLive(now / 1000 - 60, now),",
        "  swapIsLive(now / 1000 - 2 * 86400, now),",
        "  swapIsLive(null, now),",
        "]));",
    ])
    assert run_node(script) == [True, False, False]
