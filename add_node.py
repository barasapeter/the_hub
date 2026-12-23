"""
Start one more child while polaris_hub.py is running (in its own terminal).

    python add_node.py new.json

new.json holds one node entry, written like a line of nodes.json. The
"defaults" of nodes.json apply to it, and its own "settings" override them.
"""
import asyncio
import json
import sys
from pathlib import Path

import polaris_hub as hub

if len(sys.argv) != 2:
    sys.exit("Usage: python add_node.py new.json")
node = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8-sig"))
config = json.loads((hub.HERE / "nodes.json").read_text(encoding="utf-8"))

module = hub.load("polaris_child_beta_b.py", "polaris_added", node.get("env"))
if "cred" in node:
    creds = hub.read_credentials(hub.HERE / ".env")
    if not 1 <= node["cred"] <= len(creds):
        sys.exit(f".env holds {len(creds)} credential sets; there is no set {node['cred']}.")
    module.get_ws_url = hub.auth_for(creds[node["cred"] - 1])

settings = {**config.get("defaults", {}), **node.get("settings", {})}
hub.apply_settings(module, settings, node["name"])
run = module.Child.run


async def run_with_settings(child):
    hub.apply_settings(module, settings, child.name)  # start-up recalculates some
    await run(child)


module.Child.run = run_with_settings
hub.retry_ladder_reads(module)
try:
    asyncio.run(module.amain(module.parse_args(hub.node_args(node))))
except KeyboardInterrupt:
    print("Stopped")
