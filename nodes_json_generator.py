"""
Write nodes.json for polaris_hub.py from the same options as your node launcher.

    python nodes_json_generator.py --total 85 --per-key 5
    python nodes_json_generator.py --total 85 --per-key 5 --start-delay 3
    python nodes_json_generator.py --total 85 --per-key 5 --cores 4
    python nodes_json_generator.py --total 12 --dry-run

The plan (names, chain, modes, windows, credential sets) comes from
node_launcher_including_best_mode.py itself, which must be in the same folder,
together with the two bot files, auth.py and .env. An existing nodes.json is
first copied to nodes.json.bak, because regenerating replaces your edits.
"""
import argparse
import importlib.util
import json
import math
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent

# the settings written to nodes.json; their current values are read from the bots
CHILD_SETTINGS = """STAKE_MODE FIXED_STAKE MIN_STAKE MAX_STAKE BASE_STAKE MARTINGALE_MULTIPLIER
MAX_MARTINGALE_STEPS RECOVERY_ENABLED MAX_SESSION_LOSS INVERSION_THRESHOLD SWITCH_MARGIN
PIN_MAX_POS STALE_AFTER LOSER_MAX_RATE SAMPLE_TOP LOCK_BREAK_BELOW_MIN MAX_EVENT_AGE_S
BUSY_TIMEOUT_S BUY_FAIL_LIMIT AUDIT_TIMEOUT_S CHILD_ACCOUNT_TYPE CURRENCY""".split()
PARENT_SETTINGS = """ACCOUNT_TYPE SYMBOLS CURRENCY BASE_SIGNAL STAKE_MODE BASE_STAKE MAX_STAKE
MARTINGALE_MULTIPLIER MAX_MARTINGALE_STEPS RECOVERY_ENABLED TARGET_PL INVERSION_THRESHOLD
LONG_LOSS_GUARD_ENABLED""".split()


def load(*names):
    for name in names:
        path = HERE / name
        if path.exists():
            spec = importlib.util.spec_from_file_location(path.stem, path)
            module = importlib.util.module_from_spec(spec)
            sys.modules[path.stem] = module
            spec.loader.exec_module(module)
            return module
    sys.exit(f"Not found next to this script: {' or '.join(names)}")


def settings_of(module, keys):
    out = {}
    for key in keys:
        value = getattr(module, key)
        out[key] = "none" if value == float("inf") else value
    return out


def main():
    ap = argparse.ArgumentParser(description="Generate nodes.json for polaris_hub.py")
    ap.add_argument("--total", type=int, default=20)
    ap.add_argument("--per-key", type=int, default=5)
    ap.add_argument("--env", default=".env")
    ap.add_argument("--prefix", default="c")
    ap.add_argument("--mode", default="adaptive", choices=("copy", "adaptive"))
    ap.add_argument("--rest-mode", default="adaptive", choices=("copy", "adaptive"))
    ap.add_argument("--best-share", type=float, default=0.5)
    ap.add_argument("--best-start", type=int, default=20)
    ap.add_argument("--best-step", type=int, default=5)
    ap.add_argument("--best-min-rate", type=float, default=50)
    ap.add_argument("--lock-count", type=int)
    ap.add_argument("--lock-trades", type=int, default=5)
    ap.add_argument("--tp", default="none")
    ap.add_argument("--start-delay", type=float, default=5)
    ap.add_argument("--cores", type=int, default=0)
    ap.add_argument("-o", "--output", default="nodes.json")
    ap.add_argument("--dry-run", action="store_true")
    a, ignored = ap.parse_known_args()
    if ignored:
        print(f"Ignored launcher options that do not apply to the hub: {' '.join(ignored)}")
    if a.total < 1 or a.per_key < 1 or a.best_step < 1 or not 0 <= a.best_share <= 1:
        sys.exit("--total, --per-key and --best-step must be at least 1; --best-share 0 to 1.")

    launcher = load("node_launcher_including_best_mode.py", "launch_nodes.py")
    plan = launcher.build_plan(a.total, a.per_key, a.prefix, a.mode, a.rest_mode, a.best_share,
                               a.best_start, a.best_step, a.lock_count)
    launcher.check_plan(plan)
    needed = math.ceil(a.total / a.per_key)
    have = len(launcher.read_credentials(HERE / a.env))
    if have < needed:
        sys.exit(f"This plan needs {needed} credential sets, but {a.env} holds {have}.")

    nodes = []
    for name, source, k, mode, window in plan[1:]:
        node = {"name": name}
        if source:
            node["source"] = source
        node.update(mode=mode, tp=a.tp)
        if mode in ("best", "lock"):
            node.update(window=window, min_win_rate=a.best_min_rate)
        if mode == "lock":
            node["lock_trades"] = a.lock_trades
        node.update(cred=k + 1, settings={})
        nodes.append(node)

    counts = {}
    for node in nodes:
        counts[node["mode"]] = counts.get(node["mode"], 0) + 1
    print(f"Plan: {a.total} nodes, {a.per_key} per credential set, {needed} sets used ({have} available)")
    print("Children: " + ", ".join(f"{n} {m.upper()}" for m, n in counts.items()))
    print(f"Starting everything takes about {(a.total - 1) * a.start_delay / 60:.1f} min "
          f"at {a.start_delay:g}s between nodes")
    if a.dry_run:
        return

    head = {"cred": 1, "settings": settings_of(load("polaris_master.py"), PARENT_SETTINGS)}
    defaults = settings_of(load("polaris_child_beta_b.py"), CHILD_SETTINGS)
    rows = ",\n".join("    " + json.dumps(n) for n in nodes)
    text = (
        "{\n"
        f'  "cores": {a.cores},\n'
        f'  "start_delay": {a.start_delay:g},\n'
        f'  "parent": {json.dumps(head, indent=4)},\n'
        f'  "defaults": {json.dumps(defaults, indent=4)},\n'
        f'  "nodes": [\n{rows}\n  ]\n'
        "}\n"
    )
    json.loads(text)
    output = HERE / a.output
    if output.exists():
        shutil.copy(output, f"{output}.bak")
        print(f"Previous file saved as {output.name}.bak")
    output.write_text(text, encoding="utf-8")
    print(f"Wrote {output.name}")


if __name__ == "__main__":
    main()
