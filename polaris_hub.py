"""
Run the parent and all its children from one command, on as many cores as you choose.

Each core is one worker process. Signals pass between nodes in memory (or over a
process queue between cores) instead of over local WebSockets. With 2 or more
cores, core 1 runs the parent and the copy / adaptive chain, and the best / lock
nodes (which do far more work) are shared out over the other cores. Each node
keeps its own code, settings, state and Deriv connection: the trading logic of
polaris_master.py and polaris_child_beta_b.py is used unchanged.

    python polaris_hub.py                      reads nodes.json
    python polaris_hub.py other.json
    python polaris_hub.py --start-delay 3      overrides "start_delay"
    python polaris_hub.py --cores 4            overrides "cores"

Put this file next to polaris_master.py, polaris_child_beta_b.py, auth.py and
.env. Make nodes.json with nodes_json_generator.py. Each node's output is shown
here and saved to logs/<name>.log. The logs folder is DELETED at every launch.

nodes.json:
    cores         worker processes; 0 = one per CPU core of this machine (default)
    start_delay   seconds to wait after a node is up before starting the next
    start_retries how often a node that fails to start is tried again (default 5)
    parent        {"cred": 1, "settings": {...}}
    defaults      settings applied to every child
    nodes         one entry per child, listed AFTER the node it copies:
                  name, source, mode, tp, window, min_win_rate, lock_trades,
                  cred (number of the .env credential set, 1 = first),
                  settings (overrides "defaults" for this child), env
Setting names are the constants in the bot files, e.g. MAX_STAKE.
"""
import argparse
import asyncio
import contextvars
import importlib.util
import json
import multiprocessing
import os
import queue
import re
import shutil
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
NODE = contextvars.ContextVar("node", default="hub")
START_TIMEOUT_S = 90
PARENT_TIMEOUT_S = 180
LADDER_TIMEOUT_S = 30  # reading the ladder: a busy program can be slow to answer
LADDER_TRIES = 3
PROBLEM_RE = re.compile(r"rate.?limit|Deriv connection error|Connection error occurred", re.I)
AUTH_LOCK = threading.Lock()  # the environment is shared by the whole program

PAT_RE = re.compile(r"""^\s*#*\s*PAT_TOKEN\s*=\s*['"]?([^\s'"#]+)""")
APP_RE = re.compile(r"""^\s*#*\s*APP_ID\s*=\s*['"]?([^\s'"#]+)""")


def read_credentials(path):
    """Same rule as launch_nodes.py: PAT_TOKEN= then APP_ID= is one set."""
    sets, pat = [], None
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if m := PAT_RE.match(line):
            pat = m.group(1)
        elif (m := APP_RE.match(line)) and pat is not None:
            if (pat, m.group(1)) not in sets:
                sets.append((pat, m.group(1)))
            pat = None
    return sets


def auth_for(pair):
    """A get_ws_url that logs in with one credential set."""

    def get_ws_url(**kwargs):
        with AUTH_LOCK:
            saved = {k: os.environ.get(k) for k in ("PAT_TOKEN", "APP_ID")}
            os.environ["PAT_TOKEN"], os.environ["APP_ID"] = pair
            try:  # a fresh copy, in case auth.py reads the credentials on import
                spec = importlib.util.spec_from_file_location("auth_node", HERE / "auth.py")
                auth = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(auth)
                return auth.get_ws_url(**kwargs)
            finally:
                for key, value in saved.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value

    return get_ws_url


class Hub:
    """The message bus inside one worker process, linked to the other workers."""

    def __init__(self, known=(), peers=()):
        self.known = set(known)  # every node of this hub, on any core
        self.peers = list(peers)  # (queue of another worker, sources it needs or None)
        self.subscribers = {}  # node name -> set of inbox queues
        self.metrics = {}  # node name -> function returning its metrics (local nodes)
        self.latest = {}  # node name -> last metrics received from another core
        self.gone = set()

    def deliver(self, source, event):
        """A node of THIS worker published something."""
        self.local(source, event)
        for outbox, wanted in self.peers:
            if wanted is None or source in wanted:
                outbox.put(("event", source, event))

    def local(self, source, event):
        if event.get("type") == "bye":
            self.gone.add(source)
        elif "metrics" in event:
            self.latest[source] = event["metrics"]
        for inbox in self.subscribers.get(source, ()):
            inbox.put_nowait(dict(event))

    async def follow(self, source, handle, connected=lambda: None):
        """Feed one node's messages to `handle` until that node stops."""
        if source in self.gone:
            await asyncio.sleep(3)
            return
        inbox = asyncio.Queue()
        self.subscribers.setdefault(source, set()).add(inbox)
        try:
            connected()
            metrics = self.metrics[source]() if source in self.metrics else self.latest.get(source)
            if metrics is not None:
                await handle({"type": "hello", "ts": time.time(), "metrics": metrics})
            while True:
                message = await inbox.get()
                if message.get("type") == "bye":
                    return
                try:
                    await handle(message)
                except Exception as error:
                    print(f"[Hub] error handling a message from {source}: {error!r}")
                await asyncio.sleep(0)  # let buys and Deriv replies through
        finally:
            self.subscribers[source].discard(inbox)


class TaggedStdout:
    """Collects whole lines and remembers which node printed them."""

    def __init__(self, out):
        self.out = out
        self.partial = {}

    def write(self, text):
        name = NODE.get()
        *lines, rest = (self.partial.pop(name, "") + text).split("\n")
        if rest:
            self.partial[name] = rest
        if lines:
            self.out.write((name, lines))
        return len(text)

    def flush(self):
        pass


class Sink:
    """Console (tagged) plus logs/<name>.log. Runs on the background thread."""

    def __init__(self, console, folder):
        folder.mkdir(exist_ok=True)
        self.console, self.folder, self.files = console, folder, {}
        self.problems = 0  # connection errors / rate limits seen

    def write(self, item):
        name, lines = item
        self.problems += sum(1 for line in lines if PROBLEM_RE.search(line))
        if name not in self.files:
            self.files[name] = open(self.folder / f"{name}.log", "w", encoding="utf-8")
        self.files[name].write("".join(f"{line}\n" for line in lines))
        self.files[name].flush()
        self.console.write("".join(f"{name:<8}| {line}\n" for line in lines))

    def flush(self):
        self.console.flush()


def load(filename, module_name, env=None):
    """Import a bot file as its own module, so each node has its own settings."""
    saved = dict(os.environ)
    os.environ.update({k: str(v) for k, v in (env or {}).items()})
    try:
        spec = importlib.util.spec_from_file_location(module_name, HERE / filename)
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
        return module
    finally:
        os.environ.clear()
        os.environ.update(saved)


def apply_settings(module, settings, where):
    """Override configuration constants of a bot module."""
    for key, value in settings.items():
        if not key.isupper() or not hasattr(module, key):
            sys.exit(f"{where}: unknown setting '{key}'.")
        if key == "TARGET_PL" and value in (None, "none"):
            value = float("inf")
        setattr(module, key, value)


def retry_ladder_reads(module):
    """A slow answer from the parent's ladder is tried again, not fatal."""
    fetch = module.fetch_nodes

    async def fetch_nodes(timeout=LADDER_TIMEOUT_S):
        for attempt in range(1, LADDER_TRIES + 1):
            try:
                return await fetch(timeout)
            except Exception as error:
                if attempt == LADDER_TRIES:
                    raise
                print(f"[Hub] ladder read failed ({str(error) or type(error).__name__}); "
                      f"retry {attempt}/{LADDER_TRIES - 1}")
                await asyncio.sleep(2 * attempt)

    module.fetch_nodes = fetch_nodes


def wire_child(hub, module, settings):
    """Replace this child's local WebSocket transport with the in-memory one."""
    feed_publish = module.FeedServer.publish
    socket_source_loop = module.Child.source_loop
    socket_peer_loop = module.BestFollower.peer_loop

    def publish(feed, event):
        event["ts"] = time.time()
        hub.deliver(feed.child.name, event)
        feed_publish(feed, event)  # children started separately still get it

    async def source_loop(child):
        if child.source not in hub.known:  # a node running outside the hub
            return await socket_source_loop(child)

        def connected():
            child.source_connected = True
            if not child.busy:
                child.show_idle()

        await hub.follow(child.source, child.on_source_message, connected)
        child.source_connected = False
        child.set_state(f"[{child.tag()} Offline] '{child.source}' has stopped")

    async def peer_loop(best, name):
        if name not in hub.known:
            return await socket_peer_loop(best, name)

        async def handle(message):
            await best.on_message(name, message)

        await hub.follow(name, handle, lambda: best.board.set_connected(name, True))

    run = module.Child._run

    async def register_and_run(child):
        # again: start-up (amain) recalculates some of these from the arguments
        apply_settings(module, settings, child.name)
        hub.metrics[child.name] = child.live_metrics
        hub.deliver(child.name, {"type": "hello", "ts": time.time(), "metrics": child.live_metrics()})
        try:
            await run(child)
        finally:
            hub.deliver(child.name, {"type": "bye"})

    module.FeedServer.publish = publish
    module.Child.source_loop = source_loop
    module.BestFollower.peer_loop = peer_loop
    module.Child.run = register_and_run  # the hub owns the console


async def run_node(name, start):
    NODE.set(name)  # inherited by every task this node creates
    try:
        await start()
    except SystemExit as stop:  # one node stopping must not end the others
        print(f"stopped: {stop}")
    except asyncio.CancelledError:
        raise
    except Exception as error:
        print(f"crashed: {error!r}")


def node_args(node):
    mode = node.get("mode", "copy")
    args = [node["name"], str(node.get("tp", "none")), "--mode", mode]
    if node.get("source"):
        args += ["--source", node["source"]]
    if mode in ("best", "lock"):
        args += ["--window", str(node.get("window", 10))]
        args += ["--min-win-rate", str(node.get("min_win_rate", 50))]
    if mode == "lock":
        args += ["--lock-trades", str(node.get("lock_trades", 5))]
    return args


async def ladder_has(module, name, task, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and not task.done():
        try:
            if any(n["name"] == name for n in await module.fetch_nodes()):
                return True
        except Exception:
            pass
        await asyncio.sleep(0.2)
    return False


async def work(index, plan, inbox, outboxes, status, sink):
    """One core: load its nodes, then start them when the launcher says so."""
    data, assigned, wants = plan["data"], plan["assigned"], plan["wants"]
    nodes, defaults = data["nodes"], data.get("defaults", {})
    head, retries = data.get("parent", {}), data.get("start_retries", 5)
    hub = Hub(
        ["parent", *(n["name"] for n in nodes)],
        [(q, wants[k]) for k, q in enumerate(outboxes) if k != index],
    )
    creds = plan["creds"]
    mine = [(i, n) for i, n in enumerate(nodes) if assigned[n["name"]] == index]
    modules = {}  # all loaded before any node runs
    for i, node in mine:
        module = load("polaris_child_beta_b.py", f"polaris_node_{i}", node.get("env"))
        if "cred" in node:
            module.get_ws_url = auth_for(creds[node["cred"] - 1])
        settings = {**defaults, **node.get("settings", {})}
        apply_settings(module, settings, node["name"])
        wire_child(hub, module, settings)
        retry_ladder_reads(module)
        modules[node["name"]] = (node, module)

    bot = None
    if index == 0:
        parent = load("polaris_master.py", "polaris_parent")
        if "cred" in head:
            parent.get_ws_url = auth_for(creds[head["cred"] - 1])
        apply_settings(parent, head.get("settings", {}), "parent")
        bot = parent.Bot()
        socket_publish = bot.publish

        def publish(event):
            event["ts"] = time.time()
            hub.deliver("parent", event)
            socket_publish(event)

        bot.publish = publish
        hub.metrics["parent"] = bot.live_metrics

    loop = asyncio.get_running_loop()
    commands = asyncio.Queue()

    def receive():  # a thread: moves what other processes send into the event loop
        try:
            while True:
                message = inbox.get()
                if message[0] == "event":
                    loop.call_soon_threadsafe(hub.local, message[1], message[2])
                else:
                    loop.call_soon_threadsafe(commands.put_nowait, message)
        except (EOFError, OSError, RuntimeError):
            pass  # the program is shutting down

    threading.Thread(target=receive, daemon=True).start()
    tasks = []

    async def start_parent():
        probe = load("polaris_child_beta_b.py", "polaris_probe")
        tasks.append(asyncio.create_task(run_node("parent", bot.run)))
        return await ladder_has(probe, "parent", tasks[-1], PARENT_TIMEOUT_S)

    async def start_child(name, skip_source):
        node, module = modules[name]
        if skip_source:  # best / lock: only the preferred node is missing
            node = {**node, "source": None}
        args = module.parse_args(node_args(node))
        for attempt in range(retries + 1):
            task = asyncio.create_task(run_node(name, lambda: module.amain(args)))
            if await ladder_has(module, name, task, START_TIMEOUT_S):
                tasks.append(task)
                return True
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            hub.metrics.pop(name, None)
            if attempt < retries:
                wait = min(5 * (attempt + 1), 30)
                print(f"[Hub] {name} did not start; retry {attempt + 1}/{retries} in {wait}s")
                await asyncio.sleep(wait)
        return False

    try:
        status.put(("ready", index))
        while True:
            command = await commands.get()
            if command[0] == "stop":
                break
            if command[0] == "report":
                status.put(("problems", sink.problems))
                continue
            _, name, skip_source = command
            ok = await (start_parent() if name == "parent" else start_child(name, skip_source))
            status.put(("started", name, ok))
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def worker(index, plan, inbox, outboxes, status):
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    for outbox in [*outboxes, status]:
        outbox.cancel_join_thread()  # never hang on exit
    master = load("polaris_master.py", "polaris_console")  # for BackgroundStdout
    console = sys.stdout
    sink = Sink(console, HERE / "logs")
    background = master.BackgroundStdout(sink)
    sys.stdout = TaggedStdout(background)
    NODE.set(f"hub{index + 1}")
    try:
        asyncio.run(work(index, plan, inbox, outboxes, status, sink))
    except KeyboardInterrupt:
        pass
    finally:
        background.close()
        sys.stdout = console


def check(data):
    seen = {"parent"}
    for node in data["nodes"]:
        mode, source = node.get("mode", "copy"), node.get("source")
        if mode in ("copy", "adaptive") and not source:
            sys.exit(f"{node['name']}: mode '{mode}' needs a source.")
        if source and source not in seen:
            sys.exit(f"{node['name']}: list '{source}' before the nodes that copy it.")
        if node["name"] in seen:
            sys.exit(f"Two nodes are named '{node['name']}'.")
        seen.add(node["name"])
    entries = [data.get("parent", {}), *data["nodes"]]
    wanted = [n["cred"] for n in entries if "cred" in n]
    if not wanted:
        return []
    creds = read_credentials(HERE / ".env")
    if min(wanted) < 1 or max(wanted) > len(creds):
        sys.exit(f"nodes.json uses credential set {max(wanted)}, but .env holds {len(creds)}.")
    auth_text = (HERE / "auth.py").read_text(encoding="utf-8", errors="replace")
    if re.search(r"override\s*=\s*True", auth_text):
        sys.exit("auth.py uses override=True, so every node would get the same credentials.")
    return creds


def assign(nodes, cores):
    """Which worker runs each node: the chain on the first, followers on the rest."""
    followers = [n["name"] for n in nodes if n.get("mode", "copy") in ("best", "lock")]
    workers = max(1, min(cores, len(followers) + 1))
    assigned = {n["name"]: 0 for n in nodes}
    for k, name in enumerate(followers):
        assigned[name] = 1 + k % (workers - 1) if workers > 1 else 0
    wants = []  # per worker: whose messages it needs from other cores (None = all)
    for w in range(workers):
        here = [n for n in nodes if assigned[n["name"]] == w]
        everything = any(n["name"] in followers for n in here)
        wants.append(None if everything else {n["source"] for n in here})
    return workers, assigned, wants


def clear_logs():
    """Start every run with an empty logs folder."""
    folder = HERE / "logs"
    if not folder.exists():
        return
    try:
        shutil.rmtree(folder)
    except OSError as error:
        sys.exit(f"Cannot delete {folder}: {error}\n"
                 "Close whatever is using it (another hub still running?) and try again.")
    print("[Hub] deleted the old logs folder")


def launch(config, start_delay, cores):
    data = json.loads(Path(config).read_text(encoding="utf-8"))
    creds = check(data)
    nodes = data["nodes"]
    start_delay = data.get("start_delay", 5) if start_delay is None else start_delay
    cores = data.get("cores", 0) if cores is None else cores
    if cores < 0:
        sys.exit("cores cannot be negative (0 = one per CPU core).")
    cores = cores or os.cpu_count() or 1
    workers, assigned, wants = assign(nodes, cores)
    clear_logs()  # only once the configuration has been accepted
    print(f"[Hub] {len(nodes) + 1} nodes on {workers} worker process(es); "
          f"this machine has {os.cpu_count()} CPU core(s)")
    for w in range(workers):
        here = [n for n, k in assigned.items() if k == w] + (["parent"] if w == 0 else [])
        print(f"[Hub]   core {w + 1}: {len(here)} node(s)")
    if workers > (os.cpu_count() or 1):
        print("[Hub] warning: more workers than CPU cores will slow everything down")

    context = multiprocessing.get_context("spawn")  # the same on Windows and Linux
    inboxes = [context.Queue() for _ in range(workers)]
    status = context.Queue()
    plan = {"data": data, "assigned": assigned, "wants": wants, "creds": creds}
    processes = [
        context.Process(target=worker, args=(w, plan, inboxes[w], inboxes, status))
        for w in range(workers)
    ]

    def wait(kind):
        while True:
            try:
                message = status.get(timeout=1)
            except queue.Empty:
                if not all(p.is_alive() for p in processes):
                    sys.exit("[Hub] a worker process stopped; see the messages above.")
                continue
            if message[0] == kind:
                return message

    try:
        for process in processes:
            process.start()
        for _ in processes:
            wait("ready")
        started = time.monotonic()
        inboxes[0].put(("start", "parent", False))
        if not wait("started")[2]:
            sys.exit("The parent's feed did not start (is port 8765 already in use?).")
        failed = []
        for i, node in enumerate(nodes):
            time.sleep(start_delay)
            name, source = node["name"], node.get("source")
            if node.get("mode", "copy") in ("copy", "adaptive") and source in failed:
                print(f"[Hub] {name} skipped: its source '{source}' is not running")
                failed.append(name)
                continue
            inboxes[assigned[name]].put(("start", name, source in failed))
            if wait("started")[2]:
                print(f"[Hub] {name} up ({i + 1}/{len(nodes)}) on core {assigned[name] + 1}")
            else:
                print(f"[Hub] giving up on {name}; see logs/{name}.log. Carrying on.")
                failed.append(name)
        if failed:
            print(f"[Hub] NOT RUNNING ({len(failed)}): {', '.join(failed)}")
        time.sleep(5)  # let the last logins finish
        problems = 0
        for inbox in inboxes:
            inbox.put(("report",))
            problems += wait("problems")[1]
        print(f"[Hub] all nodes started in {time.monotonic() - started:.0f}s with start_delay "
              f"{start_delay:g}s | connection errors / rate limits seen: {problems}")
        while any(p.is_alive() for p in processes):
            time.sleep(1)
    except KeyboardInterrupt:
        print("[Hub] stopping ...")
    finally:
        for inbox in inboxes:
            inbox.cancel_join_thread()
            inbox.put(("stop",))
        deadline = time.monotonic() + 20
        for process in processes:
            if process.pid is not None:
                process.join(max(0.1, deadline - time.monotonic()))
                if process.is_alive():
                    process.terminate()


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("config", nargs="?", default=HERE / "nodes.json")
    cli.add_argument("--start-delay", type=float)
    cli.add_argument("--cores", type=int)
    args = cli.parse_args()
    launch(args.config, args.start_delay, args.cores)
