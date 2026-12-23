#!/usr/bin/env python3
"""End-to-end offline acceptance test for agy-codex-swarm with real agy, real Codex App Server, and tmux Alt+S UI."""

import argparse
import json
import os
import re
import secrets
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("bundle", type=Path)
parser.add_argument("agy", type=Path)
parser.add_argument(
    "--mode",
    choices=["bare", "normal", "repeat", "resume", "steer", "builtin", "kill", "tokens", "limit",
             "nested", "restart", "group-kill", "code-cancel", "code-finish"],
    default="normal",
)
parser.add_argument("--conflict", action="store_true", help="Pre-populate project/.agents to verify zero mutation")
parser.add_argument("--workspace", choices=["inherit", "branch", "share"], default="inherit")
parser.add_argument("--switch-wait", action="store_true", help="Switch after a nonblocking Codex swarm_wait")
parser.add_argument("--default-effort", action="store_true", help="Switch without an effort and check the configured default")
parser.add_argument("--inherit", action="store_true", help="Explicitly inherit the coordinator relay model")
parser.add_argument("--retry-relay", action="store_true", help="Withhold three native post calls, then wake and retry")
opt = parser.parse_args()
if opt.workspace != "inherit" and opt.mode not in ("builtin", "nested"):
    parser.error("--workspace requires --mode builtin or nested")
if (opt.switch_wait or opt.inherit or opt.default_effort) and opt.mode != "bare":
    parser.error("--switch-wait, --default-effort and --inherit require --mode bare")
if opt.retry_relay and opt.mode != "normal":
    parser.error("--retry-relay requires --mode normal")

binary = opt.bundle.resolve(strict=True)
agy_bin = opt.agy.resolve(strict=True)
codex_bin = Path(shutil.which("codex")).resolve()

root = Path(tempfile.mkdtemp(prefix=f"agycx-e2e-{opt.mode}-", dir="/tmp")).resolve()
print(f"E2E_ROOT={root} mode={opt.mode} conflict={opt.conflict}", flush=True)

home = root / "home"
cxhome = home / ".codex"
cli = home / ".gemini/antigravity-cli"
project = root / "project dir"
tmp = root / "tmp"
for d in [home, cxhome, cli, project, tmp]:
    d.mkdir(parents=True, exist_ok=True)

if opt.conflict:
    (project / ".agents").mkdir()
    (project / ".agents/hooks.json").write_text("{ }\n")
    (project / ".agents/mcp_config.json").write_text("{ }\n")

nonce = secrets.token_hex(12)
if opt.mode in ("builtin", "nested"):
    (project / "fixture.txt").write_text(nonce + "\n")

def snapshot(p: Path):
    return {str(f.relative_to(p)): f.read_bytes() for f in p.rglob("*") if f.is_file() and ".git" not in f.relative_to(p).parts}

before_project = snapshot(project)
task_marker = "TASK_" + secrets.token_hex(4)
ping_num = secrets.randbelow(50) + 20

lock = threading.RLock()
codex_gen = 0
coord_step = 0
gemini_step = 0
relay_calls = 0
events = []
stub_errors = []
codex_in_turn1 = threading.Event()
allow_codex_finish1 = threading.Event()
gemini_replied_r1 = threading.Event()
steer_sent = threading.Event()
codex_done = threading.Event()
kill_triggered = threading.Event()
retry_sent = threading.Event()
restarted = threading.Event()
code_mode = opt.mode in ("code-cancel", "code-finish")
print_mode = code_mode or opt.mode in ("nested", "group-kill", "restart")
reports = ([f"report {i}" for i in range(6)] if opt.mode == "code-cancel"
           else ["@coordinator [done] ".ljust(3678, "x")])
switch_model = "gpt-6.2-sol" if opt.default_effort else "gpt-6.2-sol:low"

def wait_until(predicate, message, timeout=12):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError(message)
        time.sleep(0.05)

def roster():
    path = next((cli / "brain").glob("*/.system_generated/swarm/members.json"), None)
    return json.loads(path.read_text())["members"] if path else {}

def parked(*names):
    members = roster()
    return all(members.get(name, {}).get("wake_mode") == "mentions" for name in names)

def worker_pids():
    return [int(pid) for pid in (root / "pids").read_text().split()]

def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False

def note(tag, **kw):
    with lock:
        row = {"tag": tag, **kw}
        events.append(row)
        print(f"[E2E] {json.dumps(row)[:220]}", flush=True)

def sse_codex_done(i, tokens=45):
    e = {
        "id": f"resp_done_{i}",
        "object": "response",
        "status": "completed",
        "output": [],
        "usage": {"input_tokens": tokens - 5, "output_tokens": 5, "total_tokens": tokens},
    }
    return ("event: response.completed\ndata: " + json.dumps({"type": "response.completed", "response": e}) + "\n\n").encode()

def sse_codex_tool(i, op, arguments, tokens=45):
    custom = op == "exec"
    field = "input" if custom else "arguments"
    delta = "custom_tool_call_input" if custom else "function_call_arguments"
    item = {
        "type": "custom_tool_call" if custom else "function_call",
        "id": f"fc_{i}",
        "name": op,
        field: arguments if custom else json.dumps(arguments),
        "call_id": f"call_{i}",
        "status": "completed",
    }
    resp = {
        "id": f"resp_tc_{i}",
        "object": "response",
        "model": "gpt-5.4",
        "status": "completed",
        "output": [item],
        "usage": {"input_tokens": tokens - 5, "output_tokens": 5, "total_tokens": tokens},
    }
    seq = [
        {"type": "response.created", "response": dict(resp, status="in_progress", output=[])},
        {"type": "response.output_item.added", "output_index": 0, "item": dict(item, status="in_progress", **{field: ""})},
        {"type": f"response.{delta}.delta", "item_id": item["id"], "output_index": 0, "delta": item[field]},
        {"type": "response.output_item.done", "output_index": 0, "item": item},
        {"type": "response.completed", "response": resp},
    ]
    return "".join(
        f"event: {x['type']}\ndata: {json.dumps(dict(x, sequence_number=j))}\n\n"
        for j, x in enumerate(seq)
    ).encode()

def code_mode_response(i, inputs):
    # Keep the cell live even if the bridge answers before exec yields.
    # The model continues posting and either terminates the cell explicitly
    # or leaves Codex to cancel it when the turn completes.
    latest = json.dumps(inputs[-1])
    read = "text(await tools.read_board({since:0}))"
    wait = "text(await tools.swarm_wait({since:1, mentions_only:true}))"
    if i == 0:
        return sse_codex_tool(i, "exec", read)
    if i == 1:
        ms = 5 if opt.mode == "code-cancel" else 1
        code = f'// @exec: {{"yield_time_ms":{ms}}}\n{wait}\nawait new Promise(r => setTimeout(r, 60000))'
        return sse_codex_tool(i, "exec", code)
    if i == 2:
        assert "Script running with cell ID" in latest, latest
        return sse_codex_tool(i, "exec", "text(await tools.post_message({text:" + json.dumps(reports[0]) + "}))")
    if i == 3:
        assert "queued" in latest, latest
    if opt.mode == "code-cancel":
        if i == 3:
            cell = re.search(r"Script running with cell ID (\d+)", json.dumps(inputs))
            assert cell
            return sse_codex_tool(i, "wait", {"cell_id": cell[1], "terminate": True})
        if i == 4:
            return sse_codex_tool(i, "exec", wait)
        if i == 5:
            assert "finish_turn" in latest, latest
            return sse_codex_tool(i, "exec", "for (const text of " + json.dumps(reports[1:]) +
                                  ") await tools.post_message({text})")
    end = 6 if opt.mode == "code-cancel" else 3
    if i == end:
        return sse_codex_done(i)
    if i == end + 1:
        assert "New swarm message" in latest, latest
        return sse_codex_tool(i, "exec", read)
    assert i == end + 2 and "AFTER_REPORT" in latest, latest
    codex_done.set()
    return sse_codex_done(i)

def handle_codex_responses(d):
    global codex_gen
    with lock:
        i = codex_gen
        codex_gen += 1
    outputs = [v for v in d.get("input", []) if isinstance(v, dict) and v.get("type") == "function_call_output"]
    last = json.dumps(outputs[-1:])
    all_inp = json.dumps(d.get("input", []))
    note("codex_llm", gen=i, outputs=len(outputs), model=d.get("model"), effort=(d.get("reasoning") or {}).get("effort"))

    if code_mode:
        return code_mode_response(i, d["input"])

    latest = json.dumps(d.get("input", [])[-1:])
    if opt.mode == "bare":
        if i == 0:
            codex_in_turn1.set()
            assert d.get("model") == "gpt-6.3-astra", f"Expected dynamically chosen model gpt-6.3-astra, got {d.get('model')}"
            assert (d.get("reasoning") or {}).get("effort") == "high", f"Expected effort high, got {d.get('reasoning')}"
            return sse_codex_tool(i, "read_board", {"since": 0})
        if i == 1:
            allow_codex_finish1.wait(15)
            return sse_codex_tool(i, "post_message", {"text": f"@gemini PING {ping_num}"})
        if i == 2:
            if opt.switch_wait:
                return sse_codex_tool(i, "swarm_wait", {"since": 2, "mentions_only": True})
            # Otherwise switch after a clean turn completion.
            return sse_codex_done(i)
        if i == 3 and opt.switch_wait:
            assert "finish_turn" in latest, latest
            return sse_codex_done(i)
        if i == 3 + int(opt.switch_wait):
            assert "New swarm message" in latest and task_marker in all_inp, latest
            assert d.get("model") == "gpt-6.2-sol", f"Expected mid-session switched model gpt-6.2-sol, got {d.get('model')}"
            assert (d.get("reasoning") or {}).get("effort") == "low", f"Expected switched effort low, got {d.get('reasoning')}"
            note("dynamic_model_switch_verified")
            return sse_codex_tool(i, "read_board", {"since": 3})
        codex_done.set()
        return sse_codex_done(i)

    if opt.mode == "restart":
        assert d["model"] == "gpt-6.3-astra" and d["reasoning"]["effort"] == "high"
        if i == 0:
            return sse_codex_tool(i, "read_board", {"since": 0})
        if i == 1:
            assert task_marker in last
            return sse_codex_done(i)
        if i == 2:
            assert restarted.is_set() and task_marker in all_inp, "lost original Codex history"
            assert "read_board(since=1)" in all_inp, "lost board cursor"
            return sse_codex_tool(i, "read_board", {"since": 1})
        if i == 3:
            assert "WAKE_AFTER_RESTART" in last, last
            return sse_codex_tool(i, "post_message", {"text": "RESTORED_BY_CODEX"})
        codex_done.set()
        return sse_codex_done(i)

    if opt.mode == "group-kill":
        if not outputs:
            return sse_codex_tool(i, "read_board", {"since": 0})
        if "finish_turn" in latest:
            return sse_codex_done(i)
        return sse_codex_tool(i, "swarm_wait", {"since": 1, "mentions_only": True})

    if opt.mode in ("builtin", "nested"):
        if opt.mode == "nested":
            assert d["model"] == "gpt-5.4" and d["reasoning"]["effort"] == "high"
        if i == 0:
            assert nonce not in all_inp
            cmd = "cat fixture.txt"
            if opt.workspace != "inherit":
                cmd = "pwd && cat fixture.txt && cp fixture.txt worker-only.txt"
            return sse_codex_tool(90, "exec_command", {"cmd": cmd, "login": False})
        if i == 1:
            assert nonce in last, f"exec_command did not read fixture: {last}"
            if opt.workspace != "inherit":
                assert not (project / "worker-only.txt").exists()
                members = next(home.rglob("members.json"))
                owner = "gemini" if opt.mode == "nested" else "codex"
                worker = json.loads(members.read_text())["members"][owner]
                workspace = Path(worker["workspace"]).resolve()
                assert worker["workspace_mode"] == opt.workspace and workspace != project
                assert str(workspace) in last and (workspace / "worker-only.txt").read_text().strip() == nonce
                note("worker_workspace_verified", mode=opt.workspace)
            return sse_codex_tool(91, "read_board", {"since": 0})
        if i == 2:
            return sse_codex_tool(92, "post_message", {"text": f"@gemini NONCE {nonce}"})
        codex_done.set()
        return sse_codex_done(i)

    if opt.mode == "steer":
        if i == 0:
            codex_in_turn1.set()
            return sse_codex_tool(i, "read_board", {"since": 0})
        if i == 1:
            # Hold inside model response until Gemini posts @codex mid-turn steer!
            assert steer_sent.wait(15), "steer message was never sent"
            time.sleep(0.8)
            return sse_codex_done(i)
        if i == 2:
            assert "message #3 from @gemini" in all_inp and "read_board(since=2)" in all_inp, latest
            assert "URGENT_STEER" not in all_inp, "steer bypassed read_board"
            return sse_codex_tool(i, "read_board", {"since": 2})
        if i == 3:
            assert "URGENT_STEER" in last, last
            note("steer_confirmed")
            return sse_codex_tool(i, "post_message", {"text": f"@gemini STEER_ACK {ping_num}"})
        codex_done.set()
        return sse_codex_done(i)

    if i == 0:
        codex_in_turn1.set()
        return sse_codex_tool(i, "read_board", {"since": 0})
    if i == 1:
        assert task_marker in last, f"Codex did not see task brief in read_board: {last}"
        allow_codex_finish1.wait(15)
        return sse_codex_tool(i, "post_message", {"text": f"@gemini PING {ping_num}"})
    if i == 2:
        if opt.mode in ("resume", "kill"):
            return sse_codex_done(i)
        return sse_codex_tool(i, "swarm_wait", {"since": 3, "mentions_only": True})
    if i == 3 and opt.mode not in ("resume", "kill"):
        assert "finish_turn" in latest, latest
        return sse_codex_done(i)
    if opt.retry_relay:
        if "finish_turn" in latest:
            return sse_codex_done(i)
        # A mid-turn steer can trigger another model request before the
        # previous read_board has produced output. Check the actual receipt.
        pong = f"@codex PONG {ping_num + 7}"
        if "retry the unsent post" in last and pong in last:
            codex_done.set()
            return sse_codex_done(i)
        assert i < 9, f"missing retry or PONG in board read: {last}"
        if "retry the unsent post" in last and pong not in all_inp:
            return sse_codex_tool(i, "swarm_wait", {"since": 4, "mentions_only": True})
        return sse_codex_tool(i, "read_board", {"since": 2})
    wake = 3 if opt.mode == "resume" else 4
    if i == wake:
        assert "New swarm message" in latest and task_marker in all_inp, latest
        return sse_codex_tool(i, "read_board", {"since": 3})
    if i == wake + 1:
        assert f"@codex PONG {ping_num + 7}" in last, f"missing round 1 pong: {last}"
        if opt.mode == "repeat":
            return sse_codex_tool(i, "post_message", {"text": f"@gemini PING {ping_num + 1}"})
    if opt.mode == "repeat":
        if i == 6:
            return sse_codex_tool(i, "swarm_wait", {"since": 5, "mentions_only": True})
        if i == 7:
            assert "finish_turn" in latest, latest
            return sse_codex_done(i)
        if i == 8:
            assert "New swarm message" in latest and task_marker in all_inp, latest
            return sse_codex_tool(i, "read_board", {"since": 5})
        assert i == 9 and f"@codex PONG {ping_num + 8}" in last, last
    codex_done.set()
    return sse_codex_done(i)

def handle_gemini_req(body: bytes):
    global coord_step, gemini_step, relay_calls
    req = json.loads(body)
    tools = [d["name"] for g in req.get("tools", []) for d in g.get("functionDeclarations", [])]
    raw_txt = body.decode(errors="ignore")

    if not tools:
        return {"text": "E2E Swarm"}

    # Codex relay / park turns (injected by orchestrator; honor the newest directive in history)
    relay_pos = raw_txt.rfind("[SWARM_BRIDGE_RELAY]")
    park_pos = raw_txt.rfind("[SWARM_BRIDGE_PARK]")
    if relay_pos >= 0 or park_pos >= 0:
        if park_pos > relay_pos:
            with lock:
                relay_calls += 1
                rc = relay_calls
            note("codex_park", count=rc)
            if "swarm_wait" in raw_txt[park_pos:]:
                return {"functionCall": {"name": "swarm_wait", "args": {"since": 0, "mentions_only": True}}}
            return {"text": "OK"}
        with lock:
            relay_calls += 1
            rc = relay_calls
        note("codex_relay", count=rc)
        if opt.retry_relay and rc <= 3:
            return {"text": "OK"}
        return {"functionCall": {"name": "post_message", "args": {"text": "relay"}}}

    # Coordinator (has invoke_subagent)
    if "invoke_subagent" in tools:
        with lock:
            step = coord_step
            coord_step += 1
        note("coord_llm", step=step)
        if code_mode:
            if step == 0:
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "codex", "brief": task_marker}}}
            if step == 1:
                wait_until(lambda: parked("codex"), "Codex never parked after reporting")
                assert codex_posts() == reports, "reports must arrive before the next mention"
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "gemini", "brief": "Ping Codex"}}}
            assert codex_done.wait(12), "next mention did not run a new Codex turn"
            wait_until(lambda: parked("codex"), "Codex did not park again")
            return {"text": "Done."}
        if opt.mode == "restart":
            if step == 0:
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "codex", "model": "gpt-6.3-astra:high", "brief": task_marker}}}
            if restarted.is_set() and step == 2:
                return {"functionCall": {"name": "post_message", "args": {"text": "@codex WAKE_AFTER_RESTART"}}}
            if restarted.is_set():
                assert codex_done.wait(12), "Codex did not resume"
            wait_until(lambda: parked("codex"), "Codex did not park")
            return {"text": "Restart check done."}
        if opt.mode == "nested":
            if step == 0:
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "gemini", "brief": "Add a helper", "workspace": opt.workspace}}}
            assert codex_done.wait(12), "Nested Codex never finished"
            wait_until(lambda: parked("codex-helper"), "Nested worker did not park")
            return {"text": "Helper finished."}
        if opt.mode == "group-kill":
            if step == 0:
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "codex-team", "n": 2, "brief": task_marker}}}
            if step == 1:
                wait_until(lambda: parked("codex-team-1", "codex-team-2"), "group did not park")
                assert len(worker_pids()) == 2 and all(map(alive, worker_pids()))
                return {"functionCall": {"name": "swarm", "args": {"action": "kill", "name": "codex-team"}}}
            wait_until(lambda: not any(map(alive, worker_pids())), "Codex processes survived group kill")
            assert all(roster()[f"codex-team-{n}"]["killed"] for n in (1, 2))
            kill_triggered.set()
            return {"text": "Group removed."}
        if opt.mode == "bare":
            if step == 0:
                return {"functionCall": {"name": "swarm", "args": {"action": "models"}}}
            if step == 1:
                assert "[Codex Swarm Models]" in raw_txt and "gpt-6.3-astra" in raw_txt, "Coordinator did not receive live Codex model/list!"
                note("codex_models_discovered")
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "gemini", "brief": "Collaborate with @codex."}}}
            if step == 2:
                return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "codex", "model": "gpt-6.3-astra:high", "brief": task_marker}}}
            if step == 3:
                return {"text": "Bare swarm team started with dynamic Codex model."}
            if step == 4:
                # Mid-session user asks to switch Codex model & ping Codex!
                return {"functionCall": {"name": "swarm", "args": {"action": "model", "name": "codex", "model": switch_model}}}
            if step == 5:
                if "post_message" in tools:
                    return {"functionCall": {"name": "post_message", "args": {"text": "@codex Now check again with your new model"}}}
                return {"text": "Model switched."}
            return {"text": "Model switched and pinged."}
        if step == 0:
            return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "gemini", "brief": "Collaborate with @codex on the board."}}}
        if step == 1:
            return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "codex", "brief": task_marker, "workspace": opt.workspace}}}
        if opt.retry_relay and "RETRY_UNSENT" in raw_txt and not retry_sent.is_set():
            assert "unconfirmed board posts" in raw_txt
            retry_sent.set()
            return {"functionCall": {"name": "post_message", "args": {"text": "@codex retry the unsent post"}}}
        if opt.mode == "kill" and step == 2:
            # Wait for round 1 exchange then kill codex natively!
            gemini_replied_r1.wait(15)
            time.sleep(0.5)
            kill_triggered.set()
            return {"functionCall": {"name": "swarm", "args": {"action": "kill", "name": "codex"}}}
        return {"text": "Coordinator monitoring swarm."}

    # Native Gemini Worker!
    with lock:
        gstep = gemini_step
        gemini_step += 1
    note("gemini_llm", step=gstep)
    if code_mode:
        if gstep == 0:
            return {"functionCall": {"name": "post_message", "args": {"text": "@codex AFTER_REPORT"}}}
        return {"text": "Done."}
    if opt.mode == "nested":
        if gstep == 0:
            return {"functionCall": {"name": "swarm", "args": {"action": "add", "name": "codex-helper", "model": "gpt-5.4:high", "brief": task_marker}}}
        return {"text": "OK"}

    if opt.mode == "steer":
        if gstep == 0:
            # Wait until Codex is mid-turn, then post @codex URGENT_STEER!
            codex_in_turn1.wait(15)
            time.sleep(0.6)
            steer_sent.set()
            return {"functionCall": {"name": "post_message", "args": {"text": "@codex URGENT_STEER please include ack"}}}
        if gstep == 1:
            return {"functionCall": {"name": "swarm_wait", "args": {"since": 3, "mentions_only": True}}}
        if gstep == 2:
            return {"functionCall": {"name": "read_board", "args": {"since": 3}}}
        return {"text": "Gemini steer verified."}

    if opt.mode == "builtin":
        if gstep == 0:
            return {"functionCall": {"name": "swarm_wait", "args": {"since": 2, "mentions_only": True}}}
        if gstep == 1:
            return {"functionCall": {"name": "read_board", "args": {"since": 2}}}
        if gstep == 2:
            assert f"NONCE {nonce}" in raw_txt, "Gemini did not receive fixture nonce from Codex"
            note("builtin_verified")
            return {"text": "Nonce verified."}
        return {"text": "Done."}

    if gstep == 0:
        return {"functionCall": {"name": "swarm_wait", "args": {"since": 2, "mentions_only": True}}}
    if gstep == 1:
        return {"functionCall": {"name": "read_board", "args": {"since": 2}}}
    if gstep == 2:
        assert f"PING {ping_num}" in raw_txt, f"Gemini did not see PING {ping_num}"
        gemini_replied_r1.set()
        if opt.mode in ("kill", "bare"):
            return {"text": "Received round 1 cleanly."}
        return {"functionCall": {"name": "post_message", "args": {"text": f"@codex PONG {ping_num + 7}"}}}
    if gstep == 3:
        return {"functionCall": {"name": "swarm_wait", "args": {"since": 4, "mentions_only": True}}}
    if opt.mode == "repeat":
        if gstep == 4:
            return {"functionCall": {"name": "read_board", "args": {"since": 4}}}
        if gstep == 5:
            assert f"PING {ping_num + 1}" in raw_txt, f"Gemini did not see round 2 PING {ping_num + 1}"
            return {"functionCall": {"name": "post_message", "args": {"text": f"@codex PONG {ping_num + 8}"}}}
        if gstep == 6:
            return {"functionCall": {"name": "swarm_wait", "args": {"since": 6, "mentions_only": True}}}
    return {"text": "Gemini finished."}

def codex_posts():
    board = next((cli / "brain").glob("*/.system_generated/swarm/board.jsonl"))
    return [m["text"] for m in map(json.loads, board.read_text().splitlines()) if m["agent"] == "codex"]

class StubServer(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"models":[]}')
    def do_POST(self):
        # The app-server can retry a disconnected response. Never let a retry
        # hide a failed assertion in this background HTTP handler.
        try:
            self.serve_model()
        except (ConnectionResetError, BrokenPipeError):
            pass  # A stopped/aborted turn can close its HTTP stream.
        except Exception as exc:
            traceback.print_exc()
            stub_errors.append(repr(exc))
            self.send_error(400, "offline model assertion failed")
    def serve_model(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path.startswith("/v1/responses"):
            payload = handle_codex_responses(json.loads(body))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(payload)
            return
        if "countTokens" in self.path:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"totalTokens": 12}')
            return
        part = handle_gemini_req(body)
        out = json.dumps({"candidates": [{"index": 0, "content": {"role": "model", "parts": [part]}, "finishReason": "STOP"}]})
        self.send_response(200)
        if "streamGenerateContent" in self.path:
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(("data: " + out + "\n\n").encode())
        else:
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(out.encode())

srv = ThreadingHTTPServer(("127.0.0.1", 0), StubServer)
threading.Thread(target=srv.serve_forever, daemon=True).start()
addr = f"127.0.0.1:{srv.server_port}"
url = f"http://{addr}"

(cli / "settings.json").write_text(json.dumps({
    "modelProvider": "gemini",
    "customModelsConfig": {
        "customModels": {
            "e2e-front": {"modelName": f"gemini-api://{addr}/models/e2e-front", "label": "Local UI"}
        }
    }
}))
(cxhome / "config.toml").write_text(f'''
model = "gpt-5.4"
model_provider = "offline"
{ 'model_reasoning_effort = "low"' if opt.default_effort else '' }
[model_providers.offline]
name = "Local"
base_url = "{url}/v1"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false
''')
if code_mode:
    with (cxhome / "config.toml").open("a") as f:
        f.write("\n[features]\ncode_mode = true\ncode_mode_only = true\n")

trace = root / "trace.jsonl"
monitor = root / "monitor.json"

argv = [
    str(binary),
    "--project", str(project),
    "--agy", str(agy_bin),
    "--codex", str(codex_bin),
    "--model", "Local UI",
    "--codex-model", "gpt-5.4",
    "--timeout", "60s",
    "--monitor-file", str(monitor),
    "--trace", str(trace),
]
if opt.mode == "resume":
    argv += ["--max-turns", "2"]
elif opt.mode == "tokens":
    argv += ["--max-codex-tokens", "40"]
elif opt.mode == "limit":
    argv += ["--max-tools", "1"]
if opt.workspace != "inherit":
    argv += ["--sandbox", "workspace-write"]
argv.append(task_marker)

daemon_root = root / "daemon"
env = {
    "PATH": os.environ["PATH"],
    "HOME": str(home),
    "CODEX_HOME": str(cxhome),
    "TMPDIR": str(tmp),
    "AGY_SWARM_DAEMON_ROOT": str(daemon_root),
    "AGY_CLI_DISABLE_AUTO_UPDATE": "true",
    "LANG": "C.UTF-8" if sys.platform == "linux" else "en_US.UTF-8",
    "TERM": "xterm-256color",
    "GEMINI_API_KEY": "e2e-secret",
    "GOOGLE_GEMINI_BASE_URL": url,
    "NO_PROXY": "127.0.0.1,localhost",
    "BROWSER": "/usr/bin/false",
}

if opt.workspace != "inherit":
    for args in (["init", "-b", "main"], ["add", "fixture.txt"],
                 ["-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "-m", "test fixture"]):
        subprocess.run(["git", *args], cwd=project, env=env, check=True)

if opt.mode == "bare" or print_mode:
    if opt.mode == "group-kill":
        wrapper = root / "codex.sh"
        wrapper.write_text(f'#!/bin/sh\necho $$ >> {shlex.quote(str(root / "pids"))}\nexec {shlex.quote(str(codex_bin))} "$@"\n')
        wrapper.chmod(0o700)
        codex_bin = wrapper
    install = [str(binary), "install", "--agy", str(agy_bin), "--codex", str(codex_bin)]
    if opt.workspace != "inherit":
        install += ["--sandbox", "workspace-write"]
    if opt.inherit:
        install += ["--relay-model", "inherit"]
    res = subprocess.run(install, env=env, cwd=project, capture_output=True, text=True, check=True)
    cfg = json.loads((home / ".gemini/config/agy-codex-swarm.json").read_text())
    assert (cfg["relay_model"] == "inherit") == opt.inherit
    print(res.stdout.strip(), flush=True)
    argv = [str(agy_bin), "--new-project", "--sandbox", "--model", "Local UI", "-i", f"/swarm {task_marker}"]

def check_daemon_cleanup():
    wait_until(lambda: not any(p.name != "by-cid" for p in daemon_root.glob("*")), "daemon leaked after agy exited", 6)
    note("auto_daemon_cleaned_up_ok")

def run_print(*args):
    result = subprocess.run([str(agy_bin), *args, "--sandbox", "--model", "Local UI",
                             "--print-timeout", "30s", "--print", "/swarm offline test"],
                            cwd=project, env=env, capture_output=True, text=True, timeout=40)
    assert not stub_errors, stub_errors
    assert result.returncode == 0, (result.stdout, result.stderr)
    check_daemon_cleanup()

if print_mode:
    try:
        run_print("--new-project")
        if opt.mode == "restart":
            assert codex_gen == 2
            restarted.set()
            run_print("--conversation", roster()["coordinator"]["conversation_id"])
            assert len(list(cxhome.rglob("rollout-*.jsonl"))) == 1, "a new thread was started"
        if code_mode:
            assert codex_done.is_set() and codex_posts() == reports
        elif opt.mode == "group-kill":
            assert kill_triggered.is_set()
        else:
            board = next((cli / "brain").glob("*/.system_generated/swarm/board.jsonl"))
            posts = [(m["agent"], m["text"]) for m in map(json.loads, board.read_text().splitlines())]
            expected = ("codex", "RESTORED_BY_CODEX") if opt.mode == "restart" else ("codex-helper", f"@gemini NONCE {nonce}")
            assert posts.count(expected) == 1, posts
            if opt.mode == "nested":
                assert roster()["codex-helper"]["added_by"] == "gemini"
        assert snapshot(project) == before_project
        print(f"PASS mode={opt.mode} workspace={opt.workspace}", flush=True)
    finally:
        srv.shutdown()
        shutil.rmtree(root, ignore_errors=True)
    sys.exit(0)

tc = ["tmux", "-f", "/dev/null", "-S", str(root / "tmux.sock")]
def tm(*a):
    return subprocess.run(tc + list(a), env=env, cwd=project, capture_output=True, text=True, timeout=5).stdout

def trace_rows():
    if not trace.exists():
        return []
    return [json.loads(line) for line in trace.read_text().splitlines() if line.strip().startswith("{")]

def capture(name):
    p = tm("capture-pane", "-p")
    (root / f"{name}.txt").write_text(p)
    return p

def wait_for_idle_roster():
    # codex_done fires before the final native swarm_wait. The tmux view
    # can lag even after agy has persisted the worker's wake mode.
    if "Roster ·" not in tm("capture-pane", "-p"):
        tm("send-keys", "M-s")
    deadline = time.monotonic() + 12
    while True:
        pane = capture("done")
        if "Roster · 3 members, 3 waiting" in pane and parked("codex"):
            return pane
        if time.monotonic() >= deadline:
            raise AssertionError(f"Expected 3/3 native waiting and Codex parked:\n{pane}")
        time.sleep(0.2)

def assert_codex_transcript_idle():
    members_path = next(home.rglob("members.json"))
    cid = json.loads(members_path.read_text())["members"]["codex"]["conversation_id"]
    tr_path = cli / "brain" / cid / ".system_generated/logs/transcript.jsonl"
    assert tr_path.exists(), f"missing codex transcript: {tr_path}"
    lines = [json.loads(line) for line in tr_path.read_text().splitlines() if line.strip()]
    results = []
    for step in reversed(lines):
        if step.get("type") == "GENERIC":
            results.insert(0, step)
            continue
        assert step.get("type") == "PLANNER_RESPONSE", f"codex transcript ended on {step}"
        calls = step.get("tool_calls") or []
        if not calls:
            assert not results, f"unexpected trailing tool results: {results}"
            return
        wait_idx = next((idx for idx, c in enumerate(calls) if c.get("name") == "swarm_wait"), -1)
        assert wait_idx >= 0 and len(results) >= len(calls) and results[wait_idx].get("status") == "DONE", (
            f"codex transcript did not end idle (Swarm UI would show working): step={step} results={results}"
        )
        return
    raise AssertionError("empty codex transcript")

runner = root / "run.sh"
runner.write_text(f"#!/bin/sh\n{' '.join(shlex.quote(a) for a in argv)}\necho $? > {shlex.quote(str(root / 'exit'))}\n")
runner.chmod(0o700)
tm("new-session", "-d", "-x", "130", "-y", "38", str(runner))

try:
    # Dismiss onboarding wizard
    for _ in range(30):
        time.sleep(0.3)
        p = tm("capture-pane", "-p")
        if "Choose your color scheme" in p:
            tm("send-keys", "Enter")
        elif "Interactions data" in p:
            if "[x]" in p:
                tm("send-keys", "Enter")
                time.sleep(0.2)
            tm("send-keys", "Down")
            time.sleep(0.15)
            tm("send-keys", "Right")
            time.sleep(0.15)
            tm("send-keys", "Enter")
            break
        elif codex_in_turn1.is_set():
            break

    if opt.mode in ("bare", "normal", "repeat", "resume", "kill"):
        assert codex_in_turn1.wait(20), f"Codex never entered turn 1; pane:\n{capture('fail_t1')}"
        time.sleep(1.0)
        tm("send-keys", "M-s")
        time.sleep(1.0)
        p_work = capture("working")
        assert "🐝 codex" in p_work and "● working" in p_work, f"Expected native ● working for codex:\n{p_work}"
        assert "unknown (external)" not in p_work, f"Unexpected external fallback:\n{p_work}"
        if opt.mode == "bare":
            assert "gpt-6.3-astra (high)" in p_work, f"Expected dynamic model in Roster:\n{p_work}"
        note("roster_working_ok")
        allow_codex_finish1.set()
    else:
        allow_codex_finish1.set()

    if opt.mode == "bare":
        assert gemini_replied_r1.wait(20), f"Gemini did not receive round 1 in bare mode:\n{capture('fail_bare_r1')}"
        time.sleep(1.5)
        # Switch model mid-session via bare agy user prompt!
        if "Roster ·" in tm("capture-pane", "-p"):
            tm("send-keys", "q")
            time.sleep(0.3)
        tm("send-keys", "-l", f"Switch codex to {switch_model} and ping @codex")
        tm("send-keys", "Enter")
        assert codex_done.wait(25), f"bare mode round 2 did not finish:\n{capture('fail_bare_r2')}"
        assert any(e["tag"] == "codex_models_discovered" for e in events), "model/list not injected"
        assert any(e["tag"] == "dynamic_model_switch_verified" for e in events), "mid-session model switch did not apply"
        p_done = wait_for_idle_roster()
        assert "gpt-6.2-sol (low)" in p_done and "○ waiting" in p_done, f"Expected switched model in Roster:\n{p_done}"
        assert_codex_transcript_idle()
        note("bare_dynamic_switch_roster_ok")
    elif opt.mode == "kill":
        assert kill_triggered.wait(20), "kill was not triggered"
        time.sleep(2.5)
        rows = trace_rows()
        assert any(r.get("event") == "codex_stopped" for r in rows), f"missing codex_stopped after kill: {rows}"
        p_kill = capture("killed")
        note("kill_verified")
    elif opt.mode in ("tokens", "limit"):
        deadline = time.time() + 20
        while time.time() < deadline:
            if any(r.get("event") == "codex_stopped" for r in trace_rows()):
                break
            time.sleep(0.25)
        rows = trace_rows()
        assert any(r.get("event") == "codex_stopped" for r in rows), f"budget did not stop codex: {rows}"
        # Front agy MUST remain alive after Codex budget stop!
        assert not (root / "exit").exists(), "front agy was unexpectedly killed on Codex budget stop!"
        note("graceful_budget_stop_ok")
    elif opt.mode == "builtin":
        deadline = time.time() + 20
        while time.time() < deadline and not any(e["tag"] == "builtin_verified" for e in events):
            time.sleep(0.2)
        assert any(e["tag"] == "builtin_verified" for e in events), f"builtin verification failed:\n{capture('fail_builtin')}"
    elif opt.mode == "steer":
        assert codex_done.wait(20), f"steer mode did not complete:\n{capture('fail_steer')}"
        assert any(e["tag"] == "steer_confirmed" for e in events), "steer was not observed by Codex"
        wait_until(lambda: parked("codex"), "Codex did not park after reading the reminder")
        assert codex_posts() == [f"@gemini STEER_ACK {ping_num}"], codex_posts()
        assert sum(r["event"] == "codex_steered" for r in trace_rows()) == 1
        assert sum(r["event"] == "codex_turn_start" for r in trace_rows()) == 1
    else:
        if opt.retry_relay:
            deadline = time.time() + 12
            while time.time() < deadline and not any(r["event"] == "codex_relay_unconfirmed" for r in trace_rows()):
                time.sleep(0.1)
            assert any(r["event"] == "codex_relay_unconfirmed" for r in trace_rows())
            board = next(home.rglob("board.jsonl"))
            assert f"PING {ping_num}" not in board.read_text()
            time.sleep(0.75)
            if "Roster ·" in tm("capture-pane", "-p"):
                tm("send-keys", "q")
                time.sleep(0.25)
            tm("send-keys", "-l", "RETRY_UNSENT")
            tm("send-keys", "Enter")
        assert codex_done.wait(25), f"codex did not finish:\n{capture('fail_done')}"
        if opt.retry_relay:
            assert retry_sent.is_set() and board.read_text().count(f"PING {ping_num}") == 1
            replies = [json.loads(line) for line in board.read_text().splitlines()]
            assert sum(m["agent"] == "gemini" and m["text"] == f"@codex PONG {ping_num + 7}" for m in replies) == 1
        p_done = wait_for_idle_roster()
        assert "gpt-5.4" in p_done and "○ waiting" in p_done, f"Expected codex gpt-5.4 ○ waiting:\n{p_done}"
        assert "unknown (external)" not in p_done, f"Unexpected unknown (external):\n{p_done}"
        if opt.mode == "resume":
            assert "[stopped] gpt-5.4" in p_done, f"Expected [stopped] gpt-5.4 after max-turns:\n{p_done}"
            assert any(r.get("event") == "codex_turn_limit" for r in trace_rows()), "missing codex_turn_limit"
        assert_codex_transcript_idle()
        if opt.mode == "repeat":
            assert sum(r["event"] == "codex_turn_start" for r in trace_rows()) == 3
            assert sum(r["event"] == "codex_thread" for r in trace_rows()) == 1
        note("roster_3_of_3_waiting_ok")

    if opt.workspace != "inherit":
        assert any(e["tag"] == "worker_workspace_verified" for e in events)
    # Exit cleanly via /exit
    if "Roster ·" in tm("capture-pane", "-p"):
        tm("send-keys", "q")
        time.sleep(0.3)
    tm("send-keys", "Escape")
    time.sleep(0.15)
    tm("send-keys", "C-u")
    tm("send-keys", "-l", "/exit")
    tm("send-keys", "Enter")
    deadline = time.time() + 10
    while time.time() < deadline and not (root / "exit").exists():
        time.sleep(0.2)
    assert (root / "exit").exists(), "agy-codex-swarm did not exit cleanly on /exit"
    assert (root / "exit").read_text().strip() == "0", f"non-zero exit: {(root / 'exit').read_text()}"

    # Verify zero project directory mutation (even with --conflict!)
    assert snapshot(project) == before_project, "PROJECT DIRECTORY WAS MODIFIED!"
    if opt.mode == "bare":
        # Verify auto-spawned daemon exited cleanly & removed its socket directory after bare agy exited!
        check_daemon_cleanup()
    else:
        # Verify monitor file finalized to closed with 0600 permissions
        assert (monitor.stat().st_mode & 0o777) == 0o600
        mon_data = json.loads(monitor.read_text())
        assert mon_data["state"] == "closed", f"monitor not closed: {mon_data}"

    assert not stub_errors, stub_errors
    print(f"PASS mode={opt.mode} conflict={opt.conflict} relay_calls={relay_calls}", flush=True)
finally:
    tm("kill-server")
    srv.shutdown()
    if stub_errors:
        print("STUB FAILURES", stub_errors, file=sys.stderr)
    shutil.rmtree(root, ignore_errors=True)
