"""Instrument a clean disposable checkout of 73c395f6, 6518f949 or the fix.

Run from the root with python3 tools/clone3-ab/install.py, then build the
clone3_ab example. Run only in a fresh Delegate=yes user scope with both
NATIVELINK_TEST_DELEGATED_CGROUP=1 and NATIVELINK_CGROUP_DELEGATED=1.
"""

from pathlib import Path

here = Path(__file__).resolve().parent
worker = Path("nativelink-worker")
manager = worker / "src/running_actions_manager.rs"
example = worker / "examples/clone3_ab.rs"
group_path = worker / "src/action_cgroup.rs"
grouped = worker / "src/action_cgroup/launcher/spawn.rs"
source = manager.read_text()
candidate = "static SPAWNS:" in source
if example.exists() or "pub mod ab_trace" in source:
    raise SystemExit("Use an uninstrumented worker checkout")


def replace(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"Expected exactly one occurrence of {old!r}")
    return text.replace(old, new)


# Use the revision's own inner_execute closure, checkout, spawn and output
# handling with a synthetic action instead of constructing a CAS or scheduler.
start = source.index("let spawn = move |command: ActionCommand|" if candidate
                     else "let spawn = |mut command_builder: process::Command|")
end = source.index("// The reservation the scheduler placed", start)
body = source[start:end]
body = (body.replace("self.running_actions_manager.processes", "registry")
        .replace("self.memory_watch", "watch")
        .replace("self.action_info.priority", "priority")
        .replace("self.kill", "kill")
        .replace("self.running_actions_manager.use_namespaces", "UseNamespaces::No"))
body = replace(body, "let (mut child_process,", """
        assert!(action_group.is_some(), "delegation unavailable");
        let (mut child_process,""")
body = replace(body, "= spawn_action(", "= measure(SPAWN, spawn_action(")
body = replace(body, "spawn,\n        )", "spawn,\n        ))")
setup = ""
if candidate:
    setup = """let (kill, _rx) = ActionKill::new();
    let processes = registry;
    let cwd = command_directory;"""
    code = grouped.read_text()
    trace = "crate::running_actions_manager::ab_trace"
    job = f"{trace}::queued({trace}::SPAWN_JOB, spawn)"
    if "placement(spawn)" in code:
        body = replace(body, "placement(move || {", "placement(queued(CHECKOUT_JOB, move || {")
        body = replace(body, "transpose()\n        })", "transpose()\n        }))")
        code = replace(code, "placement(spawn)", f"placement({job})")
    else:
        checkout = 'spawn_blocking!("checkout_action_group", '
        body = replace(body, checkout, "submission(CHECKOUT_SUBMIT, || " + checkout + "queued(CHECKOUT_JOB, ")
        body = replace(body, "transpose()\n        })", "transpose()\n        })))")
        spawn = 'nativelink_util::spawn_blocking!("spawn_grouped_action", '
        code = replace(code, spawn + "spawn)", f"{trace}::submission(13, || {spawn}{job}))")
    # Record only in the parent. The raw clone child must stay fork-safe.
    for marker in ["let pid = if fast {", "let pid = unsafe { libc::syscall(libc::SYS_clone3", "let mut fd = -1;"]:
        if marker in code:
            code = replace(code, marker, "let stamp = std::time::Instant::now(); " + marker)
    code = code.replace("if pid < 0 {", f"if pid > 0 {{ {trace}::record_clone(stamp); }} if pid < 0 {{")
else:
    body = replace(body, "let mut action_group =", "let checkout = Clock::new(CHECKOUT); let mut action_group =")
    body = replace(body, "assert!(action_group", "drop(checkout); assert!(action_group")
    spawn = "let (child_process, process_group) = registry.spawn("
    body = replace(body, spawn, "let timer = Clock::new(DIRECT); " + spawn)
    body = replace(body, "let owned_child =", "drop(timer); let owned_child =")

groups = group_path.read_text()
for name, index in [("populated", 15), ("oom_counts", 16)]:
    begin = groups.index("{", groups.index(f"fn {name}(")) + 1
    timer = f"\n    let _read = crate::running_actions_manager::ab_trace::Clock::new({index});"
    groups = groups[:begin] + timer + groups[begin:]

module = (here / "trace.rs").read_text()
module = replace(module, "// INSERT_EXECUTE", body)
module = replace(module, "// INSERT_KILL", setup)
if candidate:
    grouped.write_text(code)
group_path.write_text(groups)
manager.write_text(source + "\npub mod ab_trace {\n" + module + "\n}\n")
example.parent.mkdir(exist_ok=True)
example.write_text((here / "main.rs").read_text())
