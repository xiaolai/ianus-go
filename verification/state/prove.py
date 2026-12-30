"""Run ianus-go Stage 1 state models against a pinned, bootstrapped Rattle checkout."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

import oracle

HERE = Path(__file__).resolve().parent
PIN = "3237c1496bb7566637d2bacf51c67d8c984d4e56"
SPEC = {"BUILD.bazel", "src/main.rt", "proofs/Lib.antt"}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def stage_spec(source, pkg):
    entries = {path.relative_to(source).as_posix(): path for path in source.rglob("*")}
    if (source.is_symlink() or set(entries) != SPEC | {"src", "proofs"}
            or any(p.is_symlink() for p in entries.values())
            or not all(entries[name].is_file() for name in SPEC)):
        raise ValueError(f"unexpected Rattle package contents: {sorted(entries)}")
    hashes = {}
    for name in sorted(SPEC):
        content = entries[name].read_bytes()
        (pkg / name).parent.mkdir(exist_ok=True)
        (pkg / name).write_bytes(content)
        hashes[name] = digest(content)
    return hashes


def require_new(out):
    if out.exists() or out.is_symlink():
        raise FileExistsError(f"provide a new output directory: {out}")


def prove(root, out):
    require_new(out)
    rev = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if rev != PIN:
        raise ValueError(f"unexpected toolchain revision: {rev} != {PIN}")
    subprocess.run(["git", "diff", "--exit-code", "--quiet", "HEAD"], cwd=root, check=True)

    # INV_ORACLE_BEFORE_FREEZE: run independent oracle self-test before proving.
    oracle.verify_oracle_invariants(oracle.build_cases())

    with tempfile.TemporaryDirectory(dir=root, prefix="ianus_state_") as tmp:
        pkg = Path(tmp)
        hashes = stage_spec(HERE / "rattle", pkg)
        hashes.update({f: digest((HERE / f).read_bytes()) for f in ("prove.py", "oracle.py")})
        src = pkg / "src/main.rt"
        original = src.read_text()
        predicates, split, _ = original.partition("#[unconfined]\nfn main()")
        if not split or predicates.count("#[total]") != 5:
            raise ValueError("unexpected predicate layout")
        postconditions = len(re.findall(r"\bensures\s*\{", predicates))
        escaped = re.findall(
            r"\b(admit|axiom|sorry|assume|unsafe|unconfined|unchecked)\b",
            predicates + (pkg / "proofs/Lib.antt").read_text(),
        )
        if escaped:
            raise ValueError(f"proof escape detected: {escaped}")

        command = ["bazel", "build", "--jobs=4", f"//{pkg.name}:state_model"]
        subprocess.run(command, cwd=root, timeout=600, check=True)
        payload = oracle.check(root / "bazel-bin" / pkg.name / "state_model")

        # Negative controls: deliberately break one load-bearing invariant per machine.
        controls = [
            (
                "server_resurrect_stopped",
                "server_step",
                "cur ≡ 4 → result.next_state ≡ 4",
                "ServerDecision { valid: 0, next_state: 4, detach: 0, replay: 0, attempt_op: 0 }\n        }\n    } else if ev == 6",
                "ServerDecision { valid: 0, next_state: 0, detach: 0, replay: 0, attempt_op: 0 }\n        }\n    } else if ev == 6",
            ),
            (
                "server_crash_replay",
                "server_step",
                "result.replay ≡ 0",
                "if ev == 2 {\n            ServerDecision { valid: 1, next_state: 2, detach: 0, replay: 0, attempt_op: 0 }\n        } else if ev == 4 {\n            if attempts < max_attempts {\n                ServerDecision { valid: 1, next_state: 3, detach: 1, replay: 0, attempt_op: 1 }",
                "if ev == 2 {\n            ServerDecision { valid: 1, next_state: 2, detach: 0, replay: 0, attempt_op: 0 }\n        } else if ev == 4 {\n            if attempts < max_attempts {\n                ServerDecision { valid: 1, next_state: 3, detach: 1, replay: 1, attempt_op: 1 }",
            ),
            (
                "server_backoff_bypass",
                "server_step",
                "(max_attempts ≤ attempts)",
                "if ev == 2 {\n            ServerDecision { valid: 1, next_state: 2, detach: 0, replay: 0, attempt_op: 0 }\n        } else if ev == 4 {\n            if attempts < max_attempts",
                "if ev == 2 {\n            ServerDecision { valid: 1, next_state: 2, detach: 0, replay: 0, attempt_op: 0 }\n        } else if ev == 4 {\n            if attempts <= max_attempts",
            ),
            (
                "session_stale_gen_resume",
                "session_step",
                "gen_match ≡ 0 → result.next_state ≡ 3",
                "SessionDecision { valid: 0, next_state: 3, fenced: 1 }",
                "SessionDecision { valid: 0, next_state: 0, fenced: 1 }",
            ),
            (
                "turn_terminal_overwrite",
                "turn_step",
                "result.next_state ≡ cur",
                "TurnDecision { valid: 1, next_state: cur, next_committed: committed, replay_allowed: 0, fail_approvals: 0 }",
                "TurnDecision { valid: 1, next_state: 5, next_committed: committed, replay_allowed: 0, fail_approvals: 0 }",
            ),
            (
                "turn_commit_rollback",
                "turn_step",
                "committed ≡ 1 → result.next_committed ≡ 1",
                "TurnDecision { valid: 1, next_state: 6, next_committed: committed, replay_allowed: 0, fail_approvals: 1 }",
                "TurnDecision { valid: 1, next_state: 6, next_committed: 0, replay_allowed: 0, fail_approvals: 1 }",
            ),
            (
                "account_native_slot_bypass",
                "account_admit",
                "(mode ≡ 1) × (native_slot_taken ≡ 1) → result.allowed ≡ 0",
                "else if (mode == 1) & (native_slot_taken == 1)",
                "else if (mode == 2) & (native_slot_taken == 1)",
            ),
        ]
        control_results = []
        for name, fn, expected_clause, old, new in controls:
            if original.count(old) != 1:
                raise ValueError(f"negative control {name} site count != 1: {original.count(old)}")
            src.write_text(original.replace(old, new))
            run = subprocess.run(
                command, cwd=root, timeout=600,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )
            ok = (run.returncode != 0
                  and f"`{fn}` has goals that its tactic doesn't prove" in run.stdout
                  and expected_clause in run.stdout
                  and f"{fn}-returns-clause-" in run.stdout)
            if not ok:
                raise ValueError(f"negative control {name} inconclusive (rc={run.returncode}): {run.stdout[-1500:]}")
            control_results.append({"name": name, "function": fn, "clause": expected_clause, "rejected": True})
        src.write_text(original)

    vectors = (json.dumps(payload, separators=(",", ":")) + "\n").encode()
    receipt = {
        "rattle_sha": PIN,
        "inputs": hashes,
        "proof_escapes": 0,
        "total_functions": 5,
        "postconditions": postconditions,
        "oracle_passed": True,
        "prover_available": True,
        "cases": len(payload["cases"]),
        "counts": payload["counts"],
        "negative_controls": control_results,
        "vectors_sha256": digest(vectors),
        "result": "PROVED",
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as staging:
        stage = Path(staging)
        (stage / "vectors.json").write_bytes(vectors)
        (stage / "vectors.json.sha256").write_text(digest(vectors) + "  vectors.json\n")
        (stage / "proof_receipt.json").write_text(json.dumps(receipt, sort_keys=True, indent=2) + "\n")
        require_new(out)
        stage.rename(out)
    print(json.dumps(receipt, sort_keys=True, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rattle-root", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    prove(args.rattle_root.resolve(), args.out_dir.absolute())
