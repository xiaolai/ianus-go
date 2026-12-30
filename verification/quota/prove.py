"""Run ianus-go IG-S04 quota model against a pinned, bootstrapped Rattle checkout."""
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

    with tempfile.TemporaryDirectory(dir=root, prefix="ianus_quota_") as tmp:
        pkg = Path(tmp)
        hashes = stage_spec(HERE / "rattle", pkg)
        hashes.update({f: digest((HERE / f).read_bytes()) for f in ("prove.py", "oracle.py")})
        src = pkg / "src/main.rt"
        original = src.read_text()
        predicates, split, _ = original.partition("#[unconfined]\nfn main()")
        if not split or predicates.count("#[total]") != 6:
            raise ValueError("unexpected predicate layout")
        postconditions = len(re.findall(r"\bensures\s*\{", predicates))
        escaped = re.findall(
            r"\b(admit|axiom|sorry|assume|unsafe|unconfined|unchecked)\b",
            predicates + (pkg / "proofs/Lib.antt").read_text(),
        )
        if escaped:
            raise ValueError(f"proof escape detected: {escaped}")

        command = ["bazel", "build", "--jobs=4", f"//{pkg.name}:quota_model"]
        subprocess.run(command, cwd=root, timeout=600, check=True)
        payload = oracle.check(root / "bazel-bin" / pkg.name / "quota_model")

        # 10 negative controls: deliberately break one load-bearing invariant per mutant.
        controls = [
            (
                "active_error_zeros_remaining",
                "apply_active_probe",
                "result.remaining_bp ≡ rem",
                "if b_hs == 1 {\n                QuotaDecision { applied: 1, has_snapshot: 1, generation: b_gen, observed_at: b_obs, stale: 1, window_status: b_ws, remaining_bp: b_rem, cooldown_until: b_cdu, cooldown_kind: b_cdk }",
                "if b_hs == 1 {\n                QuotaDecision { applied: 1, has_snapshot: 1, generation: b_gen, observed_at: b_obs, stale: 1, window_status: 3, remaining_bp: 0, cooldown_until: b_cdu, cooldown_kind: b_cdk }",
            ),
            (
                "active_unknown_becomes_zero",
                "apply_active_probe",
                "result.remaining_bp ≡ (pos 0 -ℤ pos 1)",
                "QuotaDecision { applied: 1, has_snapshot: 1, generation: b_gen, observed_at: p_obs, stale: 0, window_status: 0, remaining_bp: -1, cooldown_until: b_cdu, cooldown_kind: b_cdk }\n        } else if (p_rem < 0)",
                "QuotaDecision { applied: 1, has_snapshot: 1, generation: b_gen, observed_at: p_obs, stale: 0, window_status: 3, remaining_bp: 0, cooldown_until: b_cdu, cooldown_kind: b_cdk }\n        } else if (p_rem < 0)",
            ),
            (
                "active_clears_timeout_cooldown",
                "apply_active_probe",
                "result.cooldown_kind ≡ 2",
                "let n_ws = if p_rem == 0 { 3 } else if p_rem <= low_bp { 2 } else { 1 };\n            let clear_cd = (b_cdk == 1) & (p_rem > 0);",
                "let n_ws = if p_rem == 0 { 3 } else if p_rem <= low_bp { 2 } else { 1 };\n            let clear_cd = (b_cdk != 0) & (p_rem > 0);",
            ),
            (
                "active_clears_429_at_zero",
                "apply_active_probe",
                "result.cooldown_kind ≡ 1",
                "let n_ws = if p_rem == 0 { 3 } else if p_rem <= low_bp { 2 } else { 1 };\n            let clear_cd = (b_cdk == 1) & (p_rem > 0);",
                "let n_ws = if p_rem == 0 { 3 } else if p_rem <= low_bp { 2 } else { 1 };\n            let clear_cd = b_cdk == 1;",
            ),
            (
                "active_stale_gen_accepted",
                "apply_active_probe",
                "req_gen < cur_gen",
                "else if (ok > 1) | (has_val > 1) | (low_bp < 0) | (low_bp > 10000) {\n        QuotaDecision { applied: 0, has_snapshot: hs, generation: cur_gen, observed_at: obs, stale: st, window_status: ws, remaining_bp: rem, cooldown_until: cdu, cooldown_kind: cdk }\n    } else if req_gen < cur_gen {",
                "else if (ok > 1) | (has_val > 1) | (low_bp < 0) | (low_bp > 10000) {\n        QuotaDecision { applied: 0, has_snapshot: hs, generation: cur_gen, observed_at: obs, stale: st, window_status: ws, remaining_bp: rem, cooldown_until: cdu, cooldown_kind: cdk }\n    } else if req_gen == 999999999 {",
            ),
            (
                "active_new_gen_leaks_cooldown",
                "apply_active_probe",
                "result.cooldown_until ≡ 0",
                "let b_cdu = if new_gen { 0 } else { cdu };\n        let b_cdk = if new_gen { 0 } else { cdk };\n        if ok == 0",
                "let b_cdu = cdu;\n        let b_cdk = cdk;\n        if ok == 0",
            ),
            (
                "passive_429_clobbers_remaining",
                "apply_passive_signal",
                "result.remaining_bp ≡ rem",
                "QuotaDecision { applied: 1, has_snapshot: b_hs, generation: b_gen, observed_at: b_obs, stale: b_st, window_status: b_ws, remaining_bp: b_rem, cooldown_until: n_cdu, cooldown_kind: 1 }",
                "QuotaDecision { applied: 1, has_snapshot: 1, generation: b_gen, observed_at: p_obs, stale: 0, window_status: 3, remaining_bp: 0, cooldown_until: n_cdu, cooldown_kind: 1 }",
            ),
            (
                "passive_429_non_monotonic_until",
                "apply_passive_signal",
                "cdu ≤ result.cooldown_until",
                "} else if hit_429 == 1 {\n            let n_cdu = if b_cdu >= p_cdu { b_cdu } else { p_cdu };",
                "} else if hit_429 == 1 {\n            let n_cdu = p_cdu;",
            ),
            (
                "gen_bump_leaks_snapshot",
                "apply_generation_bump",
                "result.has_snapshot ≡ 0",
                "QuotaDecision { applied: 1, has_snapshot: 0, generation: new_gen, observed_at: 0, stale: 0, window_status: 0, remaining_bp: -1, cooldown_until: 0, cooldown_kind: 0 }",
                "QuotaDecision { applied: 1, has_snapshot: hs, generation: new_gen, observed_at: obs, stale: st, window_status: ws, remaining_bp: rem, cooldown_until: cdu, cooldown_kind: cdk }",
            ),
            (
                "freshness_skips_ttl_expiry",
                "evaluate_freshness",
                "result.stale ≡ 1",
                "QuotaDecision { applied: 1, has_snapshot: 1, generation: cur_gen, observed_at: obs, stale: 1, window_status: ws, remaining_bp: rem, cooldown_until: cdu, cooldown_kind: cdk }",
                "QuotaDecision { applied: 0, has_snapshot: 1, generation: cur_gen, observed_at: obs, stale: 0, window_status: ws, remaining_bp: rem, cooldown_until: cdu, cooldown_kind: cdk }",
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
                raise ValueError(f"negative control {name} inconclusive (rc={run.returncode}): {run.stdout[-1800:]}")
            control_results.append({"name": name, "function": fn, "clause": expected_clause, "rejected": True})
        src.write_text(original)

    vectors = (json.dumps(payload, separators=(",", ":")) + "\n").encode()
    receipt = {
        "rattle_sha": PIN,
        "inputs": hashes,
        "proof_escapes": 0,
        "total_functions": 6,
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
