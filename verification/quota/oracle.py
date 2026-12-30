"""Independent Python reference oracle for ianus-go IG-S04 quota reducer.

Written directly from QUOTA_OBSERVER_SPEC.md with zero dependency on main.rt.
Checks systematic boundary matrices, canonical-invariant violations, and
fail-closed out-of-range sentinels across all 6 pure functions.
"""
import argparse
import json
import subprocess
import sys

# Window status constants
WS_UNKNOWN, WS_AVAILABLE, WS_LOW, WS_EXHAUSTED = range(4)

# Cooldown kind constants
CD_NONE, CD_QUOTA_429, CD_TIMEOUT = range(3)

MIN_BP, MAX_BP = 0, 10000
UNKNOWN_BP = -1


def _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
    if hs not in (0, 1) or gen < 1 or st not in (0, 1):
        return False
    if ws not in (WS_UNKNOWN, WS_AVAILABLE, WS_LOW, WS_EXHAUSTED):
        return False
    if cdk not in (CD_NONE, CD_QUOTA_429, CD_TIMEOUT):
        return False
    if rem < UNKNOWN_BP or rem > MAX_BP:
        return False
    if hs == 0 and (obs != 0 or st != 0 or ws != WS_UNKNOWN or rem != UNKNOWN_BP):
        return False
    if ws == WS_UNKNOWN and rem != UNKNOWN_BP:
        return False
    if ws != WS_UNKNOWN and rem < MIN_BP:
        return False
    if ws == WS_EXHAUSTED and rem != 0:
        return False
    if ws in (WS_AVAILABLE, WS_LOW) and rem == 0:
        return False
    if (cdk == CD_NONE) != (cdu == 0):
        return False
    return True


def _safe_reset(gen):
    return (0, 0, gen if gen >= 1 else 1, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE)


def _keep(hs, gen, obs, st, ws, rem, cdu, cdk):
    return (0, hs, gen, obs, st, ws, rem, cdu, cdk)


def _classify(bp, low_bp):
    if bp == 0:
        return WS_EXHAUSTED
    if bp <= low_bp:
        return WS_LOW
    return WS_AVAILABLE


def ref_active(hs, gen, obs, st, ws, rem, cdu, cdk, req_gen, p_obs, ok, has_val, p_rem, low_bp):
    if not _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
        return _safe_reset(gen)
    if ok not in (0, 1) or has_val not in (0, 1) or not (0 <= low_bp <= MAX_BP):
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if req_gen < gen:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if req_gen == gen and hs == 1 and p_obs < obs:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)

    if req_gen > gen:
        b_hs, b_gen, b_obs, b_ws, b_rem, b_cdu, b_cdk = 0, req_gen, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE
    else:
        b_hs, b_gen, b_obs, b_ws, b_rem, b_cdu, b_cdk = hs, gen, obs, ws, rem, cdu, cdk

    if ok == 0:
        if b_hs == 1:
            return (1, 1, b_gen, b_obs, 1, b_ws, b_rem, b_cdu, b_cdk)
        return (1, 0, b_gen, 0, 0, WS_UNKNOWN, UNKNOWN_BP, b_cdu, b_cdk)

    if has_val == 0:
        return (1, 1, b_gen, p_obs, 0, WS_UNKNOWN, UNKNOWN_BP, b_cdu, b_cdk)

    if not (MIN_BP <= p_rem <= MAX_BP):
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)

    n_ws = _classify(p_rem, low_bp)
    if b_cdk == CD_QUOTA_429 and p_rem > 0:
        n_cdu, n_cdk = 0, CD_NONE
    else:
        n_cdu, n_cdk = b_cdu, b_cdk
    return (1, 1, b_gen, p_obs, 0, n_ws, p_rem, n_cdu, n_cdk)


def ref_passive(hs, gen, obs, st, ws, rem, cdu, cdk, req_gen, p_obs, has_sig, has_val, p_rem, low_bp, hit_429, p_cdu):
    if not _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
        return _safe_reset(gen)
    if has_sig not in (0, 1) or has_val not in (0, 1) or hit_429 not in (0, 1) or not (0 <= low_bp <= MAX_BP):
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if hit_429 == 1 and p_cdu == 0:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if has_sig == 1 and has_val == 1 and not (MIN_BP <= p_rem <= MAX_BP):
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if req_gen < gen:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if req_gen == gen and hs == 1 and p_obs < obs:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)

    new_gen = req_gen > gen
    if new_gen:
        b_hs, b_gen, b_obs, b_st, b_ws, b_rem, b_cdu, b_cdk = 0, req_gen, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE
    else:
        b_hs, b_gen, b_obs, b_st, b_ws, b_rem, b_cdu, b_cdk = hs, gen, obs, st, ws, rem, cdu, cdk

    if has_sig == 0 and hit_429 == 0:
        return (1 if new_gen else 0, b_hs, b_gen, b_obs, b_st, b_ws, b_rem, b_cdu, b_cdk)

    if has_sig == 1 and has_val == 1:
        n_ws = _classify(p_rem, low_bp)
        if hit_429 == 1:
            return (1, 1, b_gen, p_obs, 0, n_ws, p_rem, max(b_cdu, p_cdu), CD_QUOTA_429)
        if b_cdk == CD_QUOTA_429 and p_rem > 0:
            n_cdu, n_cdk = 0, CD_NONE
        else:
            n_cdu, n_cdk = b_cdu, b_cdk
        return (1, 1, b_gen, p_obs, 0, n_ws, p_rem, n_cdu, n_cdk)

    if hit_429 == 1:
        return (1, b_hs, b_gen, b_obs, b_st, b_ws, b_rem, max(b_cdu, p_cdu), CD_QUOTA_429)

    return (1, 1, b_gen, p_obs, 0, WS_UNKNOWN, UNKNOWN_BP, b_cdu, b_cdk)


def ref_timeout(hs, gen, obs, st, ws, rem, cdu, cdk, req_gen, p_cdu):
    if not _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
        return _safe_reset(gen)
    if p_cdu == 0 or req_gen < gen:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    if req_gen > gen:
        return (1, 0, req_gen, 0, 0, WS_UNKNOWN, UNKNOWN_BP, p_cdu, CD_TIMEOUT)
    return (1, hs, gen, obs, st, ws, rem, max(cdu, p_cdu), CD_TIMEOUT)


def ref_genbump(hs, gen, obs, st, ws, rem, cdu, cdk, new_gen):
    if not _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
        return _safe_reset(gen)
    if new_gen <= gen:
        return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)
    return (1, 0, new_gen, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE)


def ref_freshness(hs, gen, obs, st, ws, rem, cdu, cdk, now_ts, ttl_sec):
    if not _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
        return _safe_reset(gen)
    if hs == 1 and now_ts >= obs and (now_ts - obs) > ttl_sec and st == 0:
        return (1, 1, gen, obs, 1, ws, rem, cdu, cdk)
    return _keep(hs, gen, obs, st, ws, rem, cdu, cdk)


def ref_cooldown(hs, gen, obs, st, ws, rem, cdu, cdk, now_ts):
    if not _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk):
        return 0
    return 1 if cdk != CD_NONE and cdu > now_ts else 0


BASE_STATES = [
    # empty, gen=2, no cooldown
    (0, 2, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE),
    # empty, gen=2, active 429 cooldown
    (0, 2, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 500, CD_QUOTA_429),
    # empty, gen=2, active timeout cooldown
    (0, 2, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 500, CD_TIMEOUT),
    # snapshot UNKNOWN, fresh, gen=2, no cooldown
    (1, 2, 100, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE),
    # snapshot AVAILABLE 75%, fresh, gen=2, no cooldown
    (1, 2, 100, 0, WS_AVAILABLE, 7500, 0, CD_NONE),
    # snapshot LOW 15%, stale, gen=2, 429 cooldown
    (1, 2, 100, 1, WS_LOW, 1500, 500, CD_QUOTA_429),
    # snapshot EXHAUSTED 0%, fresh, gen=2, 429 cooldown
    (1, 2, 100, 0, WS_EXHAUSTED, 0, 500, CD_QUOTA_429),
    # snapshot AVAILABLE 50%, fresh, gen=2, timeout cooldown
    (1, 2, 100, 0, WS_AVAILABLE, 5000, 500, CD_TIMEOUT),
]

INVALID_STATES = [
    (2, 1, 0, 0, 0, -1, 0, 0),      # hs > 1
    (0, 0, 0, 0, 0, -1, 0, 0),      # gen == 0
    (0, 1, 5, 0, 0, -1, 0, 0),      # empty with obs != 0
    (0, 1, 0, 1, 0, -1, 0, 0),      # empty with stale == 1
    (1, 1, 10, 0, 0, 500, 0, 0),    # UNKNOWN with rem != -1
    (1, 1, 10, 0, 1, -1, 0, 0),     # AVAILABLE with rem == -1
    (1, 1, 10, 0, 1, 0, 0, 0),      # AVAILABLE with rem == 0
    (1, 1, 10, 0, 3, 1, 0, 0),      # EXHAUSTED with rem != 0
    (1, 1, 10, 0, 1, 10001, 0, 0),  # rem > 10000
    (1, 1, 10, 0, 1, -2, 0, 0),     # rem < -1
    (0, 1, 0, 0, 0, -1, 10, 0),     # cdk == NONE with cdu != 0
    (0, 1, 0, 0, 0, -1, 0, 1),      # cdk == 429 with cdu == 0
    (0, 1, 0, 0, 0, -1, 10, 3),     # cdk > 2
]


def build_cases():
    cases = []

    # active: 8 states * 3 req_gen * 3 p_obs * (error + unknown + 5 bp values) + invalid
    for s in BASE_STATES:
        for req_gen in (1, 2, 3):
            for p_obs in (50, 100, 150):
                # ok=0 error retention / new-gen clean
                inp = [*s, req_gen, p_obs, 0, 0, -1, 2000]
                cases.append(("active", inp, list(ref_active(*inp))))
                # ok=1, has_val=0 (Unknown != 0)
                inp = [*s, req_gen, p_obs, 1, 0, 0, 2000]
                cases.append(("active", inp, list(ref_active(*inp))))
                # ok=1, has_val=1 across boundary bp values
                for p_rem in (0, 1, 2000, 2001, 10000):
                    inp = [*s, req_gen, p_obs, 1, 1, p_rem, 2000]
                    cases.append(("active", inp, list(ref_active(*inp))))
    # Extra low_bp edge cases (0 and 10000) and invalid probe inputs
    for low_bp in (0, 10000):
        for p_rem in (0, 1, 10000):
            inp = [0, 1, 0, 0, 0, -1, 0, 0, 1, 10, 1, 1, p_rem, low_bp]
            cases.append(("active", inp, list(ref_active(*inp))))
    for bad in (
        [*BASE_STATES[4], 0, 120, 1, 1, 5000, 2000],     # req_gen == 0 (< gen)
        [*BASE_STATES[4], 2, 120, 2, 1, 5000, 2000],     # ok > 1
        [*BASE_STATES[4], 2, 120, 1, 2, 5000, 2000],     # has_val > 1
        [*BASE_STATES[4], 2, 120, 1, 1, -1, 2000],       # has_val=1 with -1
        [*BASE_STATES[4], 2, 120, 1, 1, 10001, 2000],    # p_rem > 10000
        [*BASE_STATES[4], 2, 120, 1, 1, 5000, -1],       # low_bp < 0
        [*BASE_STATES[4], 2, 120, 1, 1, 5000, 10001],    # low_bp > 10000
        [*BASE_STATES[4], 3, 120, 1, 1, -1, 2000],       # new gen + invalid p_rem
    ):
        cases.append(("active", bad, list(ref_active(*bad))))
    for bs in INVALID_STATES:
        inp = [*bs, 1, 100, 1, 1, 5000, 2000]
        cases.append(("active", inp, list(ref_active(*inp))))

    # passive: systematic matrix across signal/value/429/gen/obs/cooldown
    for s in BASE_STATES:
        for req_gen in (1, 2, 3):
            for p_obs in (50, 100, 150):
                for has_sig, has_val, p_rem in (
                    (0, 0, -1),
                    (1, 0, -1),
                    (1, 1, 0),
                    (1, 1, 1500),
                    (1, 1, 8000),
                ):
                    for hit_429, p_cdu in ((0, 0), (1, 300), (1, 700)):
                        inp = [*s, req_gen, p_obs, has_sig, has_val, p_rem, 2000, hit_429, p_cdu]
                        cases.append(("passive", inp, list(ref_passive(*inp))))
    for bad in (
        [*BASE_STATES[4], 2, 120, 2, 0, -1, 2000, 0, 0],     # has_sig > 1
        [*BASE_STATES[4], 2, 120, 1, 2, -1, 2000, 0, 0],     # has_val > 1
        [*BASE_STATES[4], 2, 120, 0, 0, -1, 2000, 2, 100],   # hit_429 > 1
        [*BASE_STATES[4], 2, 120, 0, 0, -1, 2000, 1, 0],     # hit_429 with p_cdu==0
        [*BASE_STATES[4], 2, 120, 1, 1, -1, 2000, 0, 0],     # has_val=1 with -1
        [*BASE_STATES[4], 2, 120, 1, 1, 10001, 2000, 1, 900],# p_rem > 10000
        [*BASE_STATES[4], 2, 120, 1, 1, 5000, 10001, 0, 0],  # low_bp > 10000
        [*BASE_STATES[4], 2, 120, 1, 1, 5000, -1, 0, 0],     # low_bp < 0
    ):
        cases.append(("passive", bad, list(ref_passive(*bad))))
    for bs in INVALID_STATES:
        inp = [*bs, 2, 100, 1, 1, 5000, 2000, 0, 0]
        cases.append(("passive", inp, list(ref_passive(*inp))))

    # timeout: 8 states * 4 req_gen * 4 p_cdu + invalid
    for s in BASE_STATES:
        for req_gen in (0, 1, 2, 3):
            for p_cdu in (0, 200, 500, 800):
                inp = [*s, req_gen, p_cdu]
                cases.append(("timeout", inp, list(ref_timeout(*inp))))
    for bs in INVALID_STATES:
        inp = [*bs, 2, 300]
        cases.append(("timeout", inp, list(ref_timeout(*inp))))

    # genbump: 8 states * 4 new_gen + invalid
    for s in BASE_STATES:
        for new_gen in (0, 1, 2, 3):
            inp = [*s, new_gen]
            cases.append(("genbump", inp, list(ref_genbump(*inp))))
    for bs in INVALID_STATES:
        inp = [*bs, 5]
        cases.append(("genbump", inp, list(ref_genbump(*inp))))

    # freshness: 8 states * 5 now_ts * 3 ttl_sec + invalid
    for s in BASE_STATES:
        for now_ts in (50, 100, 130, 160, 161):
            for ttl_sec in (0, 60, 300):
                inp = [*s, now_ts, ttl_sec]
                cases.append(("freshness", inp, list(ref_freshness(*inp))))
    for bs in INVALID_STATES:
        inp = [*bs, 200, 60]
        cases.append(("freshness", inp, list(ref_freshness(*inp))))

    # cooldown: 8 states * 4 now_ts + invalid
    for s in BASE_STATES:
        for now_ts in (0, 499, 500, 501):
            inp = [*s, now_ts]
            cases.append(("cooldown", inp, [ref_cooldown(*inp)]))
    for bs in INVALID_STATES:
        inp = [*bs, 10]
        cases.append(("cooldown", inp, [ref_cooldown(*inp)]))

    return cases


def verify_oracle_invariants(cases):
    for kind, inp, out in cases:
        if kind == "cooldown":
            assert out[0] in (0, 1)
            continue
        applied, hs, gen, obs, st, ws, rem, cdu, cdk = out
        assert applied in (0, 1), f"{kind}: bad applied {out}"
        assert _is_valid_state(hs, gen, obs, st, ws, rem, cdu, cdk), f"{kind} {inp} -> invalid state {out}"

    # Targeted negative-behavior checks against every known pitfall.
    s_avail = (1, 2, 100, 0, WS_AVAILABLE, 7500, 0, CD_NONE)
    # 1. Error must retain last-good remaining_bp and mark stale=1.
    assert ref_active(*s_avail, 2, 150, 0, 0, -1, 2000) == (1, 1, 2, 100, 1, WS_AVAILABLE, 7500, 0, CD_NONE)
    # 2. Unknown != 0.
    assert ref_active(*s_avail, 2, 150, 1, 0, 0, 2000) == (1, 1, 2, 150, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE)
    # 3. 429 clears only when remaining_bp > 0; never clears at 0.
    s_429 = (1, 2, 100, 0, WS_EXHAUSTED, 0, 500, CD_QUOTA_429)
    assert ref_active(*s_429, 2, 150, 1, 1, 0, 2000)[7:9] == (500, CD_QUOTA_429)
    assert ref_active(*s_429, 2, 150, 1, 1, 1, 2000)[7:9] == (0, CD_NONE)
    # 4. TIMEOUT cooldown never cleared by active probe.
    s_to = (1, 2, 100, 0, WS_AVAILABLE, 5000, 500, CD_TIMEOUT)
    assert ref_active(*s_to, 2, 150, 1, 1, 9000, 2000)[7:9] == (500, CD_TIMEOUT)
    # 5. Stale gen rejected; newer gen drops old snapshot and cooldown.
    assert ref_active(*s_429, 1, 200, 1, 1, 9000, 2000) == (0, *s_429)
    assert ref_active(*s_429, 3, 200, 0, 0, -1, 2000) == (1, 0, 3, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE)
    # 6. Passive 429 without value preserves remaining_bp and is monotonic.
    assert ref_passive(*s_429, 2, 150, 0, 0, -1, 2000, 1, 300) == (1, 1, 2, 100, 0, WS_EXHAUSTED, 0, 500, CD_QUOTA_429)
    assert ref_passive(*s_429, 2, 150, 1, 0, -1, 2000, 1, 700) == (1, 1, 2, 100, 0, WS_EXHAUSTED, 0, 700, CD_QUOTA_429)
    # 7. Passive 429 with positive value does not auto-clear cooldown.
    assert ref_passive(*s_429, 2, 150, 1, 1, 8000, 2000, 1, 400)[7:9] == (500, CD_QUOTA_429)
    # 8. Passive signal-bearing non-429 without value replaces snapshot with UNKNOWN.
    assert ref_passive(*s_avail, 2, 150, 1, 0, -1, 2000, 0, 0) == (1, 1, 2, 150, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE)
    # 9. Passive signal-free non-429 same gen is exact no-op.
    assert ref_passive(*s_avail, 2, 150, 0, 0, -1, 2000, 0, 0) == (0, *s_avail)
    # 10. Gen bump strictly monotonic & resets snapshot + cooldown.
    assert ref_genbump(*s_429, 2) == (0, *s_429)
    assert ref_genbump(*s_429, 3) == (1, 0, 3, 0, 0, WS_UNKNOWN, UNKNOWN_BP, 0, CD_NONE)
    # 11. Freshness TTL boundary (equal stays fresh; +1 goes stale).
    assert ref_freshness(*s_avail, 160, 60) == (0, *s_avail)
    assert ref_freshness(*s_avail, 161, 60) == (1, 1, 2, 100, 1, WS_AVAILABLE, 7500, 0, CD_NONE)
    # 12. Cooldown active boundary.
    assert ref_cooldown(*s_429, 499) == 1
    assert ref_cooldown(*s_429, 500) == 0


def check(binary):
    cases = build_cases()
    verify_oracle_invariants(cases)
    stdin_lines = "\n".join(
        f"{kind} " + " ".join(str(x) for x in inp) for kind, inp, _ in cases
    ) + "\n"
    actual = subprocess.run(
        [str(binary)], input=stdin_lines, text=True,
        stdout=subprocess.PIPE, timeout=60, check=True,
    ).stdout.splitlines()
    if len(actual) != len(cases):
        raise ValueError(f"row count mismatch: got {len(actual)}, want {len(cases)}")
    rows = []
    for idx, ((kind, inp, expected), line) in enumerate(zip(cases, actual)):
        want_line = f"{kind} " + " ".join(str(x) for x in expected)
        if line != want_line:
            raise ValueError(f"case {idx} ({kind} {inp}): got {line!r}, want {want_line!r}")
        rows.append({"machine": kind, "in": inp, "out": expected})
    machines = ["active", "passive", "timeout", "genbump", "freshness", "cooldown"]
    return {
        "schema_version": 1,
        "machines": machines,
        "counts": {m: sum(1 for r in rows if r["machine"] == m) for m in machines},
        "cases": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        c = build_cases()
        verify_oracle_invariants(c)
        machines = ["active", "passive", "timeout", "genbump", "freshness", "cooldown"]
        counts = {m: sum(1 for k, _, _ in c if k == m) for m in machines}
        print(json.dumps({"oracle_passed": True, "total_cases": len(c), "counts": counts}, indent=2))
        sys.exit(0)
    if not args.binary:
        parser.error("provide --binary or --self-test")
    print(json.dumps(check(args.binary)))
