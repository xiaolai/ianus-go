"""Independent Python reference oracle for ianus-go Phase 1 state machines.

Written directly from the English specification (no dependency on main.rt).
Checks exhaustive valid domains plus out-of-range fail-closed sentinels.
"""
import argparse
import json
import subprocess
import sys

# Server constants
SRV_STARTING, SRV_READY, SRV_DEGRADED, SRV_RESTARTING, SRV_STOPPED = range(5)
SEV_HS_OK, SEV_HS_FAIL, SEV_DEGRADE, SEV_RECOVER, SEV_CRASH, SEV_RETRY, SEV_STOP, SEV_REAP = range(8)
ATT_KEEP, ATT_INC, ATT_RESET = range(3)

# Session constants
SES_ACTIVE, SES_DETACHED, SES_RESUMING, SES_CLOSED = range(4)
XEV_LOST, XEV_RESUME_START, XEV_RESUME_OK, XEV_RESUME_FAIL, XEV_CLOSE, XEV_FENCE = range(6)

# Turn constants
TRN_RUNNING, TRN_AWAIT, TRN_INTR, TRN_COMPLETED, TRN_FAILED, TRN_CANCELLED, TRN_LOST = range(7)
TEV_APP_REQ, TEV_APP_RES, TEV_FIRST_OUT, TEV_CANCEL, TEV_COMPLETE, TEV_FAIL, TEV_LOST, TEV_INTR_DONE = range(8)

# Dedup constants
DEDUP_NEW, DEDUP_EXISTING, DEDUP_CONFLICT = range(3)

# Account constants
MODE_ISOLATED, MODE_NATIVE = range(2)
AUTH_UNKNOWN, AUTH_LOGGED_IN, AUTH_EXPIRED, AUTH_UNVERIFIED, AUTH_LOGGED_OUT = range(5)
RSN_OK, RSN_INVALID, RSN_QUARANTINED, RSN_GEN_MISMATCH, RSN_NOT_LOGGED_IN, RSN_PATH_OVERLAP, RSN_NATIVE_SLOT = range(7)


def ref_server_step(cur, ev, attempts, max_attempts):
    if cur > SRV_STOPPED or ev > SEV_REAP:
        return (0, SRV_STOPPED, 0, 0, ATT_KEEP)
    if cur == SRV_STOPPED:
        return (1 if ev == SEV_STOP else 0, SRV_STOPPED, 0, 0, ATT_KEEP)
    if ev == SEV_STOP:
        return (1, SRV_STOPPED, 1, 0, ATT_KEEP)
    if cur == SRV_STARTING:
        if ev == SEV_HS_OK:
            return (1, SRV_READY, 0, 0, ATT_RESET)
        if ev in (SEV_HS_FAIL, SEV_CRASH):
            if attempts < max_attempts:
                return (1, SRV_RESTARTING, 1, 0, ATT_INC)
            return (1, SRV_STOPPED, 1, 0, ATT_KEEP)
        return (0, SRV_STARTING, 0, 0, ATT_KEEP)
    if cur == SRV_READY:
        if ev == SEV_DEGRADE:
            return (1, SRV_DEGRADED, 0, 0, ATT_KEEP)
        if ev == SEV_CRASH:
            if attempts < max_attempts:
                return (1, SRV_RESTARTING, 1, 0, ATT_INC)
            return (1, SRV_STOPPED, 1, 0, ATT_KEEP)
        return (0, SRV_READY, 0, 0, ATT_KEEP)
    if cur == SRV_DEGRADED:
        if ev == SEV_RECOVER:
            return (1, SRV_READY, 0, 0, ATT_RESET)
        if ev == SEV_CRASH:
            if attempts < max_attempts:
                return (1, SRV_RESTARTING, 1, 0, ATT_INC)
            return (1, SRV_STOPPED, 1, 0, ATT_KEEP)
        return (0, SRV_DEGRADED, 0, 0, ATT_KEEP)
    # SRV_RESTARTING
    if ev == SEV_RETRY:
        if max_attempts > 0 and attempts <= max_attempts:
            return (1, SRV_STARTING, 0, 0, ATT_KEEP)
        return (1, SRV_STOPPED, 0, 0, ATT_KEEP)
    if ev == SEV_REAP:
        return (1, SRV_RESTARTING, 0, 0, ATT_KEEP)
    return (0, SRV_RESTARTING, 0, 0, ATT_KEEP)


def ref_session_step(cur, ev, gen_match, native_conflict, quarantined):
    if (cur > SES_CLOSED or ev > XEV_FENCE or gen_match > 1
            or native_conflict > 1 or quarantined > 1):
        return (0, SES_CLOSED, 0)
    if cur == SES_CLOSED:
        return (1 if ev in (XEV_CLOSE, XEV_FENCE) else 0, SES_CLOSED, 0)
    if ev == XEV_CLOSE:
        return (1, SES_CLOSED, 0)
    if ev == XEV_FENCE:
        return (1, SES_CLOSED, 1)
    if gen_match == 0 or quarantined == 1:
        return (1 if ev in (XEV_LOST, XEV_RESUME_FAIL) else 0, SES_CLOSED, 1)
    if cur == SES_ACTIVE:
        if ev == XEV_LOST:
            return (1, SES_DETACHED, 0)
        return (0, SES_ACTIVE, 0)
    if cur == SES_DETACHED:
        if ev == XEV_LOST:
            return (1, SES_DETACHED, 0)
        if ev == XEV_RESUME_START:
            return (1, SES_RESUMING, 0) if native_conflict == 0 else (0, SES_DETACHED, 0)
        return (0, SES_DETACHED, 0)
    # SES_RESUMING
    if ev in (XEV_LOST, XEV_RESUME_FAIL):
        return (1, SES_DETACHED, 0)
    if ev == XEV_RESUME_OK:
        return (1, SES_ACTIVE, 0) if native_conflict == 0 else (0, SES_DETACHED, 0)
    return (0, SES_RESUMING, 0)


def ref_turn_step(cur, ev, committed, pending_approvals):
    if cur > TRN_LOST or ev > TEV_INTR_DONE or committed > 1 or pending_approvals > 1:
        return (0, TRN_LOST, 1, 0, 1)
    if cur >= TRN_COMPLETED:
        return (1 if ev == TEV_CANCEL else 0, cur, committed, 0, 0)
    if ev == TEV_LOST:
        return (1, TRN_LOST, committed, 0, 1)
    if ev == TEV_FAIL:
        return (1, TRN_FAILED, committed, 0, 1)
    if ev == TEV_COMPLETE:
        return (1, TRN_COMPLETED, committed, 0, 0 if cur == TRN_INTR else 1)
    if ev == TEV_CANCEL:
        return (1, TRN_INTR, committed, 0, 0 if cur == TRN_INTR else 1)
    if ev == TEV_FIRST_OUT:
        return (1, cur, 1, 0, 0)
    if ev == TEV_APP_REQ:
        if cur == TRN_INTR:
            return (0, TRN_INTR, committed, 0, 1)
        return (1, TRN_AWAIT, committed, 0, 0)
    if ev == TEV_APP_RES:
        if cur == TRN_AWAIT:
            return (1, TRN_AWAIT if pending_approvals == 1 else TRN_RUNNING, committed, 0, 0)
        return (0, cur, committed, 0, 0)
    # TEV_INTR_DONE
    if cur == TRN_INTR:
        return (1, TRN_CANCELLED, committed, 0, 0)
    return (0, cur, committed, 0, 0)


def ref_turn_dedup(exists, digest_match):
    if exists > 1 or digest_match > 1:
        return DEDUP_CONFLICT
    if exists == 0:
        return DEDUP_NEW
    return DEDUP_EXISTING if digest_match == 1 else DEDUP_CONFLICT


def ref_account_admit(mode, auth_state, quarantined, gen_match, path_overlap, native_slot_taken):
    if (mode > 1 or auth_state > AUTH_LOGGED_OUT or quarantined > 1
            or gen_match > 1 or path_overlap > 1 or native_slot_taken > 1):
        return (0, RSN_INVALID)
    if quarantined == 1:
        return (0, RSN_QUARANTINED)
    if gen_match == 0:
        return (0, RSN_GEN_MISMATCH)
    if auth_state != AUTH_LOGGED_IN:
        return (0, RSN_NOT_LOGGED_IN)
    if path_overlap == 1:
        return (0, RSN_PATH_OVERLAP)
    if mode == MODE_NATIVE and native_slot_taken == 1:
        return (0, RSN_NATIVE_SLOT)
    return (1, RSN_OK)


def build_cases():
    cases = []
    # Server: full 5 * 8 * 5 * 4 + 4 out-of-range sentinels = 804
    for cur in range(5):
        for ev in range(8):
            for attempts in range(5):
                for max_attempts in range(4):
                    cases.append(("server", [cur, ev, attempts, max_attempts],
                                  list(ref_server_step(cur, ev, attempts, max_attempts))))
    for inp in ([5, 0, 0, 3], [0, 8, 0, 3], [6, 9, 1, 1], [4, 8, 0, 0]):
        cases.append(("server", inp, list(ref_server_step(*inp))))

    # Session: exhaustive 4 * 6 * 2 * 2 * 2 + 4 out-of-range = 196
    for cur in range(4):
        for ev in range(6):
            for gen_match in range(2):
                for native_conflict in range(2):
                    for quarantined in range(2):
                        inp = [cur, ev, gen_match, native_conflict, quarantined]
                        cases.append(("session", inp, list(ref_session_step(*inp))))
    for inp in ([4, 0, 1, 0, 0], [0, 6, 1, 0, 0], [1, 1, 2, 0, 0], [2, 2, 1, 2, 2]):
        cases.append(("session", inp, list(ref_session_step(*inp))))

    # Turn: exhaustive 7 * 8 * 2 * 2 + 4 out-of-range = 228
    for cur in range(7):
        for ev in range(8):
            for committed in range(2):
                for pending in range(2):
                    inp = [cur, ev, committed, pending]
                    cases.append(("turn", inp, list(ref_turn_step(*inp))))
    for inp in ([7, 0, 0, 0], [0, 8, 0, 0], [1, 1, 2, 0], [2, 3, 0, 2]):
        cases.append(("turn", inp, list(ref_turn_step(*inp))))

    # Dedup: exhaustive 3 * 3 = 9
    for exists in range(3):
        for digest_match in range(3):
            inp = [exists, digest_match]
            cases.append(("dedup", inp, [ref_turn_dedup(*inp)]))

    # Account: exhaustive 2 * 5 * 2 * 2 * 2 * 2 + 4 out-of-range = 164
    for mode in range(2):
        for auth in range(5):
            for q in range(2):
                for gm in range(2):
                    for po in range(2):
                        for ns in range(2):
                            inp = [mode, auth, q, gm, po, ns]
                            cases.append(("account", inp, list(ref_account_admit(*inp))))
    for inp in ([2, 1, 0, 1, 0, 0], [0, 5, 0, 1, 0, 0], [1, 1, 2, 1, 0, 0], [0, 1, 0, 1, 2, 2]):
        cases.append(("account", inp, list(ref_account_admit(*inp))))

    return cases


def verify_oracle_invariants(cases):
    """Sanity-check invariants and negative-rejections on the oracle itself."""
    for kind, inp, out in cases:
        if kind == "server":
            cur, ev, attempts, max_attempts = inp
            valid, nxt, detach, replay, att_op = out
            assert 0 <= valid <= 1 and 0 <= nxt <= 4 and 0 <= detach <= 1
            assert replay == 0, f"server replay non-zero: {inp} -> {out}"
            assert 0 <= att_op <= 2
            if cur == SRV_STOPPED:
                assert nxt == SRV_STOPPED
            if cur <= SRV_DEGRADED and ev == SEV_CRASH:
                assert detach == 1 and replay == 0
                if attempts >= max_attempts:
                    assert nxt == SRV_STOPPED and att_op == ATT_KEEP
        elif kind == "session":
            cur, ev, gm, nc, q = inp
            valid, nxt, fenced = out
            assert 0 <= valid <= 1 and 0 <= nxt <= 3 and 0 <= fenced <= 1
            if cur == SES_CLOSED or gm == 0 or q == 1:
                assert nxt == SES_CLOSED
            if cur <= SES_RESUMING and ev == XEV_FENCE:
                assert nxt == SES_CLOSED
            if cur <= SES_RESUMING and nc == 1 and ev == XEV_RESUME_START:
                assert valid == 0
            if cur in (SES_DETACHED, SES_RESUMING) and nc == 1 and ev == XEV_RESUME_OK:
                assert valid == 0 and nxt in (SES_DETACHED, SES_CLOSED)
        elif kind == "turn":
            cur, ev, committed, pending = inp
            valid, nxt, nxt_c, replay, fail_app = out
            assert 0 <= valid <= 1 and 0 <= nxt <= 6 and 0 <= nxt_c <= 1
            assert replay == 0
            assert 0 <= fail_app <= 1
            if committed == 1:
                assert nxt_c == 1
            if TRN_COMPLETED <= cur <= TRN_LOST:
                assert nxt == cur
                if ev == TEV_CANCEL:
                    assert valid == 1
            if cur <= TRN_INTR and ev == TEV_LOST:
                assert nxt == TRN_LOST and fail_app == 1
            if cur == TRN_AWAIT and ev == TEV_APP_RES and pending == 1:
                assert nxt == TRN_AWAIT
        elif kind == "dedup":
            exists, dm = inp
            r = out[0]
            assert 0 <= r <= 2
            if exists == 1 and dm == 0:
                assert r == DEDUP_CONFLICT
            if exists == 1 and dm == 1:
                assert r == DEDUP_EXISTING
        elif kind == "account":
            mode, auth, q, gm, po, ns = inp
            allowed, reason = out
            assert allowed in (0, 1) and 0 <= reason <= 6
            assert (allowed == 1) == (reason == RSN_OK)
            if q == 1 or gm == 0 or auth != AUTH_LOGGED_IN or po == 1:
                assert allowed == 0
            if mode == MODE_NATIVE and ns == 1:
                assert allowed == 0

    # Explicit negative-control assertions against broken behavioral assumptions.
    assert ref_server_step(SRV_STOPPED, SEV_RETRY, 0, 3)[1] == SRV_STOPPED
    assert ref_server_step(SRV_READY, SEV_CRASH, 3, 3)[1] == SRV_STOPPED
    assert ref_server_step(SRV_READY, SEV_CRASH, 0, 3)[3] == 0
    assert ref_session_step(SES_DETACHED, XEV_RESUME_START, 0, 0, 0)[1] == SES_CLOSED
    assert ref_session_step(SES_DETACHED, XEV_RESUME_START, 1, 1, 0)[0] == 0
    assert ref_turn_step(TRN_COMPLETED, TEV_CANCEL, 1, 0) == (1, TRN_COMPLETED, 1, 0, 0)
    assert ref_turn_step(TRN_RUNNING, TEV_LOST, 1, 0) == (1, TRN_LOST, 1, 0, 1)
    assert ref_turn_step(TRN_AWAIT, TEV_APP_RES, 0, 1)[1] == TRN_AWAIT
    assert ref_turn_dedup(1, 0) == DEDUP_CONFLICT
    assert ref_account_admit(MODE_NATIVE, AUTH_LOGGED_IN, 0, 1, 0, 1) == (0, RSN_NATIVE_SLOT)
    assert ref_account_admit(MODE_ISOLATED, AUTH_UNVERIFIED, 0, 1, 0, 0) == (0, RSN_NOT_LOGGED_IN)
    assert ref_account_admit(MODE_ISOLATED, AUTH_LOGGED_IN, 0, 1, 0, 1) == (1, RSN_OK)


def check(binary):
    cases = build_cases()
    verify_oracle_invariants(cases)
    stdin_lines = "\n".join(
        f"{kind} " + " ".join(str(x) for x in inp) for kind, inp, _ in cases
    ) + "\n"
    actual = subprocess.run(
        [str(binary)], input=stdin_lines, text=True,
        stdout=subprocess.PIPE, timeout=30, check=True,
    ).stdout.splitlines()
    if len(actual) != len(cases):
        raise ValueError(f"row count mismatch: got {len(actual)}, want {len(cases)}")
    rows = []
    for idx, ((kind, inp, expected), line) in enumerate(zip(cases, actual)):
        want_line = f"{kind} " + " ".join(str(x) for x in expected)
        if line != want_line:
            raise ValueError(f"case {idx} ({kind} {inp}): got {line!r}, want {want_line!r}")
        rows.append({"machine": kind, "in": inp, "out": expected})
    return {
        "schema_version": 1,
        "machines": ["server", "session", "turn", "dedup", "account"],
        "counts": {m: sum(1 for r in rows if r["machine"] == m)
                   for m in ["server", "session", "turn", "dedup", "account"]},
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
        counts = {m: sum(1 for k, _, _ in c if k == m)
                  for m in ["server", "session", "turn", "dedup", "account"]}
        print(json.dumps({"oracle_passed": True, "total_cases": len(c), "counts": counts}, indent=2))
        sys.exit(0)
    if not args.binary:
        parser.error("provide --binary or --self-test")
    print(json.dumps(check(args.binary)))
