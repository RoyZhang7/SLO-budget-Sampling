#!/usr/bin/env bash
# Calibration of the network delay (2026-12-14, item 5b), on node-0 with the stock collector in place (no sampler), as the campaign's
# burn calibrations ran (tools/hog/calibrate.sh): reseed, 30 s warm-up, the netem band prepared before any load, then one 60-s load
# phase per candidate (wrk2, 100 req/s, the campaign's Lua); the delay is zeroed between phases and the band removed at the end (checked).
# Each phase is measured as the trial's fault-effect check measures it (review of 2026-12-14 17:00): from Jaeger (100 % of spans) with
# calib_own.py, the share of requests over the SLO (root spans) and the target's own-time P95 against the base phase.  A candidate
# qualifies with no non-2xx, over-SLO in [LOW, HIGH], over-SLO at least RISE above the base phase and own-time P95 at least RATIO x the
# base phase's (margins over the check's 0.10, 0.05 and 1.5).  Prints a JSON line per phase and "CHOSEN <spec>" (the qualifying spec
# closest to TARGET) or "CHOSEN none ..."; "NETEM NOT REMOVED" if the band could not be removed.
#   netdelay_calib.sh <service> <out_dir>      env: NETDELAY_PORTS, URL, JQ, LUA; TARGET (0.27) LOW (0.15) HIGH (0.40) RISE (0.10) RATIO (1.8)
set -u
cd "$(dirname "$0")/../.."
MOD=$(pwd)
SVC=$1; OUT=$2
mkdir -p "$OUT"
: "${TARGET:=0.27}" ; : "${LOW:=0.15}" ; : "${HIGH:=0.40}" ; : "${RISE:=0.10}" ; : "${RATIO:=1.8}"
: "${LUA:=$HOME/blueprint-docc-mod/examples/dsb_sn/scripts/compose-post.lua}"
: "${JQ:?the Jaeger query URL}"
PY=$HOME/slo-budget-sim/.venv/bin/python3
# (2026-12-15) SPECS from the environment; SELECT own: the target's spans over a fixed slice (SLICE_MS) per 5-s period at the phase's
# rate in [LOW_PP, HIGH_PP] and own-time P95 at least RATIO x the base phase's, closest to TARGET_PP; requests reported, not required
: "${SPECS:=base delay_1ms delay_2ms delay_3ms delay_4ms delay_6ms delay_1ms_2ms delay_2ms_4ms delay_3ms_6ms}"
: "${SELECT:=requests}" ; : "${SLICE_MS:=3.65}" ; : "${LOW_PP:=200}" ; : "${HIGH_PP:=450}" ; : "${TARGET_PP:=330}"
[ "${SPECS%% *}" = base ] || { echo "CHOSEN none (the first spec must be base)"; exit 1; }
ND=$MOD/tools/hog/netdelay.sh
echo "reseed"; bash "$MOD/tools/reseed.sh" > "$OUT/reseed.log" 2>&1 || { echo "CHOSEN none (reseed failed: $(tail -1 "$OUT/reseed.log"))"; exit 1; }
wrk -t2 -c10 -d30s -s "$LUA" "$URL" -R100 > "$OUT/warmup.log" 2>&1
kubectl get pods -o wide --no-headers | awk '{print $1, $7}' > "$OUT/placement.txt"
"$ND" prep "$SVC" > "$OUT/prep.log" 2>&1
if ! grep -q "^prep ok" "$OUT/prep.log"; then
    "$ND" clear "$SVC" > "$OUT/clear.log" 2>&1
    grep -q "^clear ok" "$OUT/clear.log" || echo "NETEM NOT REMOVED: $(head -1 "$OUT/clear.log")"
    echo "CHOSEN none (prep failed: $(head -1 "$OUT/prep.log"); clear: $(head -1 "$OUT/clear.log"))"
    exit 1
fi
echo "[" > "$OUT/phases.json"; first=1
for sp in $SPECS; do
    if [ "$sp" = base ]; then ph=base; "$ND" zero "$SVC" > "$OUT/set-base.log" 2>&1
    else
        ph="netem $SVC $sp"
        "$ND" set "$SVC" "$sp" > "$OUT/set-$sp.log" 2>&1
        grep -q "^set ok" "$OUT/set-$sp.log" || { echo "{\"spec\": \"$sp\", \"error\": \"set failed\"}"; "$ND" zero "$SVC" > /dev/null 2>&1; continue; }
    fi
    sleep 3
    t0=$(date +%s.%N)
    RANDOM_SEED=1 wrk -t2 -c10 -d60s -L -s "$LUA" "$URL" -R100 > "$OUT/wrk-$(echo "$ph" | tr ' /' '_-').log" 2>&1
    t1=$(date +%s.%N)
    "$ND" zero "$SVC" > /dev/null 2>&1
    [ $first = 1 ] || echo "," >> "$OUT/phases.json"
    first=0
    printf '{"phase": "%s", "t0": %s, "t1": %s}' "$ph" "$t0" "$t1" >> "$OUT/phases.json"
    sleep 10
done
echo "]" >> "$OUT/phases.json"
"$ND" clear "$SVC" > "$OUT/clear.log" 2>&1
cat "$OUT/clear.log"
grep -q "^clear ok" "$OUT/clear.log" || { echo "NETEM NOT REMOVED: $(head -1 "$OUT/clear.log")"; echo "CHOSEN none (the netem band could not be removed)"; exit 1; }
sleep 20
nice -n 5 "$PY" tools/hog/calib_own.py "$OUT" --jaeger "$JQ" --slice "$SVC=$SLICE_MS" > "$OUT/summary-own.txt" 2>&1 || { echo "CHOSEN none (calib_own.py failed: $(tail -1 "$OUT/summary-own.txt"))"; exit 1; }
"$PY" - "$OUT/calib-own.json" "$SVC" "$TARGET" "$LOW" "$HIGH" "$RISE" "$RATIO" "$SELECT" "$LOW_PP" "$HIGH_PP" "$TARGET_PP" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
svc = sys.argv[2].replace("-", "")
target, lo, hi, rise, ratio = map(float, sys.argv[3:8])
select = sys.argv[8]
lo_pp, hi_pp, target_pp = map(float, sys.argv[9:12])
rows = d["phases"]
base = rows[0]


def own(r):      # the target's own-time P95 in ms (calib_own's service keys, normalized)
    for k, v in r["svc"].items():
        if k.split(":", 1)[-1].replace("_service_pb_es_proc", "").replace("_", "").replace("-", "") == svc:
            return v["own_p95"]
    return None


def per_period(r):    # (2026-12-15) the target's spans over the slice per 5-s period at the phase's rate (the sample scaled to wrk's count)
    for k, v in r["svc"].items():
        if k.split(":", 1)[-1].replace("_service_pb_es_proc", "").replace("_", "").replace("-", "") == svc and "over_slice_n" in v:
            return v["over_slice_n"] / max(1, r["traces"]) * (r["requests"] / 60.0 * 5.0)
    return None


ob, pb = base["over_slo"], own(base)
print(json.dumps({"spec": "base", "over_slo": round(ob, 4), "own_p95_ms": pb and round(pb, 3), "non2xx": base["non_2xx"], "traces": base["traces"]}))
best = None
for r in rows[1:]:
    p = own(r)
    x = p / pb if (p and pb) else None
    pp = per_period(r)
    if select == "own":
        ok = r["non_2xx"] == 0 and pp is not None and lo_pp <= pp <= hi_pp and x is not None and x >= ratio
        val, goal = pp, target_pp
    else:
        ok = r["non_2xx"] == 0 and lo <= r["over_slo"] <= hi and r["over_slo"] - ob >= rise and x is not None and x >= ratio
        val, goal = r["over_slo"], target
    sp = r["phase"].split()[-1]
    print(json.dumps({"spec": sp, "over_slo": round(r["over_slo"], 4), "rise": round(r["over_slo"] - ob, 4), "own_p95_ms": p and round(p, 3),
                      "own_x_base": x and round(x, 2), "over_slice_per_period": pp and round(pp, 1), "non2xx": r["non_2xx"], "traces": r["traces"],
                      "select": select, "qualifies": ok}))
    if ok and (best is None or abs(val - goal) < abs(best[1] - goal)):
        best = (sp, val)
print("CHOSEN " + (best[0] if best else "none (no candidate met the gate's measures with margin)"))
PY
