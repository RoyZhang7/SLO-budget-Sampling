#!/usr/bin/env bash
# Network delay on one service's pod in place of CPU starvation (2026-12-14, the user's item 5b; scripts only).  tc in the pod's network
# namespace on its node (sudo there, for this setting only), on the traffic to the service's stores alone (the stores' Service ports), so
# the delay counts as the service's own time: a prio qdisc with 4 bands, netem on band 4, u32 filters on the ports send the store calls
# there; every other packet keeps its band (pfifo, limit 1000).  Store calls make no spans.
#   netdelay.sh prep  <service>          the qdiscs and filters, netem delay 0 (before the load: no qdisc swap under load)
#   netdelay.sh set   <service> <spec>   netem <spec>; spec with '_' for spaces, e.g. delay_4ms or delay_2ms_6ms_distribution_paretonormal
#   netdelay.sh zero  <service>          netem delay 0
#   netdelay.sh clear <service>          the root qdisc removed; then checks that no netem and no prio qdisc remain ("netem gone")
#   netdelay.sh show  <service>
# NETDELAY_PORTS: the stores' Service ports, comma separated (e.g. 27017,11211).  Prints "<mode> ok ..." or "<mode> failed: ...".
set -u
SUFFIX=${SUFFIX:-pb-es-ctr}
MODE=${1:?mode}; SVC=${2:?service}; SPEC=$(echo "${3:-}" | tr '_' ' ')
PORTS=$(echo "${NETDELAY_PORTS:-}" | tr ',' ' ')
pod=$(kubectl get pods --no-headers -o custom-columns=N:.metadata.name -l "io.kompose.service=$SVC-service-$SUFFIX" | head -1)
[ -n "$pod" ] || { echo "$MODE failed: no pod for $SVC"; exit 1; }
node=$(kubectl get pod "$pod" -o jsonpath='{.spec.nodeName}')
cid=$(kubectl get pod "$pod" -o jsonpath='{.status.containerStatuses[0].containerID}' | sed 's#^docker://##')
[ -n "$node" ] && [ -n "$cid" ] || { echo "$MODE failed: no node or container for $pod"; exit 1; }
case "$node" in node-1|node-1.*|node-2|node-2.*) ;; *) echo "$MODE failed: $SVC is on $node; sudo is allowed on node-1 and node-2 only"; exit 1 ;; esac   # the user's rule (2026-12-15)
run() {   # a script on the node, as royno7; tc through 'sudo -n nsenter' into the container's network namespace
    ssh -o BatchMode=yes "$node" "bash -s" <<EOF
set -u
pid=\$(docker inspect -f '{{.State.Pid}}' $cid) || { echo "$MODE failed: docker inspect"; exit 1; }
TC="sudo -n nsenter -t \$pid -n tc"
$1
EOF
}
case "$MODE" in
prep)
    [ -n "$PORTS" ] || { echo "prep failed: NETDELAY_PORTS is empty"; exit 1; }
    run "\$TC qdisc del dev eth0 root 2>/dev/null
\$TC qdisc add dev eth0 root handle 1: prio bands 4 priomap 1 2 2 2 1 2 0 0 1 1 1 1 1 1 1 1 || { echo 'prep failed: prio'; exit 1; }
for b in 1 2 3; do \$TC qdisc add dev eth0 parent 1:\$b handle \${b}0: pfifo limit 1000 || { echo \"prep failed: pfifo \$b\"; exit 1; }; done
\$TC qdisc add dev eth0 parent 1:4 handle 40: netem delay 0ms limit 1000 || { echo 'prep failed: netem'; exit 1; }
for p in $PORTS; do \$TC filter add dev eth0 parent 1:0 protocol ip prio 1 u32 match ip dport \$p 0xffff flowid 1:4 || { echo \"prep failed: filter \$p\"; exit 1; }; done
echo \"prep ok: $node $pod ports $PORTS\"; \$TC qdisc show dev eth0 | tr '\n' ' '; echo"
    ;;
set)
    [ -n "$SPEC" ] || { echo "set failed: no spec"; exit 1; }
    run "\$TC qdisc change dev eth0 parent 1:4 handle 40: netem $SPEC limit 1000 && echo \"set ok: $SPEC on $node $pod\" || echo 'set failed: tc change'"
    ;;
zero)
    run "\$TC qdisc change dev eth0 parent 1:4 handle 40: netem delay 0ms limit 1000 && echo \"zero ok: $node $pod\" || echo 'zero failed: tc change'"
    ;;
clear)
    run "\$TC qdisc del dev eth0 root 2>/dev/null
q=\$(\$TC qdisc show dev eth0) || { echo 'clear failed: tc qdisc show failed'; exit 1; }
echo \"\$q\" | grep -q '^qdisc ' || { echo \"clear failed: no qdisc in the show output (\$q)\"; exit 1; }
if echo \"\$q\" | grep -qE 'netem|prio'; then echo \"clear failed: still \$q\"; else echo \"clear ok: netem gone on $node $pod (\$q)\"; fi"
    ;;
show)
    run "\$TC -s qdisc show dev eth0; \$TC filter show dev eth0"
    ;;
*) echo "usage: netdelay.sh prep|set|zero|clear|show <service> [spec]"; exit 2 ;;
esac
