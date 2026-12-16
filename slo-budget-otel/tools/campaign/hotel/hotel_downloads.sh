#!/usr/bin/env bash
# hotel_downloads.sh (2026-12-15 night): Hotel Reservation's downloads on the cluster of 2026-12-13, for the user to run on node-0 as royno7.
# Claude wrote it and ran nothing.  Check first, then get only what the check found missing, then check again.
#   bash hotel_downloads.sh check          no download, no change to the cluster; findings to $OUT
#   PUSH=1 bash hotel_downloads.sh get     the downloads 'check' found necessary (D1-D3) and memcached pushed into the cluster's registry
#   bash hotel_downloads.sh get            the same without the push
#   BP=<tree>  the Blueprint tree the manifests are generated from (default ~/blueprint-docc-mod, the fork at d0f40602)
# EVERY DOWNLOAD THIS SCRIPT CAN MAKE ('check' talks to the registry 10.10.1.1:30000 and localhost only):
#   D1 only if check 0b says "memcached:latest MISSING":  docker.io/library/memcached:latest from Docker Hub (the image id, repo digest and
#      the saved tarball's sha256 are recorded in $OUT/memcached.txt; Dec 1's digest was not archived)
#   D2 only if check 0d says GO-MISSING:  exactly the module@version lines of $OUT/go-missing.txt, from proxy.golang.org, verified against
#      sum.golang.org and then against the fork's go.sum files.  Run 'check' again after 'get' until 0d says GO-OFFLINE-OK
#      (2026-12-16: on this cluster the list is one module, github.com/hailocab/go-geoindex@v0.0.0-20160127134810-64631bfe9711)
#   D3 only if check 0e says LUASOCKET-MISSING:  the luasocket rock from luarocks.org (sudo luarocks install, as the profile does; version
#      recorded)
# Not changed: the fork and its go.mod/go.sum, the harness trees, manifests, deployments; the registry only with PUSH=1.
set -uo pipefail
MODE=${1:-check}
R=10.10.1.1:30000
BP=${BP:-$HOME/blueprint-docc-mod}
LUA=${LUA:-/storage/royno7/item4/slo-budget-otel-new/tools/campaign/hotel/hotel-mixed.lua}
OUT=/proj/tracing-pythia-PG0/royno7/cluster-20261213/downloads
[ -f "$HOME/bridges-env.sh" ] && . "$HOME/bridges-env.sh"
export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin GOTOOLCHAIN=local GOFLAGS=-mod=readonly   # no automatic Go toolchain download
mkdir -p "$OUT"

if [ "$MODE" = check ]; then
  echo "== 0a store and trace-store repositories in the registry (memcached expected missing)"
  curl -s "http://$R/v2/_catalog?n=1000" | tr ',' '\n' | grep -E 'memcached|mongo|jaeger|elastic' || echo "none found"
  echo "== 0b registry digests (Dec 1: jaeger sha256:e9347fd5..., elasticsearch sha256:d321fb8d...)"
  for ref in mongo:4.4 jaegertracing-all-in-one:latest docker.elastic.co-elasticsearch-elasticsearch:7.17.20 memcached:latest; do
    d=$(curl -sI -H 'Accept: application/vnd.docker.distribution.manifest.v2+json' "http://$R/v2/${ref%%:*}/manifests/${ref##*:}" \
        | tr -d '\r' | awk -F': ' 'tolower($1)=="docker-content-digest"{print $2}')
    echo "$ref ${d:-MISSING}"
  done | tee "$OUT/registry-digests.txt"
  echo "== 0c tools build_deploy_hotel.py needs"
  for c in go goimports protoc kompose; do echo "$c $(command -v $c || echo MISSING)"; done
  python3 -c 'import yaml; print("system python3 yaml", yaml.__version__)' || echo "system python3 yaml MISSING"
  echo "== 0d Go packages of the Hotel wiring in $BP, offline (GOPROXY=off, go.mod read-only)"
  (cd "$BP" && GOPROXY=off go list -e -deps -f '{{with .Error}}{{.}}{{end}}' ./examples/dsb_hotel/wiring 2>&1) \
      | grep -v '^[[:space:]]*$' > "$OUT/go-offline-check.txt"
  # the modules named as module@version, and as "go: downloading <module> <version>" (2026-12-16: the first run printed only that form)
  { grep -oE '[A-Za-z0-9._~/-]+@v[0-9][^ :"]*' "$OUT/go-offline-check.txt"
    sed -nE 's/^go: downloading ([^ ]+) (v[^ ]+)$/\1@\2/p' "$OUT/go-offline-check.txt"; } | sort -u > "$OUT/go-missing.txt"
  if [ -s "$OUT/go-offline-check.txt" ]; then echo "GO-MISSING; modules 'get' would fetch:"; cat "$OUT/go-missing.txt"
      [ -s "$OUT/go-missing.txt" ] || echo "(no module named: send $OUT/go-offline-check.txt)"
      echo "(full errors: $OUT/go-offline-check.txt)"; else echo "GO-OFFLINE-OK (the wiring program only)"; fi
  echo "== 0e luasocket for wrk (target 127.0.0.1:9, no load on any app)"
  if timeout 20 wrk -t1 -c1 -d1s -R1 -s "$LUA" http://127.0.0.1:9/ 2>&1 | grep -q "module 'socket' not found"; then r=LUASOCKET-MISSING; else r=LUASOCKET-OK; fi
  echo "$r" | tee "$OUT/luasocket.txt"
  echo "== 0f NodePort 30230"
  kubectl get svc -A -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.ports[*].nodePort}{"\n"}{end}' | grep -w 30230 || echo "30230 free"
  exit 0
fi

[ "$MODE" = get ] || { echo "usage: hotel_downloads.sh check|get"; exit 2; }
[ -s "$OUT/registry-digests.txt" ] || { echo "run 'check' first"; exit 1; }
# D1: memcached for the 3 Hotel caches (rate, profile, reserv), only when the registry has none
if grep -qx 'memcached:latest MISSING' "$OUT/registry-digests.txt"; then
  docker pull docker.io/library/memcached:latest || { echo "D1 FAILED: docker pull"; exit 1; }
  docker image inspect -f '{{.Id}} {{index .RepoDigests 0}} {{.Size}}' docker.io/library/memcached:latest | tee "$OUT/memcached.txt"
  docker save docker.io/library/memcached:latest | gzip > "$OUT/memcached_latest.tar.gz" \
    || { echo "D1 FAILED: docker save"; rm -f "$OUT/memcached_latest.tar.gz"; exit 1; }
  sha256sum "$OUT/memcached_latest.tar.gz" | tee -a "$OUT/memcached.txt"
else echo "D1 skipped: $(grep '^memcached:latest' "$OUT/registry-digests.txt")"; fi
# D2: exactly the lines of go-missing.txt, fetched outside the fork (no go.mod/go.sum change)
if [ -s "$OUT/go-missing.txt" ]; then
  T=$(mktemp -d)
  while read -r m; do
    echo "download $m"
    (cd "$T" && GOFLAGS= GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org go mod download -json "$m") > "$T/one.json" \
      || { cat "$T/one.json"; echo "D2 FAILED on $m"; exit 1; }
    cat "$T/one.json" >> "$OUT/go-downloaded.json"
    # the hash sum.golang.org gave must be the one the fork's go.sum files name (Go compares them again when it builds)
    p=${m%@*} v=${m##*@} s=$(sed -nE 's/^[[:space:]]*"Sum": "([^"]+)",?$/\1/p' "$T/one.json")
    have=$(grep -rhsF --include=go.sum -- "$p $v h1:" "$BP" | awk -v k="$p" '$1 == k' | sort -u)
    if [ -z "$have" ]; then echo "  $m: $s; the fork's go.sum files do not list it"
    elif [ "$have" = "$p $v $s" ]; then echo "  $m: $s, the same as the fork's go.sum"
    else echo "D2 MISMATCH on $m: sum.golang.org $s, the fork's go.sum: $have"; exit 1; fi
  done < "$OUT/go-missing.txt"
  rm -f "$T/one.json"; rmdir "$T"
  echo "D2 done: run 'check' again; repeat until 0d says GO-OFFLINE-OK"
elif [ -s "$OUT/go-offline-check.txt" ]; then
  echo "D2 not run: 0d reported errors that name no module@version; send $OUT/go-offline-check.txt"
fi
# D3: luasocket, only when 0e found it missing; afterwards 'check' must say LUASOCKET-OK
if grep -qx LUASOCKET-MISSING "$OUT/luasocket.txt" 2>/dev/null; then
  sudo luarocks install luasocket && luarocks show luasocket | head -3 | tee "$OUT/luasocket-installed.txt"
fi
# Not a download: the registry push, only with PUSH=1 (a cluster change)
if [ "${PUSH:-0}" = 1 ]; then
  docker image inspect docker.io/library/memcached:latest > /dev/null 2>&1 || { echo "PUSH: no local memcached image"; exit 1; }
  docker tag docker.io/library/memcached:latest "$R/memcached:latest" && docker push "$R/memcached:latest" | tail -1 | tee -a "$OUT/memcached.txt"
fi
