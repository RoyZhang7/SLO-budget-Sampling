#!/usr/bin/env bash
# Restore Hotel Reservation (Blueprint examples/dsb_hotel, the bridges fork's build) to its seeded state (node-0).
#
# The services seed their own stores in their constructors (initGeoDB, initRateDB, initProfileDB, initRecommendationDB,
# initReservationDB, initUserDB) and a service that restarts against a store that still has data inserts the rows again
# (the example's README), so the stores (6 Mongo, 3 memcached; data in the container layer, no volumes) are restarted
# first and emptied, then the 8 services and the frontend, and the exact row counts are checked (utils/dsb_apps.py
# HOTEL_SEED on the fork: geo 80, inventory 27, hotels 80, recommendation 80, reservation 1 + number 80, user 501).
# The mixed load's reservations (ReservationHandler) change reservation-db, so reseed before a measurement series.
#
#   bash tools/reseed_hotel.sh          (SUFFIX: hotel-pb-es-ctr)
set -u -o pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1090
source ~/bridges-env.sh 2>/dev/null || true
: "${SUFFIX:=hotel-pb-es-ctr}"
STORES="user-db recomd-db reserv-db geo-db rate-db profile-db reserv-cache rate-cache profile-cache"
# (k8s Deployment, Mongo database, collection, expected rows)
EXPECT="geo-db geo-db geo 80
rate-db rate-db inventory 27
profile-db profile-db hotels 80
recomd-db recommendation-db recommendation 80
reserv-db reservation-db reservation 1
reserv-db reservation-db number 80
user-db user-db user 501"
counts() {
    echo "$EXPECT" | while read -r dep dbn coll want; do
        got=$(kubectl exec "deploy/$dep-$SUFFIX" -- mongo --quiet --eval "db.getSiblingDB(\"$dbn\").$coll.count()" 2>/dev/null | tail -1)
        printf "  %s.%s=%s (want %s)\n" "$dbn" "$coll" "${got:-?}" "$want"
    done
}
echo "== before"; counts
echo "== restart the stores (their data lives in the container layer)"
for d in $STORES; do kubectl rollout restart "deploy/$d-$SUFFIX" > /dev/null; done
for d in $STORES; do kubectl rollout status "deploy/$d-$SUFFIX" --timeout=180s | tail -1; done
echo "== restart the services (they seed the stores at start)"
SVCS=$(kubectl get deploy -o name | grep -- "-service-$SUFFIX")
[ -n "$SVCS" ] || { echo "no *-service-$SUFFIX deployments"; exit 1; }
for d in $SVCS; do kubectl rollout restart "$d" > /dev/null; done
for d in $SVCS; do kubectl rollout status "$d" --timeout=240s | tail -1; done
sleep 10
echo "== after"; counts
bad=$(echo "$EXPECT" | while read -r dep dbn coll want; do
    got=$(kubectl exec "deploy/$dep-$SUFFIX" -- mongo --quiet --eval "db.getSiblingDB(\"$dbn\").$coll.count()" 2>/dev/null | tail -1)
    [ "${got:-0}" = "$want" ] || echo "$dbn.$coll=${got:-?}!=$want"
done)
[ -z "$bad" ] || { echo "seed verification failed: $bad"; exit 1; }
echo "reseed done $(date '+%F %T'): the seeded rows are exact"
