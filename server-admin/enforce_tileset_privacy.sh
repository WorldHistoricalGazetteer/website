#!/bin/bash
# Take tilesets of private, embargoed or deleted datasets/collections out of service.
# Runs on the PRODUCTION tile host (which also runs the production web container), by cron:
#
#   */15 * * * * /bin/bash $HOME/sites/whgazetteer-org/server-admin/enforce_tileset_privacy.sh >> $HOME/tileset_privacy.log 2>&1
#
# Reversible: see quarantine_tilesets.py. Making a dataset public again does not bring a
# tileset back; restore it from its manifest or rebuild it.
# MAX_QUARANTINE guards against a wrong database or a bug emptying the tileserver.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
WEB_CONTAINER="${WEB_CONTAINER:-web_whgazetteer-org_main}"
TILES_DIR="${TILES_DIR:-$HOME/tiles}"
RESTART_SCRIPT="${RESTART_SCRIPT:-/srv/restart_services.sh}"
MAX_QUARANTINE="${MAX_QUARANTINE:-5}"

audit() {
    local out
    out=$(docker exec "$WEB_CONTAINER" python manage.py audit_tilesets) || return 1
    # Without the closing line an empty list means "did not run", not "nothing wrong".
    grep -q '^AUDIT-COMPLETE ' <<<"$out" || return 1
    grep -E '^(datasets|collections|whg)-[0-9]+$' <<<"$out" || true
}

keys=$(audit) || { echo "$(date -u +%FT%TZ) ERROR: tileset audit failed" >&2; exit 1; }
[ -n "$keys" ] || exit 0

echo "$(date -u +%FT%TZ) tilesets that must not be served: $(echo $keys)"
# Word splitting is intended: the keys are validated above.
python3 "$HERE/quarantine_tilesets.py" quarantine --tiles-dir "$TILES_DIR" --max "$MAX_QUARANTINE" --apply $keys
# Restart even if every key was already deregistered: an earlier restart may have failed.
(cd "$(dirname "$RESTART_SCRIPT")" && bash "$RESTART_SCRIPT")

left=$(audit) || { echo "ERROR: could not verify after restart" >&2; exit 1; }
if [ -n "$left" ]; then
    echo "ERROR: still served after restart: $(echo $left)" >&2
    exit 1
fi
echo "$(date -u +%FT%TZ) done"
