#!/usr/bin/env bash
#
# bosch-probe.sh - standalone Home Connect wire-protocol probe, no Hubitat required.
#
# This is the only test harness for bosch.groovy and bosch-dishwasher.groovy, mirroring
# hubitat-rainbird/rainbird-probe.sh: a way to see the real wire bytes before writing (or debugging) the driver
# code that has to parse them. Two questions it answers empirically rather than by reading docs:
#   - `refresh`: which token-refresh parameter shape (client_secret vs client_id) your app registration needs.
#   - `stream`:  what the raw SSE bytes actually look like (bare ':' keep-alives, blank-line delimiters, event
#                names) - the thing bosch.groovy's parse() reassembly logic has to get exactly right.
#
# All secrets come from environment variables and are never echoed or logged.
#
# Usage:
#   export HC_CLIENT_ID=...
#   export HC_CLIENT_SECRET=...        # optional - leave unset if your app has none
#   export HC_ACCESS_TOKEN=...         # after pairing
#   export HC_REFRESH_TOKEN=...        # after pairing
#   export HC_HAID=...                 # after `./bosch-probe.sh appliances`
#
#   ./bosch-probe.sh pair
#   ./bosch-probe.sh refresh
#   ./bosch-probe.sh appliances
#   ./bosch-probe.sh status
#   ./bosch-probe.sh settings
#   ./bosch-probe.sh constraints <key>
#   ./bosch-probe.sh set <key> <value>
#   ./bosch-probe.sh batch <key1> <value1> [<key2> <value2> ...]
#   ./bosch-probe.sh stream
#   ./bosch-probe.sh events
#   ./bosch-probe.sh programs
#
# Fridge and dishwasher must use separate Device Flow Client IDs. Pairing a second client on the fridge
# Client ID can revoke the fridge refresh token.
#
# Every subcommand counts against the same 1000 requests/day and 10-errors/10-minutes quota bosch.groovy has to
# live within, so each one prints a reminder before it runs.

set -euo pipefail

API_BASE="https://api.home-connect.com/api"
AUTH_BASE="https://api.home-connect.com"
SCOPES="IdentifyAppliance Monitor Settings Control"

usage() {
    sed -n '2,37p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
}

quota_reminder() {
    echo "--- quota reminder: 1000 req/day, 50/min, 10 error responses/10min -> 10min block ---" >&2
}

require() {
    local var="$1"
    if [ -z "${!var:-}" ]; then
        echo "Error: \$${var} is not set. See usage (./bosch-probe.sh with no args)." >&2
        exit 1
    fi
}

json_get() {
    # Minimal dependency-free-ish JSON field extractor via python3 (present on macOS by default).
    python3 -c "import sys, json; d = json.load(sys.stdin); print(d$1)" 2>/dev/null || true
}

cmd_pair() {
    require HC_CLIENT_ID
    quota_reminder

    echo "Requesting device code..." >&2
    local form="client_id=${HC_CLIENT_ID}&scope=$(python3 -c "import urllib.parse,sys; print(urllib.parse.quote(sys.argv[1]))" "$SCOPES")"
    local resp
    resp=$(curl -sS -X POST "${AUTH_BASE}/security/oauth/device_authorization" \
        -H "Content-Type: application/x-www-form-urlencoded" \
        -d "$form")

    echo "$resp" | python3 -m json.tool >&2 || echo "$resp" >&2

    local device_code user_code verify_url expires_in
    device_code=$(echo "$resp" | json_get "['device_code']")
    user_code=$(echo "$resp" | json_get "['user_code']")
    verify_url=$(echo "$resp" | json_get "['verification_uri_complete']")
    expires_in=$(echo "$resp" | json_get "['expires_in']")

    if [ -z "$device_code" ]; then
        echo "Failed to obtain a device code - see response above." >&2
        exit 1
    fi

    echo "" >&2
    echo "Open: ${verify_url}" >&2
    echo "User code: ${user_code}" >&2
    echo "Expires in: ${expires_in}s. This driver polls at 30s intervals, mirroring bosch.groovy exactly." >&2
    echo "" >&2

    local attempt=0
    local max_attempts=9
    while [ "$attempt" -lt "$max_attempts" ]; do
        attempt=$((attempt + 1))
        sleep 30
        echo "Checking (attempt ${attempt} of ${max_attempts})..." >&2

        local token_form="grant_type=device_code&device_code=${device_code}&client_id=${HC_CLIENT_ID}"
        if [ -n "${HC_CLIENT_SECRET:-}" ]; then
            token_form="${token_form}&client_secret=${HC_CLIENT_SECRET}"
        fi

        local token_resp
        token_resp=$(curl -sS -X POST "${AUTH_BASE}/security/oauth/token" \
            -H "Content-Type: application/x-www-form-urlencoded" \
            -d "$token_form")

        local err
        err=$(echo "$token_resp" | json_get "['error']" 2>/dev/null || true)

        if [ -z "$err" ]; then
            echo "" >&2
            echo "Paired. Token response (SAVE the refresh_token, it is shown once):" >&2
            echo "$token_resp" | python3 -m json.tool >&2
            exit 0
        elif [ "$err" = "authorization_pending" ]; then
            continue
        else
            echo "Pairing failed: ${err}" >&2
            echo "$token_resp" >&2
            exit 1
        fi
    done

    echo "Gave up after ${max_attempts} attempts - code likely expired. Run pair again." >&2
    exit 1
}

cmd_refresh() {
    require HC_CLIENT_ID
    require HC_REFRESH_TOKEN
    quota_reminder

    echo "=== Trying refresh with client_secret (confidential-client shape) ===" >&2
    if [ -n "${HC_CLIENT_SECRET:-}" ]; then
        local resp1
        resp1=$(curl -sS -w "\nHTTP_STATUS:%{http_code}" -X POST "${AUTH_BASE}/security/oauth/token" \
            -H "Content-Type: application/x-www-form-urlencoded" \
            -d "grant_type=refresh_token&refresh_token=${HC_REFRESH_TOKEN}&client_secret=${HC_CLIENT_SECRET}")
        echo "$resp1" >&2
    else
        echo "HC_CLIENT_SECRET not set - skipping this shape." >&2
    fi

    echo "" >&2
    echo "=== Trying refresh with client_id (public-client shape) ===" >&2
    local resp2
    resp2=$(curl -sS -w "\nHTTP_STATUS:%{http_code}" -X POST "${AUTH_BASE}/security/oauth/token" \
        -H "Content-Type: application/x-www-form-urlencoded" \
        -d "grant_type=refresh_token&refresh_token=${HC_REFRESH_TOKEN}&client_id=${HC_CLIENT_ID}")
    echo "$resp2" >&2

    echo "" >&2
    echo "Whichever shape returned a 200 with an access_token is the one bosch.groovy's refreshAccessToken() should use." >&2
}

cmd_appliances() {
    require HC_ACCESS_TOKEN
    quota_reminder
    curl -sS "${API_BASE}/homeappliances" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
}

cmd_status() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    quota_reminder
    curl -sS "${API_BASE}/homeappliances/${HC_HAID}/status" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
}

cmd_settings() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    quota_reminder
    curl -sS "${API_BASE}/homeappliances/${HC_HAID}/settings" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
}

cmd_constraints() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    local key="${1:?Usage: bosch-probe.sh constraints <key>}"
    quota_reminder
    curl -sS "${API_BASE}/homeappliances/${HC_HAID}/settings/${key}" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
}

cmd_set() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    local key="${1:?Usage: bosch-probe.sh set <key> <value>}"
    local value="${2:?Usage: bosch-probe.sh set <key> <value>}"
    quota_reminder

    local body
    body=$(python3 -c "import json,sys; v=sys.argv[1]; v = True if v=='true' else (False if v=='false' else (float(v) if v.replace('.','',1).replace('-','',1).isdigit() else v)); print(json.dumps({'data':{'key':sys.argv[2],'value':v}}))" "$value" "$key")

    echo "=== PUT with the vendor content type (what bosch.groovy actually sends) ===" >&2
    curl -sS -w "\nHTTP_STATUS:%{http_code}\n" -X PUT "${API_BASE}/homeappliances/${HC_HAID}/settings/${key}" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" \
        -H "Content-Type: application/vnd.bsh.sdk.v1+json" \
        -d "$body"

    echo "" >&2
    echo "=== Repeating with Content-Type: application/json, to demonstrate the 415 the driver's logHttpError() diagnoses ===" >&2
    curl -sS -w "\nHTTP_STATUS:%{http_code}\n" -X PUT "${API_BASE}/homeappliances/${HC_HAID}/settings/${key}" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" \
        -H "Content-Type: application/json" \
        -d "$body"
}

cmd_batch() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    if [ "$#" -lt 2 ] || [ "$(( $# % 2 ))" -ne 0 ]; then
        echo "Usage: bosch-probe.sh batch <key1> <value1> [<key2> <value2> ...]" >&2
        exit 1
    fi
    quota_reminder

    local body
    body=$(python3 -c "
import json, sys
args = sys.argv[1:]
items = []
for i in range(0, len(args), 2):
    key, raw = args[i], args[i+1]
    if raw == 'true': v = True
    elif raw == 'false': v = False
    else:
        try: v = float(raw) if '.' in raw else int(raw)
        except ValueError: v = raw
    items.append({'key': key, 'value': v})
print(json.dumps({'data': items}))
" "$@")

    echo "Answers the batch endpoint's partial-failure question - watch whether a bad key among good ones fails all-or-nothing." >&2
    curl -sS -w "\nHTTP_STATUS:%{http_code}\n" -X PUT "${API_BASE}/homeappliances/${HC_HAID}/settings" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" \
        -H "Content-Type: application/vnd.bsh.sdk.v1+json" \
        -d "$body"
}

cmd_stream() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    quota_reminder
    echo "Dumping raw SSE wire bytes (Ctrl-C to stop). This is the only way to validate the driver's parse()" >&2
    echo "line-reassembly against reality - watch for bare ':' keep-alive lines and the blank-line delimiters." >&2
    echo "" >&2
    curl -sS -N "${API_BASE}/homeappliances/${HC_HAID}/events" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: text/event-stream" | cat -A
}

cmd_events() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    quota_reminder
    echo "One-shot events snapshot - answers whether this covers the same keys as /status + /settings combined." >&2
    curl -sS "${API_BASE}/homeappliances/${HC_HAID}/events" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
}

cmd_programs() {
    require HC_ACCESS_TOKEN
    require HC_HAID
    quota_reminder
    echo "=== selected program ===" >&2
    curl -sS "${API_BASE}/homeappliances/${HC_HAID}/programs/selected" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
    echo "=== active program ===" >&2
    curl -sS "${API_BASE}/homeappliances/${HC_HAID}/programs/active" \
        -H "Authorization: Bearer ${HC_ACCESS_TOKEN}" \
        -H "Accept: application/vnd.bsh.sdk.v1+json" | python3 -m json.tool
}

main() {
    local cmd="${1:-}"
    [ -n "$cmd" ] || usage
    shift || true

    case "$cmd" in
        pair)        cmd_pair "$@" ;;
        refresh)     cmd_refresh "$@" ;;
        appliances)  cmd_appliances "$@" ;;
        status)      cmd_status "$@" ;;
        settings)    cmd_settings "$@" ;;
        constraints) cmd_constraints "$@" ;;
        set)         cmd_set "$@" ;;
        batch)       cmd_batch "$@" ;;
        stream)      cmd_stream "$@" ;;
        events)      cmd_events "$@" ;;
        programs)    cmd_programs "$@" ;;
        *)           usage ;;
    esac
}

main "$@"
