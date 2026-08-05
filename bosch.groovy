/***********************************************************************************************************************
*  Copyright 2026 solaegis
*
*  Contributors:
*  craigde - craigde/hubitat-homeconnect-v3 documented several hard-won Hubitat eventStream lessons (line-by-line
*            parse() delivery, the blank-delimiter-as-empty-call behaviour, Hubitat reporting STOP/ERROR on a stream
*            that is still actually alive, and the "Too many follow-up requests" rate signal). Those lessons are
*            reused here, credited at each point they apply, though this driver's architecture (single file, no
*            parent app, Device Flow auth, hybrid key discovery) is not derived from that project.
*
*  Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
*  in compliance with the License. You may obtain a copy of the License at:
*
*      http://www.apache.org/licenses/LICENSE-2.0
*
*  Unless required by applicable law or agreed to in writing, software distributed under the License is distributed
*  on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License
*  for the specific language governing permissions and limitations under the License.
*
*  Bosch Home Connect Fridge Freezer Driver
*
*  Talks to a Bosch (or Siemens/Neff/etc.) fridge-freezer through the Home Connect cloud API
*  (https://api.home-connect.com). Authenticates with OAuth2 Device Flow (no redirect URI, no parent app, no
*  Hubitat cloud endpoint). Live state comes from a server-sent-events stream - opening it costs one API request,
*  and everything delivered over it afterwards, including keep-alives, is free. Polling is only a degraded
*  fallback: Home Connect enforces a hard 1000 request/day quota per client+account, so this driver treats every
*  HTTP call as something to budget, not something to do reflexively.
*
*  for use with HUBITAT
*
***********************************************************************************************************************/

public static String version()      {  return "v1.0.1"  }

/***********************************************************************************************************************
*
*   08/04/2026: 1.0.1  - Stop burning the daily API budget on preference saves and stream flaps.
*                      * Skip stream reconnect when already healthy on initialize().
*                      * Do not reset the daily stream-reconnect counter on every START event.
*                      * Gate connectStream() on the daily request budget; debounce reconcile after stream events.
*                      * Stop constraint discovery when the budget is exhausted instead of log-spamming.
*   08/04/2026: 1.0.0  - First stable release.
*                      * Fix Hubitat static-scope compile errors in KEY_MAP and ATTR_TO_KEY initialisation.
*                      * Replace invalid Configure capability with configure command.
*                      * Map legacy BSH.Common.Status.DoorState to doorState and contact attributes.
*   08/04/2026: 0.9.0  - Initial release.
*                      * OAuth2 Device Flow pairing (startPairing/checkPairing), no redirect URI required.
*                      * Token refresh at 80% of lifetime, with rotation persistence and a one-generation fallback.
*                      * Hybrid discovery: enumerates /settings and /status on Configure, caches per-key
*                        constraints (min/max/stepsize/access/allowedvalues), and reports unmapped keys by name.
*                      * SSE event stream primary, polling fallback only when the stream is disabled or degraded.
*                      * Local negative-cache for unsupported keys and full precondition validation before every
*                        write, so a rejected write never costs an HTTP request more than once.
*                      * Self-imposed daily request budget and a 10-minute API-error cooldown, both tighter than
*                        Home Connect's own limits, so this driver stays under the wall instead of finding it.
*/

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.Field

// ---------------------------------------------------------------------------------------------------------------------
// Constants. Kept as named @Field tables - not scattered literals - because several of these numbers (rate limits,
// scope names, Device Flow response shapes) come from Home Connect documentation that could not be independently
// re-verified (it is a JS-rendered SPA that resists a second automated pass). If the real appliance disagrees,
// there is exactly one place to fix it.
// ---------------------------------------------------------------------------------------------------------------------

@Field static final String API_BASE  = "https://api.home-connect.com/api"
@Field static final String AUTH_BASE = "https://api.home-connect.com"
@Field static final String SCOPES    = "IdentifyAppliance Monitor Settings Control"

// Device Flow polling. The server's own suggested `interval` (typically 5s) is deliberately ignored: Home Connect
// returns "authorization_pending" as an HTTP 400, and this API blocks a client for 10 minutes after 10 error
// responses in any 10-minute window. Polling every 5s for a 300s code lifetime would be 60 error responses - six
// times over that limit - and would lock the driver out before a human finished approving the request.
@Field static final Integer PAIR_POLL_SECONDS    = 30
@Field static final Integer PAIR_MAX_ATTEMPTS    = 9
@Field static final Integer PAIR_EXPIRES_DEFAULT = 300

// Refresh at 80% of the access token's lifetime (~19.2h of 24h). That leaves ~4.8h of headroom, enough for the
// retry ladder below to run three times over and still have hours of slack before the token actually dies.
@Field static final BigDecimal TOKEN_REFRESH_FRACTION = 0.8

// GET /settings is a thin list (key + value only, no constraints), so constraints are fetched per key. Draining
// the queue as a runInMillis chain at 400ms/tick is 2.5 req/s - comfortably inside both the 10/s average and the
// 50/min limit - and a serialised chain is the only way to be sure a synchronous loop does not burst past either.
@Field static final Integer DISCOVERY_MAX_CONSTRAINTS = 30
@Field static final Integer DISCOVERY_TICK_MS          = 400

// SSE. Opening the stream is 1 request; every keep-alive and message after that costs nothing - the entire reason
// this driver treats the stream as primary and polling as a fallback.
@Field static final Integer SSE_BUFFER_MAX         = 10240
@Field static final Long    STREAM_STALE_MS        = 180000L
@Field static final Integer MAX_RECONNECTS_PER_DAY = 100

// Deliberately 6, not Home Connect's own 10: the goal is to stay under the limit, not find exactly where it is.
@Field static final Integer ERROR_BUDGET_THRESHOLD = 6

@Field static final List FRIDGE_TYPES = ["FridgeFreezer", "Refrigerator", "Freezer", "WineCooler"]

@Field static final String KEY_TEMPERATURE_UNIT = "BSH.Common.Setting.TemperatureUnit"
@Field static final String KEY_DOOR_STATE        = "BSH.Common.Status.DoorState"

// ---------------------------------------------------------------------------------------------------------------------
// KEY_MAP is the single source of truth mapping a Home Connect key to a Hubitat attribute name and how to
// normalise its value. Discovery, the SSE dispatcher and the write path all read from this one table, so they
// cannot drift apart from each other. ATTR_TO_KEY_CACHE is its inverse, built lazily by attrToKeyMap() so
// write commands can look a key up by attribute name without duplicating the literal string a second time.
//
// kind:
//   door     - status, dual-namespace enum (Refrigeration.Common.EnumType.Door.States.* or legacy
//              BSH.Common.EnumType.DoorState.*), normalised to open/closed/unknown via enumTail().
//   onoff    - setting, Boolean, surfaced as the Hubitat-conventional "on"/"off" string.
//   bool     - status, Boolean, surfaced as "true"/"false" (these are gating flags, not switches).
//   presence - event, EventPresentState enum (Present/Off/Confirmed).
//   enum     - setting, a Home Connect enum value; only the trailing segment is kept.
//   number   - setting or status, numeric, carries a unit.
//   string   - anything else, stored as-is (diagnostic only).
// ---------------------------------------------------------------------------------------------------------------------

@Field static final Map KEY_MAP = [
    "Refrigeration.Common.Status.Door.Refrigerator":  [attr: "doorRefrigerator",  kind: "door"],
    "Refrigeration.Common.Status.Door.Refrigerator2": [attr: "doorRefrigerator2", kind: "door"],
    "Refrigeration.Common.Status.Door.Refrigerator3": [attr: "doorRefrigerator3", kind: "door"],
    "Refrigeration.Common.Status.Door.Freezer":       [attr: "doorFreezer",       kind: "door"],
    "Refrigeration.Common.Status.Door.BottleCooler":  [attr: "doorBottleCooler",  kind: "door"],
    "Refrigeration.Common.Status.Door.Chiller":       [attr: "doorChiller",       kind: "door"],
    "Refrigeration.Common.Status.Door.ChillerCommon": [attr: "doorChillerCommon", kind: "door"],
    "Refrigeration.Common.Status.Door.ChillerLeft":   [attr: "doorChillerLeft",   kind: "door"],
    "Refrigeration.Common.Status.Door.ChillerRight":  [attr: "doorChillerRight",  kind: "door"],
    "Refrigeration.Common.Status.Door.FlexCompartment": [attr: "doorFlexCompartment", kind: "door"],
    "Refrigeration.Common.Status.Door.WineCompartment": [attr: "doorWineCompartment", kind: "door"],
    "BSH.Common.Status.DoorState":                    [attr: "doorState",         kind: "door"],

    "Refrigeration.FridgeFreezer.Setting.SetpointTemperatureRefrigerator": [attr: "setpointRefrigerator", kind: "number", writable: true],
    "Refrigeration.FridgeFreezer.Setting.SetpointTemperatureFreezer":     [attr: "setpointFreezer",       kind: "number", writable: true],
    "Refrigeration.Common.Setting.BottleCooler.SetpointTemperature":      [attr: "setpointBottleCooler",  kind: "number", writable: true],
    "Refrigeration.Common.Setting.ChillerLeft.SetpointTemperature":       [attr: "setpointChillerLeft",   kind: "number", writable: true],
    "Refrigeration.Common.Setting.ChillerRight.SetpointTemperature":      [attr: "setpointChillerRight",  kind: "number", writable: true],
    "Refrigeration.Common.Setting.ChillerCommon.SetpointTemperature":     [attr: "setpointChillerCommon", kind: "number", writable: true],
    "Refrigeration.Common.Setting.WineCompartment.SetpointTemperature":   [attr: "setpointWineCompartment",  kind: "number", writable: true],
    "Refrigeration.Common.Setting.WineCompartment2.SetpointTemperature":  [attr: "setpointWineCompartment2", kind: "number", writable: true],
    "Refrigeration.Common.Setting.WineCompartment3.SetpointTemperature":  [attr: "setpointWineCompartment3", kind: "number", writable: true],

    "Refrigeration.FridgeFreezer.Setting.SuperModeRefrigerator": [attr: "superModeRefrigerator", kind: "onoff", writable: true],
    "Refrigeration.FridgeFreezer.Setting.SuperModeFreezer":      [attr: "superModeFreezer",      kind: "onoff", writable: true],
    "Refrigeration.Common.Setting.EcoMode":              [attr: "ecoMode",          kind: "onoff", writable: true],
    "Refrigeration.Common.Setting.SabbathMode":          [attr: "sabbathMode",      kind: "onoff", writable: true],
    "Refrigeration.Common.Setting.VacationMode":         [attr: "vacationMode",     kind: "onoff", writable: true],
    "Refrigeration.Common.Setting.FreshMode":            [attr: "freshMode",        kind: "onoff", writable: true],
    "Refrigeration.Common.Setting.Dispenser.Enabled":    [attr: "dispenserEnabled", kind: "onoff", writable: true],
    "BSH.Common.Setting.ChildLock":     [attr: "childLock",        kind: "onoff",  writable: true],
    "BSH.Common.Setting.TemperatureUnit": [attr: "temperatureUnit",  kind: "tempUnit", writable: true],
    "BSH.Common.Setting.PowerState":   [attr: "powerState",       kind: "string", writable: false],

    "Refrigeration.Common.Setting.Light.Internal.Power":      [attr: "internalLightPower",      kind: "onoff",  writable: true],
    "Refrigeration.Common.Setting.Light.Internal.Brightness": [attr: "internalLightBrightness", kind: "number", writable: true],
    "Refrigeration.Common.Setting.Light.External.Power":      [attr: "externalLightPower",      kind: "onoff",  writable: true],
    "Refrigeration.Common.Setting.Light.External.Brightness": [attr: "externalLightBrightness", kind: "number", writable: true],

    "Refrigeration.Common.Setting.Door.AssistantFridge":         [attr: "doorAssistantFridge",         kind: "onoff",  writable: true],
    "Refrigeration.Common.Setting.Door.AssistantFreezer":        [attr: "doorAssistantFreezer",        kind: "onoff",  writable: true],
    "Refrigeration.Common.Setting.Door.AssistantForceFridge":    [attr: "doorAssistantForceFridge",    kind: "enum",   writable: true],
    "Refrigeration.Common.Setting.Door.AssistantForceFreezer":   [attr: "doorAssistantForceFreezer",   kind: "enum",   writable: true],
    "Refrigeration.Common.Setting.Door.AssistantTriggerFridge":  [attr: "doorAssistantTriggerFridge",  kind: "enum",   writable: true],
    "Refrigeration.Common.Setting.Door.AssistantTriggerFreezer": [attr: "doorAssistantTriggerFreezer", kind: "enum",   writable: true],
    "Refrigeration.Common.Setting.Door.AssistantTimeoutFridge":  [attr: "doorAssistantTimeoutFridge",  kind: "number", writable: true],
    "Refrigeration.Common.Setting.Door.AssistantTimeoutFreezer": [attr: "doorAssistantTimeoutFreezer", kind: "number", writable: true],

    "Refrigeration.FridgeFreezer.Event.DoorAlarmRefrigerator":   [attr: "doorAlarmRefrigerator",   kind: "presence"],
    "Refrigeration.FridgeFreezer.Event.DoorAlarmFreezer":        [attr: "doorAlarmFreezer",        kind: "presence"],
    "Refrigeration.FridgeFreezer.Event.TemperatureAlarmFreezer": [attr: "temperatureAlarmFreezer", kind: "presence"],

    "BSH.Common.Status.RemoteControlActive":       [attr: "remoteControlActive",       kind: "bool"],
    "BSH.Common.Status.RemoteControlStartAllowed": [attr: "remoteControlStartAllowed", kind: "bool"],
    "BSH.Common.Status.LocalControlActive":        [attr: "localControlActive",        kind: "bool"]
]

// Built lazily via attrToKeyMap(): Hubitat rejects cross-references between @Field static symbols in
// static initializers (same class of failure as using KEY_TEMPERATURE_UNIT as a KEY_MAP key above).
@Field static Map ATTR_TO_KEY_CACHE

metadata {
    definition (name: "Bosch Home Connect Fridge Freezer", namespace: "solaegis", author: "solaegis") {

        capability "Initialize"
        capability "Refresh"
        capability "Actuator"
        capability "Sensor"
        capability "ContactSensor"

        attribute "commStatus",                  "enum",   ["online", "offline"]
        attribute "lastPoll",                    "string"

        attribute "authStatus",                  "enum",   ["unconfigured", "pairing", "authorized", "expired", "failed"]
        attribute "pairingCode",                 "string"
        attribute "pairingUrl",                  "string"
        attribute "tokenExpires",                "string"

        attribute "streamStatus",                "enum",   ["connected", "connecting", "disconnected", "cooldown", "disabled"]
        attribute "applianceConnected",          "enum",   ["true", "false", "unknown"]
        attribute "lastStreamMessage",           "string"
        attribute "haId",                        "string"
        attribute "applianceName",               "string"
        attribute "applianceBrand",               "string"
        attribute "applianceModel",              "string"
        attribute "applianceType",               "string"

        attribute "contact",                     "enum",   ["open", "closed"]
        attribute "doorState",                   "enum",   ["open", "closed", "unknown"]
        attribute "doorRefrigerator",            "enum",   ["open", "closed", "unknown"]
        attribute "doorRefrigerator2",           "enum",   ["open", "closed", "unknown"]
        attribute "doorRefrigerator3",           "enum",   ["open", "closed", "unknown"]
        attribute "doorFreezer",                 "enum",   ["open", "closed", "unknown"]
        attribute "doorBottleCooler",            "enum",   ["open", "closed", "unknown"]
        attribute "doorChiller",                 "enum",   ["open", "closed", "unknown"]
        attribute "doorChillerCommon",           "enum",   ["open", "closed", "unknown"]
        attribute "doorChillerLeft",             "enum",   ["open", "closed", "unknown"]
        attribute "doorChillerRight",            "enum",   ["open", "closed", "unknown"]
        attribute "doorFlexCompartment",         "enum",   ["open", "closed", "unknown"]
        attribute "doorWineCompartment",         "enum",   ["open", "closed", "unknown"]

        attribute "setpointRefrigerator",        "number"
        attribute "setpointFreezer",             "number"
        attribute "setpointBottleCooler",        "number"
        attribute "setpointChillerLeft",         "number"
        attribute "setpointChillerRight",        "number"
        attribute "setpointChillerCommon",       "number"
        attribute "setpointWineCompartment",     "number"
        attribute "setpointWineCompartment2",    "number"
        attribute "setpointWineCompartment3",    "number"

        attribute "setpointRefrigeratorMin",     "number"
        attribute "setpointRefrigeratorMax",     "number"
        attribute "setpointFreezerMin",          "number"
        attribute "setpointFreezerMax",          "number"

        attribute "superModeRefrigerator",       "enum",   ["on", "off"]
        attribute "superModeFreezer",            "enum",   ["on", "off"]
        attribute "ecoMode",                     "enum",   ["on", "off"]
        attribute "sabbathMode",                 "enum",   ["on", "off"]
        attribute "vacationMode",                "enum",   ["on", "off"]
        attribute "freshMode",                   "enum",   ["on", "off"]
        attribute "dispenserEnabled",            "enum",   ["on", "off"]
        attribute "childLock",                   "enum",   ["on", "off"]
        attribute "temperatureUnit",              "enum",   ["C", "F"]
        attribute "powerState",                  "string"

        attribute "internalLightPower",          "enum",   ["on", "off"]
        attribute "internalLightBrightness",     "number"
        attribute "externalLightPower",          "enum",   ["on", "off"]
        attribute "externalLightBrightness",     "number"

        attribute "doorAssistantFridge",         "enum",   ["on", "off"]
        attribute "doorAssistantFreezer",        "enum",   ["on", "off"]
        attribute "doorAssistantForceFridge",    "enum",   ["LowForce", "MiddleForce", "HighForce"]
        attribute "doorAssistantForceFreezer",   "enum",   ["LowForce", "MiddleForce", "HighForce"]
        attribute "doorAssistantTriggerFridge",  "enum",   ["Push", "Pull", "PushPull"]
        attribute "doorAssistantTriggerFreezer", "enum",   ["Push", "Pull", "PushPull"]
        attribute "doorAssistantTimeoutFridge",  "number"
        attribute "doorAssistantTimeoutFreezer", "number"

        attribute "doorAlarmRefrigerator",       "enum",   ["Present", "Off", "Confirmed"]
        attribute "doorAlarmFreezer",            "enum",   ["Present", "Off", "Confirmed"]
        attribute "temperatureAlarmFreezer",     "enum",   ["Present", "Off", "Confirmed"]
        attribute "lastEvent",                   "string"

        attribute "remoteControlActive",         "enum",   ["true", "false", "unknown"]
        attribute "remoteControlStartAllowed",   "enum",   ["true", "false", "unknown"]
        attribute "localControlActive",          "enum",   ["true", "false", "unknown"]

        attribute "apiRequestsToday",             "number"
        attribute "unsupportedKeyCount",          "number"

        command "startPairing"
        command "checkPairing"
        command "cancelPairing"
        command "refreshAccessToken"
        command "clearCredentials"

        command "listAppliances"
        command "configure"
        command "refreshConstraints"

        command "connectStream"
        command "disconnectStream"

        command "dumpState"

        // Literal ranges/lists rather than the @Field constants above: metadata is evaluated during driver parse,
        // and relying on @Field static initialisation order inside this block is not worth the risk.
        command "setFridgeSetpoint",  [[name: "temperature*", type: "NUMBER", description: "Refrigerator setpoint, in the appliance's current temperature unit"]]
        command "setFreezerSetpoint", [[name: "temperature*", type: "NUMBER", description: "Freezer setpoint, in the appliance's current temperature unit"]]
        command "setCompartmentSetpoint", [[name: "compartment*", type: "ENUM", constraints: ["BottleCooler", "ChillerLeft", "ChillerRight", "ChillerCommon", "WineCompartment", "WineCompartment2", "WineCompartment3"]],
                                           [name: "temperature*", type: "NUMBER"]]

        command "setSuperModeRefrigerator", [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setSuperModeFreezer",      [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setEcoMode",               [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setSabbathMode",           [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setVacationMode",          [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setFreshMode",             [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setDispenser",             [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setChildLock",             [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]

        command "setInternalLight",           [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setExternalLight",           [[name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setInternalLightBrightness", [[name: "level*", type: "NUMBER", description: "Brightness percent, 0-100"]]
        command "setExternalLightBrightness", [[name: "level*", type: "NUMBER", description: "Brightness percent, 0-100"]]

        command "setTemperatureUnit", [[name: "unit*", type: "ENUM", constraints: ["Celsius", "Fahrenheit"]]]

        command "setDoorAssistant",        [[name: "compartment*", type: "ENUM", constraints: ["Fridge", "Freezer"]], [name: "state*", type: "ENUM", constraints: ["on", "off"]]]
        command "setDoorAssistantForce",   [[name: "compartment*", type: "ENUM", constraints: ["Fridge", "Freezer"]], [name: "force*", type: "ENUM", constraints: ["LowForce", "MiddleForce", "HighForce"]]]
        command "setDoorAssistantTrigger", [[name: "compartment*", type: "ENUM", constraints: ["Fridge", "Freezer"]], [name: "trigger*", type: "ENUM", constraints: ["Push", "Pull", "PushPull"]]]
        command "setDoorAssistantTimeout", [[name: "compartment*", type: "ENUM", constraints: ["Fridge", "Freezer"]], [name: "seconds*", type: "NUMBER"]]

        // Escape hatch: hybrid discovery will find keys on the real appliance that no dedicated command above
        // covers. Without this, discovery could surface a key the user can read but never write.
        command "setSetting", [[name: "key*",   type: "STRING", description: "Full Home Connect setting key, e.g. Refrigeration.Common.Setting.EcoMode"],
                               [name: "value*", type: "STRING", description: "Value as a string. true/false, a number, or a full enum value."]]
    }

    preferences {
        input name: "clientId",           type: "string",   title: "Home Connect Client ID",                     required: true
        input name: "clientSecret",       type: "password", title: "Home Connect Client Secret (leave blank if your Device Flow application was not issued one)",
                                                                                                                  required: false
        input name: "haId",               type: "string",   title: "Appliance haId (blank = auto-select the only refrigeration appliance on the account)",
                                                                                                                  required: false
        input name: "primaryDoor",        type: "enum",     title: "Which door drives the standard 'contact' attribute", required: true, defaultValue: "Refrigerator",
              options: ["Refrigerator", "Freezer", "Chiller", "BottleCooler", "WineCompartment", "FlexCompartment"]
        input name: "acceptLanguage",     type: "enum",     title: "Accept-Language for Home Connect display strings", required: true, defaultValue: "en-GB",
              options: ["en-GB", "en-US", "de-DE", "fr-FR", "nl-NL", "es-ES", "it-IT", "sv-SE", "pl-PL"]
        input name: "streamEnabled",      type: "bool",     title: "Use the live event stream (strongly recommended - polling burns the daily API quota)",
                                                                                                                  required: true, defaultValue: true
        input name: "reconcileHours",     type: "enum",     title: "Safety reconcile interval (catches events missed while the stream was down)", required: true, defaultValue: "6",
              options: ["4": "4 hours", "6": "6 hours", "12": "12 hours", "24": "24 hours"]
        input name: "pollFallbackMinutes",type: "enum",     title: "Poll interval when the event stream is unavailable", required: true, defaultValue: "20",
              options: ["15": "15 minutes", "20": "20 minutes", "30": "30 minutes", "60": "1 hour"]
        input name: "confirmWrites",      type: "bool",     title: "Read back after a write (off by default - the event stream confirms writes for free)",
                                                                                                                  required: true, defaultValue: false
        input name: "dailyRequestBudget", type: "number",   title: "Self-imposed daily API request cap (Home Connect hard limit is 1000)",
                                                                                                                  required: true, defaultValue: 800
        input name: "httpTimeout",        type: "number",   title: "HTTP timeout (seconds)",                      required: true, defaultValue: 15
        input name: "failureThreshold",   type: "number",   title: "Consecutive failures before marking the connection offline", required: true, defaultValue: 3
        input name: "isDebug",            type: "bool",     title: "Enable debug logging (auto-disables after 30 minutes)", required: true, defaultValue: false
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------------------------------------------------

void installed() {
    log.info "Bosch driver ${version()} installed"
    state.commFailures = 0
    state.backoff = 1
    state.requestCount = 0
    state.requestDay = utcDateString()
    initialize()
}

void updated() {
    // Hubitat can fire updated() twice on a single "Save Preferences". Ignore the echo.
    Long nowMs = now()
    if (state.lastUpdated && (nowMs - (state.lastUpdated as Long)) < 2000) {
        logDebug "updated() debounced"
        return
    }
    state.lastUpdated = nowMs

    log.info "Bosch driver ${version()} preferences saved"
    initialize()
}

void uninstalled() {
    closeStream()
    unschedule()
}

void initialize() {
    unschedule()

    if (isDebug) {
        log.warn "Debug logging is on and will auto-disable in 30 minutes"
        runIn(1800, "logsOff")
    }

    if (!clientId) {
        log.warn "Bosch driver ${version()}: not configured. Set the Client ID preference, save, then click Start Pairing on this device page."
        updateAttr("authStatus", "unconfigured")
        updateAttr("commStatus", "offline")
        return
    }

    // Fixed cron watchdogs. These are what survive a hub reboot - the runIn() chains they repair do not.
    schedule("0 7 * ? * *",    "tokenWatchdog")
    schedule("0 */5 * ? * *",  "streamWatchdog")

    if (!state.accessToken) {
        updateAttr("authStatus", "unconfigured")
        updateAttr("commStatus", "offline")
        log.warn "Bosch driver ${version()}: not paired. Click Start Pairing on this device page."
        return
    }

    updateAttr("authStatus", "authorized")
    if (streamEnabled) {
        // Every preference save used to tear down and reopen the stream (+1 request) even when it was healthy.
        if (streamStatusIsHealthy()) {
            logDebug "Stream already connected - skipping reconnect on initialize()"
        }
        else {
            connectStream()
        }
    }
    else armFallbackPolling()

    // Reconcile only when stale - saving preferences repeatedly during setup was costing 2 requests per save.
    runIn(5, "reconcileIfDue", [data: [minMinutes: 30, reason: "initialize"]])
}

void logsOff() {
    log.warn "Debug logging auto-disabled"
    device.updateSetting("isDebug", [value: "false", type: "bool"])
}

// ---------------------------------------------------------------------------------------------------------------------
// Standard capability commands and the read path (applyItem is the single place read-side normalisation happens -
// called from discovery, reconcile() and the SSE dispatcher alike).
// ---------------------------------------------------------------------------------------------------------------------

void refresh() {
    if (!requireAuthorized()) return
    reconcile()
}

/** The 2-request resync: GET /status + GET /settings, applied through the same normalisation as everything else. */
void reconcile() {
    if (!requireAuthorized()) return
    if (!state.haId) {
        logDebug "reconcile() skipped - no haId selected yet"
        return
    }

    Map statusResp = apiCall("GET", "/homeappliances/${state.haId}/status")
    if (statusResp.ok) (statusResp.data?.status ?: []).each { item -> applyItem(item as Map) }

    Map settingsResp = apiCall("GET", "/homeappliances/${state.haId}/settings")
    if (settingsResp.ok) (settingsResp.data?.settings ?: []).each { item -> applyItem(item as Map) }

    state.lastReconcileMs = now()
    updateAttr("lastPoll", nowTimestamp())
}

/** Reconcile only when the last one is older than minMinutes. Stream START/CONNECTED and initialize() use this
 *  so a flapping connection cannot generate hundreds of paired GETs in an hour. refresh() still calls reconcile()
 *  directly when the user explicitly asks for a resync. */
void reconcileIfDue(Map data = [:]) {
    if (!requireAuthorized()) return
    if (!state.haId) return

    Integer minMinutes = (data?.minMinutes ?: 15) as Integer
    String reason = data?.reason ?: "scheduled"
    Long lastMs = (state.lastReconcileMs ?: 0) as Long
    if (lastMs && (now() - lastMs) < (minMinutes * 60000L)) {
        logDebug "reconcile skipped (${reason}) - last run ${((now() - lastMs) / 60000) as Integer}m ago"
        return
    }
    reconcile()
}

/** Degraded-mode fallback. Self-disarms once the stream is healthy again - streamWatchdog's periodic reconcile
 *  (every reconcileHours) is the safety net for the steady state, this is only for when the stream cannot be trusted. */
void pollFallback() {
    if (streamEnabled && streamStatusIsHealthy()) {
        logDebug "pollFallback: stream is healthy, not polling"
        return
    }
    reconcile()
    armFallbackPolling()
}

private void armFallbackPolling() {
    Integer minutes = (pollFallbackMinutes ?: "20") as Integer
    runIn(minutes * 60, "pollFallback", [overwrite: true])
}

private Boolean requireAuthorized() {
    if (device.currentValue("authStatus") != "authorized") {
        log.warn "Not authorised - click Start Pairing first."
        return false
    }
    return true
}

// ---------------------------------------------------------------------------------------------------------------------
// OAuth2 Device Flow pairing. No redirect URI, no parent app, no Hubitat cloud endpoint - just a code shown to the
// user that they approve at home-connect.com.
// ---------------------------------------------------------------------------------------------------------------------

void startPairing() {
    if (!clientId) {
        log.warn "Set the Client ID preference and save before pairing."
        return
    }

    unschedule("checkPairing")
    state.remove("deviceCode")
    state.pairingAttempts = 0

    Map form = [client_id: clientId, scope: SCOPES]
    Map r = authCall("/security/oauth/device_authorization", form)

    if (!r.ok) {
        String reason = r.json?.error_description ?: r.json?.error ?: r.transportError ?: "HTTP ${r.status}"
        log.error "Start Pairing failed: ${reason}"
        updateAttr("authStatus", "failed")
        return
    }

    Map j = r.json
    state.deviceCode = j.device_code
    Integer expiresIn = (j.expires_in ?: PAIR_EXPIRES_DEFAULT) as Integer
    state.pairingExpiresAt = now() + (expiresIn * 1000L)
    state.pairingIntervalSeconds = PAIR_POLL_SECONDS

    String userCode = j.user_code as String
    String verifyUrl = (j.verification_uri_complete ?: j.verification_uri) as String

    updateAttr("pairingCode", userCode)
    updateAttr("pairingUrl", verifyUrl)
    updateAttr("authStatus", "pairing")

    String expiresAtStr = new Date(state.pairingExpiresAt as Long).format("HH:mm:ss", location?.timeZone)
    log.info "==============================================================="
    log.info "BOSCH HOME CONNECT PAIRING"
    log.info "  1. Open: ${verifyUrl}"
    log.info "  2. Sign in with your Home Connect account and approve."
    log.info "  3. This code expires at ${expiresAtStr} (${(expiresIn / 60) as Integer} minutes)."
    log.info "  User code: ${userCode}"
    log.info "The driver checks every ${PAIR_POLL_SECONDS} seconds. Click Check Pairing to check immediately."
    log.info "==============================================================="

    runIn(PAIR_POLL_SECONDS, "checkPairing")
}

void checkPairing() {
    if (!state.deviceCode) {
        logDebug "checkPairing() called with no pairing in progress"
        return
    }

    if (now() > ((state.pairingExpiresAt ?: 0) as Long)) {
        log.warn "Pairing code expired - click Start Pairing again"
        stopPairing("failed")
        return
    }

    Integer attempts = ((state.pairingAttempts ?: 0) as Integer) + 1
    state.pairingAttempts = attempts

    // This bound protects the 10-errors-per-10-minutes API budget, not the user's patience: authorization_pending
    // comes back as an HTTP 400, and the server's own suggested interval would burn the whole error budget before
    // a human could finish approving the request.
    if (attempts > PAIR_MAX_ATTEMPTS) {
        log.warn "Pairing not completed after ${PAIR_MAX_ATTEMPTS} checks - click Start Pairing again"
        stopPairing("failed")
        return
    }

    Map form = [grant_type: "device_code", device_code: state.deviceCode, client_id: clientId]
    if (clientSecret) form.client_secret = clientSecret

    Map r = authCall("/security/oauth/token", form)

    if (r.ok) {
        onTokenReceived(r.json)
        return
    }

    String err = r.json?.error as String
    switch (err) {
        case "authorization_pending":
            logDebug "Pairing not yet approved (attempt ${attempts} of ${PAIR_MAX_ATTEMPTS})"
            runIn((state.pairingIntervalSeconds ?: PAIR_POLL_SECONDS) as Integer, "checkPairing")
            break
        case "slow_down":
            state.pairingIntervalSeconds = ((state.pairingIntervalSeconds ?: PAIR_POLL_SECONDS) as Integer) + 5
            log.warn "Home Connect asked us to slow down - now checking every ${state.pairingIntervalSeconds}s"
            runIn(state.pairingIntervalSeconds as Integer, "checkPairing")
            break
        case "access_denied":
            log.warn "Pairing declined in the Home Connect portal."
            stopPairing("failed")
            break
        case "expired_token":
            log.warn "Pairing code expired - click Start Pairing again."
            stopPairing("failed")
            break
        case "invalid_client":
            log.error "Home Connect rejected the Client ID/Secret. Check the Client ID preference - see readme.md " +
                       "about whether your Device Flow application was issued a Client Secret."
            stopPairing("failed")
            break
        default:
            log.error "Pairing failed: ${r.json?.error_description ?: err ?: r.transportError ?: 'HTTP ' + r.status}"
            stopPairing("failed")
    }
}

void cancelPairing() {
    log.info "Pairing cancelled"
    stopPairing("unconfigured")
}

private void stopPairing(String finalAuthStatus) {
    unschedule("checkPairing")
    state.remove("deviceCode")
    state.remove("pairingExpiresAt")
    state.remove("pairingIntervalSeconds")
    updateAttr("authStatus", finalAuthStatus)
    updateAttr("pairingCode", "")
    updateAttr("pairingUrl", "")
}

private void onTokenReceived(Map json) {
    state.refreshTokenPrev = state.refreshToken
    state.accessToken  = json.access_token
    state.refreshToken = json.refresh_token
    Integer expiresIn = (json.expires_in ?: 86400) as Integer
    state.tokenExpiresAt = now() + (expiresIn * 1000L)
    state.tokenObtainedAt = now()
    state.remove("triedPrevRefreshToken")
    state.remove("refreshRetryAttempt")

    unschedule("checkPairing")
    state.remove("deviceCode")
    state.remove("pairingExpiresAt")
    state.remove("pairingIntervalSeconds")

    updateAttr("authStatus", "authorized")
    updateAttr("pairingCode", "")
    updateAttr("pairingUrl", "")
    updateAttr("tokenExpires", new Date(state.tokenExpiresAt as Long).format("yyyy-MM-dd HH:mm:ss", location?.timeZone))

    log.info "Bosch pairing complete - authorized"

    scheduleTokenRefresh(expiresIn)
    configure()
}

void clearCredentials() {
    closeStream()
    unschedule()
    state.remove("accessToken")
    state.remove("refreshToken")
    state.remove("refreshTokenPrev")
    state.remove("tokenExpiresAt")
    state.remove("tokenObtainedAt")
    state.remove("deviceCode")
    state.remove("discovered")
    state.remove("constraints")
    state.remove("unsupported")
    state.remove("constraintQueue")

    updateAttr("authStatus", "unconfigured")
    updateAttr("commStatus", "offline")
    updateAttr("streamStatus", "disconnected")
    updateAttr("pairingCode", "")
    updateAttr("pairingUrl", "")

    log.warn "Credentials cleared. Click Start Pairing on this device page to re-authorise."
}

// ---------------------------------------------------------------------------------------------------------------------
// Token lifecycle
// ---------------------------------------------------------------------------------------------------------------------

private void scheduleTokenRefresh(Integer expiresInSeconds) {
    Integer refreshInSeconds = ((expiresInSeconds ?: 86400) * TOKEN_REFRESH_FRACTION) as Integer
    runIn(refreshInSeconds, "refreshAccessToken", [overwrite: true])
    logDebug "Token refresh scheduled in ${refreshInSeconds}s"
}

void refreshAccessToken() {
    if (!state.refreshToken) {
        logDebug "refreshAccessToken() called with no refresh token stored"
        return
    }

    Map form = [grant_type: "refresh_token", refresh_token: state.refreshToken]
    // Docs show client_secret (no client_id) for a confidential client's refresh; a public client (no secret
    // configured) needs client_id instead. Sending both risks a strict-server 400, which costs error budget -
    // bosch-probe.sh refresh empirically determines which shape a given app registration actually needs.
    if (clientSecret) form.client_secret = clientSecret
    else form.client_id = clientId

    Map r = authCall("/security/oauth/token", form)

    if (r.ok) {
        onTokenReceived(r.json)
        restartStreamAfterRefresh()
        return
    }

    String err = r.json?.error as String
    if (err in ["invalid_grant", "invalid_client"]) {
        if (err == "invalid_grant" && state.refreshTokenPrev && !state.triedPrevRefreshToken) {
            log.warn "Refresh failed with the current refresh token - trying the previous generation once"
            state.triedPrevRefreshToken = true
            state.refreshToken = state.refreshTokenPrev
            refreshAccessToken()
            return
        }
        log.error "Your Home Connect authorisation has expired or been revoked (${err}). Click Start Pairing to re-authorise."
        updateAttr("authStatus", "expired")
        closeStream()
        unschedule("refreshAccessToken")
        updateAttr("commStatus", "offline")
        return
    }

    // Network / 5xx / 429 - retry ladder, then give up rather than burn error budget against what may be a
    // permanent failure.
    Integer attempt = ((state.refreshRetryAttempt ?: 0) as Integer) + 1
    if (attempt > 3) {
        log.error "Token refresh failed after 3 retries (${r.json?.error_description ?: r.transportError ?: 'HTTP ' + r.status}). " +
                   "Marking authorisation as expired."
        state.refreshRetryAttempt = 0
        updateAttr("authStatus", "expired")
        closeStream()
        return
    }
    state.refreshRetryAttempt = attempt
    List<Integer> ladder = [300, 900, 3600]
    Integer delay = ladder[Math.min(attempt - 1, ladder.size() - 1)]
    log.warn "Token refresh failed (attempt ${attempt} of 3) - retrying in ${delay}s"
    runIn(delay, "refreshAccessToken", [overwrite: true])
}

void tokenWatchdog() {
    if (!state.accessToken || !state.tokenExpiresAt) return
    Long remaining = (state.tokenExpiresAt as Long) - now()
    if (remaining < (4 * 3600 * 1000L)) {
        logDebug "tokenWatchdog: token expires in < 4h - forcing refresh"
        refreshAccessToken()
    }

    Integer hours = (reconcileHours ?: "6") as Integer
    Long dueMs = hours * 3600000L
    if ((now() - ((state.lastReconcileMs ?: 0) as Long)) > dueMs) {
        logDebug "Periodic reconcile due (every ${hours}h)"
        reconcile()
    }
}

private void restartStreamAfterRefresh() {
    if (!streamEnabled) return
    closeStream()
    state.sseBuffer = ""
    // Small deliberate gap: Home Connect frees a monitoring channel on clean close, but reconnecting in the same
    // tick risks racing that teardown server-side and burning a request on a rejection.
    runIn(5, "connectStream")
}

// ---------------------------------------------------------------------------------------------------------------------
// Discovery. A driver has no dynamic device-picker UI, so appliance selection is a three-tier fallback (see
// selectAppliance()) rather than a dropdown. Constraint fetching is capped and drained one key per tick, because
// GET /settings is a thin list (no constraints) and the per-key constraint endpoint is the only source of
// min/max/stepsize/access - and because an undocumented key surfacing here is the entire point of hybrid discovery.
// ---------------------------------------------------------------------------------------------------------------------

void listAppliances() {
    Map r = apiCall("GET", "/homeappliances")
    if (!r.ok) {
        log.error "Could not list appliances: ${r.error ?: r.errorKey ?: 'HTTP ' + r.status}"
        return
    }
    List appliances = (r.data?.homeappliances ?: []) as List
    if (!appliances) {
        log.warn "No appliances found on this Home Connect account."
        return
    }
    log.info "Appliances on this Home Connect account:"
    appliances.each { a -> log.info "  ${a.haId}   ${a.name}   ${a.type}   connected=${a.connected}" }
}

void configure() {
    if (!requireAuthorized()) return
    runDiscovery()
}

private void runDiscovery() {
    Integer budget = (dailyRequestBudget ?: 800) as Integer
    Integer remaining = budget - currentRequestCount()
    if (remaining < 5) {
        log.error "Discovery refused - only ${remaining} API requests remain today (budget ${budget}). " +
                   "The counter resets at UTC midnight, or raise 'Daily API request cap' if you accept the risk."
        return
    }

    Map applianceResp = apiCall("GET", "/homeappliances")
    if (!applianceResp.ok) {
        log.error "Discovery failed listing appliances: ${applianceResp.error ?: 'HTTP ' + applianceResp.status}"
        return
    }
    List appliances = (applianceResp.data?.homeappliances ?: []) as List

    Map chosen = selectAppliance(appliances)
    if (!chosen) return   // selectAppliance() already logged why

    state.haId = chosen.haId
    updateAttr("haId", chosen.haId as String)
    updateAttr("applianceName", chosen.name as String)
    updateAttr("applianceBrand", chosen.brand as String)
    updateAttr("applianceModel", (chosen.vib ?: chosen.enumber) as String)
    updateAttr("applianceType", chosen.type as String)
    updateAttr("applianceConnected", (chosen.connected == true) ? "true" : "false")

    Map statusResp = apiCall("GET", "/homeappliances/${state.haId}/status")
    List statusKeys = []
    if (statusResp.ok) {
        (statusResp.data?.status ?: []).each { item -> statusKeys << item.key; applyItem(item as Map) }
    }

    Map settingsResp = apiCall("GET", "/homeappliances/${state.haId}/settings")
    List settingKeys = []
    if (settingsResp.ok) {
        (settingsResp.data?.settings ?: []).each { item -> settingKeys << item.key; applyItem(item as Map) }
    }

    state.discovered = [settings: settingKeys, status: statusKeys, at: now()]

    List allKeys = (settingKeys + statusKeys).unique()
    state.constraintQueue = allKeys.take(DISCOVERY_MAX_CONSTRAINTS)
    state.constraints = state.constraints ?: [:]
    state.constraintsFetched = 0

    if (allKeys.size() > DISCOVERY_MAX_CONSTRAINTS) {
        log.warn "Discovery found ${allKeys.size()} keys, only fetching constraints for the first ${DISCOVERY_MAX_CONSTRAINTS}"
    }

    discoverNextConstraint()
}

void discoverNextConstraint() {
    List queue = (state.constraintQueue ?: []) as List
    if (!queue) {
        finishDiscovery()
        return
    }

    String key = queue.remove(0)
    state.constraintQueue = queue

    Map r = apiCall("GET", "/homeappliances/${state.haId}/settings/${key}")
    if (r.errorKey == "LOCAL.Budget") {
        log.warn "Discovery constraint fetch stopped - daily API request budget reached with ${queue.size()} keys still queued"
        state.constraintQueue = []
        finishDiscovery()
        return
    }
    if (r.ok) {
        Map d = r.data as Map
        Map constraints = (d.constraints ?: [:]) as Map
        Map cached = state.constraints ?: [:]
        cached[key] = [
            type    : d.type,
            unit    : d.unit,
            min     : constraints.min,
            max     : constraints.max,
            step    : constraints.stepsize,
            access  : constraints.access,
            allowed : constraints.allowedvalues,
            cachedAt: now()
        ]
        state.constraints = cached
        applyItem(d)
    }
    else if (r.status == 409 || r.status == 404) {
        // A 404/409 here usually means "this is a status key with no settings-shaped constraint endpoint" -
        // not a driver error, so it is logged quietly rather than as a warning.
        logDebug "No constraints available for ${key} (${r.errorKey ?: r.status})"
    }

    state.constraintsFetched = ((state.constraintsFetched ?: 0) as Integer) + 1
    runInMillis(DISCOVERY_TICK_MS, "discoverNextConstraint")
}

private void finishDiscovery() {
    Map constraints = (state.constraints ?: [:]) as Map
    Map refrigConstraint = constraints[attrKey("setpointRefrigerator")] as Map
    Map freezerConstraint = constraints[attrKey("setpointFreezer")] as Map
    updateAttr("setpointRefrigeratorMin", refrigConstraint?.min)
    updateAttr("setpointRefrigeratorMax", refrigConstraint?.max)
    updateAttr("setpointFreezerMin", freezerConstraint?.min)
    updateAttr("setpointFreezerMax", freezerConstraint?.max)

    List discovered = ((state.discovered?.settings ?: []) + (state.discovered?.status ?: [])).unique()
    List unmapped = discovered.findAll { !KEY_MAP.containsKey(it) }

    state.configuredAt = now()
    log.info "Discovery complete: ${(state.discovered?.settings ?: []).size()} settings, " +
             "${(state.discovered?.status ?: []).size()} status keys, ${constraints.size()} constraint sets cached, " +
             "${state.constraintsFetched ?: 0} constraint requests used."
    if (unmapped) {
        log.info "Unmapped keys this driver has no attribute for (please report these):"
        unmapped.each { k -> log.info "  ${k}" }
    }

    if (streamEnabled) connectStream()
    else armFallbackPolling()
}

void refreshConstraints() {
    if (!state.haId) return
    Integer budget = (dailyRequestBudget ?: 800) as Integer
    if (currentRequestCount() >= budget) {
        log.warn "refreshConstraints skipped - daily API request budget (${budget}) reached"
        return
    }
    List keys = ((state.discovered?.settings ?: []) as List)
    state.constraintQueue = keys.take(DISCOVERY_MAX_CONSTRAINTS)
    state.constraintsFetched = 0
    discoverNextConstraint()
}

void dumpState() {
    log.info "===== Bosch driver state dump ====="
    log.info "haId: ${state.haId}, authStatus: ${device.currentValue('authStatus')}, streamStatus: ${device.currentValue('streamStatus')}"
    log.info "Discovered settings: ${state.discovered?.settings}"
    log.info "Discovered status: ${state.discovered?.status}"
    log.info "Constraints cached: ${(state.constraints ?: [:]).size()}"
    (state.constraints ?: [:]).each { k, v -> log.info "  ${k} = ${v}" }
    log.info "Unsupported keys: ${(state.unsupported ?: [:]).keySet()}"
    log.info "Requests today: ${currentRequestCount()} / budget ${dailyRequestBudget ?: 800}"
    log.info "===================================="
}

/** Three-tier appliance selection: an explicit haId preference wins; otherwise exactly one refrigeration appliance
 *  is adopted silently; otherwise the driver refuses to guess and logs what it found. */
private Map selectAppliance(List appliances) {
    if (haId) {
        Map match = appliances.find { it.haId == haId }
        if (!match) {
            log.error "Configured haId '${haId}' was not found on this account. Appliances found:"
            appliances.each { a -> log.error "  ${a.haId}   ${a.name}   ${a.type}" }
            return null
        }
        return match
    }

    List candidates = appliances.findAll { it.type in FRIDGE_TYPES }
    if (candidates.size() == 1) return candidates[0]

    if (candidates.size() > 1) {
        log.error "Found ${candidates.size()} refrigeration appliances on this account. Set the 'Appliance haId' " +
                   "preference to one of these and save:"
    }
    else {
        log.error "No refrigeration appliances found on this account. Appliances found:"
    }
    appliances.each { a -> log.error "  ${a.haId}   ${a.name}   ${a.type}   connected=${a.connected}" }
    return null
}

// ---------------------------------------------------------------------------------------------------------------------
// Read-side normalisation. applyItem() is called from discovery, reconcile() and the SSE dispatcher - the single
// place a Home Connect {key, value, unit?} item becomes a Hubitat attribute write.
// ---------------------------------------------------------------------------------------------------------------------

private void applyItem(Map item) {
    String key = item?.key
    if (!key) return

    if (key == KEY_TEMPERATURE_UNIT) {
        String unit = enumTail(item.value as String)
        updateAttr("temperatureUnit", unit == "Fahrenheit" ? "F" : "C")
        // A unit change rewrites every reported unit, min, max and stepsize - re-reading constraints is what keeps
        // the driver from rejecting every legal setpoint after the appliance switches units.
        runIn(5, "refreshConstraints")
        return
    }

    Map mapping = KEY_MAP[key]
    if (!mapping) {
        logDebug "applyItem: no mapping for ${key} = ${item.value} (unmapped key - see Configure output)"
        return
    }

    String attr = mapping.attr as String
    switch (mapping.kind) {
        case "door":
            String doorState = enumTail(item.value as String)
            String mapped
            if (doorState == "Open") mapped = "open"
            else if (doorState == "Closed" || doorState == "Locked") mapped = "closed"
            else {
                mapped = "unknown"
                log.warn "Unrecognised door state for ${key}: ${item.value}"
            }
            updateAttr(attr, mapped)
            if (key == primaryDoorKey() || key == KEY_DOOR_STATE) {
                updateAttr("contact", mapped == "open" ? "open" : "closed")
            }
            break

        case "onoff":
            updateAttr(attr, (item.value == true || item.value == "true") ? "on" : "off")
            break

        case "bool":
            updateAttr(attr, (item.value == true || item.value == "true") ? "true" : "false")
            break

        case "presence":
            String presence = enumTail(item.value as String)
            updateAttr(attr, presence)
            updateAttr("lastEvent", "${attr}: ${presence} @ ${nowTimestamp()}")
            break

        case "enum":
            updateAttr(attr, enumTail(item.value as String))
            break

        case "number":
            Map c = (state.constraints ?: [:])[key] as Map
            String unit = (item.unit ?: c?.unit) as String
            updateAttr(attr, item.value, unit)
            break

        case "string":
        default:
            updateAttr(attr, item.value as String)
    }
}

/** Takes the segment after the last '.' of an enum-style value. Resolves Home Connect's authoritative and legacy
 *  enum namespaces (e.g. Refrigeration.Common.EnumType.Door.States.Open vs the legacy BSH.Common.EnumType.DoorState.Open
 *  that still appears in Bosch's own event examples) with one helper instead of three separate string-matching blocks -
 *  it equally resolves EventPresentState.* and TemperatureUnit.* values. */
private String enumTail(String value) {
    if (!value) return value
    Integer i = value.lastIndexOf(".")
    return i >= 0 ? value.substring(i + 1) : value
}

private String primaryDoorKey() {
    String door = primaryDoor ?: "Refrigerator"
    return "Refrigeration.Common.Status.Door.${door}"
}

/** Reverse-looks-up a Home Connect key from a Hubitat attribute name via attrToKeyMap(), so write commands never
 *  duplicate the literal key strings already defined in KEY_MAP. */
private String attrKey(String attrName) {
    String key = attrToKeyMap()[attrName]
    if (!key) log.error "No Home Connect key mapped for attribute '${attrName}' - this is a driver bug"
    return key
}

private static Map attrToKeyMap() {
    if (!ATTR_TO_KEY_CACHE) {
        ATTR_TO_KEY_CACHE = KEY_MAP.collectEntries { k, v -> [(v.attr): k] }
    }
    return ATTR_TO_KEY_CACHE
}

// ---------------------------------------------------------------------------------------------------------------------
// Server-sent events. Opening the stream costs 1 API request; everything delivered over it afterwards - keep-alives
// included - is free, which is the entire reason this driver treats it as primary rather than as an optimisation.
// ---------------------------------------------------------------------------------------------------------------------

void connectStream() {
    if (!streamEnabled) {
        logDebug "connectStream() skipped - event stream disabled in preferences"
        return
    }
    if (!requireAuthorized() || !state.haId) return

    if (state.cooldownUntil && now() < (state.cooldownUntil as Long)) {
        logDebug "connectStream() deferred - in cooldown"
        runIn(60, "connectStream")
        return
    }

    resetStreamReconnectDayIfNeeded()
    Integer reconnectsToday = (state.reconnectsToday ?: 0) as Integer
    if (reconnectsToday >= MAX_RECONNECTS_PER_DAY) {
        log.error "Reached ${MAX_RECONNECTS_PER_DAY} stream reconnects today - disabling the event stream and " +
                   "falling back to polling for the rest of the day."
        updateAttr("streamStatus", "disabled")
        armFallbackPolling()
        return
    }

    Integer budget = (dailyRequestBudget ?: 800) as Integer
    if (currentRequestCount() >= budget) {
        log.warn "Cannot open event stream - daily API request budget (${budget}) reached. Falling back to polling."
        armFallbackPolling()
        return
    }

    closeStream()

    state.sseBuffer = ""
    state.lastStreamMs = now()
    updateAttr("streamStatus", "connecting")

    String url = "${API_BASE}/homeappliances/${state.haId}/events"
    incrementRequestCount()

    try {
        interfaces.eventStream.connect(url, [
            rawData        : true,
            ignoreSSLIssues: true,
            readTimeout    : 120,
            headers        : [
                "Authorization"  : "Bearer ${state.accessToken}",
                "Accept"         : "text/event-stream",
                "Accept-Language": (acceptLanguage ?: "en-GB")
            ]
        ])
    }
    catch (Exception e) {
        log.error "Failed to open the Home Connect event stream: ${e.class.simpleName} - ${e.message}"
        scheduleStreamReconnect()
    }
}

void disconnectStream() {
    closeStream()
    updateAttr("streamStatus", "disconnected")
}

private void closeStream() {
    try { interfaces.eventStream.close() } catch (ignored) { }
}

void parse(String line) {
    state.lastStreamMs = now()

    // Hubitat delivers ONE LINE PER CALL with the trailing newline stripped, and delivers the SSE blank-line
    // message delimiter as an EMPTY call. The empty calls are not noise - they are the only record separator
    // available, and discarding them makes every message unterminated. Confirmed against community reports of
    // Hubitat's eventStream client and against craigde/hubitat-homeconnect-v3's changelog, which is the source
    // of this lesson.
    String buf = (state.sseBuffer ?: "") + (line ?: "") + "\n"

    if (buf.length() > SSE_BUFFER_MAX) {
        log.warn "SSE buffer exceeded ${SSE_BUFFER_MAX} bytes without a message delimiter - discarding and resynchronising."
        state.sseBuffer = ""
        return
    }

    Integer i
    while ((i = buf.indexOf("\n\n")) >= 0) {
        String message = buf.substring(0, i)
        buf = buf.substring(i + 2)
        handleSseMessage(message)
    }
    state.sseBuffer = buf
}

/** Parses one reassembled SSE message (event/id/data fields) and dispatches on its event type. */
private void handleSseMessage(String message) {
    if (!message?.trim()) return

    String eventType = null
    List dataLines = []

    message.split("\n").each { rawLine ->
        // Keep-alives arrive as a bare ':' comment line, not "event: KEEP-ALIVE" - a naive event:-only parser
        // would report a dead stream every 55 seconds because it never sees anything on the "event" field.
        if (rawLine.startsWith(":")) return
        Integer colon = rawLine.indexOf(":")
        if (colon < 0) return
        String field = rawLine.substring(0, colon)
        String value = rawLine.substring(colon + 1)
        if (value.startsWith(" ")) value = value.substring(1)

        if (field == "event") eventType = value
        else if (field == "data") dataLines << value
    }

    if (dataLines.isEmpty() && eventType == null) {
        // Pure ':' comment-only message, i.e. a keep-alive - liveness already recorded via lastStreamMs.
        updateAttr("lastStreamMessage", nowTimestamp())
        return
    }

    String dataJoined = dataLines.join("\n")
    updateAttr("lastStreamMessage", nowTimestamp())

    switch (eventType) {
        case "KEEP-ALIVE":
            break
        case "STATUS":
        case "NOTIFY":
        case "EVENT":
            Map data = parseJsonSafely(dataJoined)
            (data?.items ?: []).each { item -> applyItem(item as Map) }
            break
        case "CONNECTED":
            updateAttr("applianceConnected", "true")
            // A fresh connection to the appliance necessarily missed whatever changed while it was gone - resync.
            runIn(10, "reconcileIfDue", [data: [minMinutes: 15, reason: "stream CONNECTED"]])
            break
        case "DISCONNECTED":
            updateAttr("applianceConnected", "false")
            // Deliberately NOT touching commStatus here - the fridge losing WiFi is not the hub losing the cloud.
            break
        default:
            if (eventType) log.warn "Unrecognised Home Connect stream event type: ${eventType}"
    }
}

private Map parseJsonSafely(String json) {
    if (!json) return [:]
    try { return new JsonSlurper().parseText(json) as Map }
    catch (Exception e) {
        log.warn "Could not parse SSE data as JSON: ${e.message}"
        return [:]
    }
}

/**
 * Hubitat can report the stream as STOP/ERROR while parse() is, in fact, still being called - a known platform
 * quirk documented by craigde/hubitat-homeconnect-v3. Matched with startsWith/contains, never ==, because the
 * status string can carry an appended diagnostic message (e.g. "STOP: Too many follow-up requests").
 */
void eventStreamStatus(String message) {
    logDebug "eventStreamStatus: ${message}"

    if (message?.contains("Too many follow-up requests") || message?.contains("ProtocolException")) {
        log.warn "Home Connect stream reported a rate signal (${message}) - backing off and refreshing the token first."
        state.streamRetries = Math.max((state.streamRetries ?: 0) as Integer, 2)   // force at least the 240s tier
        refreshAccessToken()
        return
    }

    if (message?.startsWith("START")) {
        updateAttr("streamStatus", "connected")
        state.streamRetries = 0
        state.lastStreamMs = now()
        state.processingDisconnect = false
        updateCommStatus()
        runIn(10, "reconcileIfDue", [data: [minMinutes: 15, reason: "stream START"]])
        return
    }

    if (message?.startsWith("STOP") || message?.startsWith("ERROR")) {
        if (state.processingDisconnect) return
        state.processingDisconnect = true
        updateAttr("streamStatus", "disconnected")
        updateCommStatus()
        scheduleStreamReconnect()
    }
}

private void resetStreamReconnectDayIfNeeded() {
    String today = utcDateString()
    if (state.streamReconnectDay != today) {
        state.streamReconnectDay = today
        state.reconnectsToday = 0
    }
}

private void scheduleStreamReconnect() {
    resetStreamReconnectDayIfNeeded()
    Integer retries = ((state.streamRetries ?: 0) as Integer) + 1
    state.streamRetries = retries
    state.reconnectsToday = ((state.reconnectsToday ?: 0) as Integer) + 1

    List<Integer> ladder = [60, 120, 240, 300]
    Integer delay = ladder[Math.min(retries - 1, ladder.size() - 1)]
    logDebug "Scheduling stream reconnect attempt ${retries} in ${delay}s"
    runIn(delay, "connectStream", [overwrite: true])
}

void streamWatchdog() {
    if (!streamEnabled || device.currentValue("authStatus") != "authorized") return
    if (state.cooldownUntil && now() < (state.cooldownUntil as Long)) return

    // Hubitat can fire a reconnect while the stream is, in fact, still alive. If parse() has kept firing since the
    // reconnect was scheduled, trust that evidence over the platform's own status callback - handled in exactly
    // one place.
    if (state.processingDisconnect && ((now() - ((state.lastStreamMs ?: 0) as Long)) < STREAM_STALE_MS)) {
        unschedule("connectStream")
        state.processingDisconnect = false
        updateAttr("streamStatus", "connected")
        return
    }

    Long lastMs = (state.lastStreamMs ?: 0) as Long
    if (device.currentValue("streamStatus") == "connected" && (now() - lastMs) > STREAM_STALE_MS) {
        log.warn "No stream activity for ${((now() - lastMs) / 1000) as Integer}s - reconnecting."
        closeStream()
        state.sseBuffer = ""
        scheduleStreamReconnect()
    }
}

private Boolean streamStatusIsHealthy() {
    return device.currentValue("streamStatus") == "connected"
}

// ---------------------------------------------------------------------------------------------------------------------
// Write path. putSetting() is the single funnel every set* command goes through. Every precondition below is
// checked locally against cached state and costs zero HTTP requests - the whole point, since a rejected write is
// itself unaffordable against a 1000/day quota.
// ---------------------------------------------------------------------------------------------------------------------

private void putSetting(String key, def value) {
    if (!key) return
    if (!requireAuthorized()) return

    if (state.cooldownUntil && now() < (state.cooldownUntil as Long)) {
        Long secs = (((state.cooldownUntil as Long) - now()) / 1000) as Long
        log.warn "Write to ${key} refused - in cooldown for ${secs}s more (too many recent API errors)"
        return
    }

    Integer budget = (dailyRequestBudget ?: 800) as Integer
    if (currentRequestCount() >= budget) {
        log.warn "Write to ${key} refused - daily API request budget (${budget}) reached"
        return
    }

    Map unsupported = (state.unsupported ?: [:]) as Map
    if (unsupported[key]) {
        log.warn "This appliance does not support ${key} (Home Connect returned ${unsupported[key].error} on " +
                  "${new Date(unsupported[key].at as Long)}). Click Configure if the appliance has since changed."
        return
    }

    List discoveredSettings = (state.discovered?.settings ?: []) as List
    if (discoveredSettings && !(key in discoveredSettings)) {
        log.warn "This appliance did not report ${key} during discovery - refusing to write it. Click Configure to " +
                  "re-check, or use setSetting() if you are sure the key is correct."
        return
    }

    Map constraint = (state.constraints ?: [:])[key] as Map
    if (constraint?.access && !(constraint.access as String).toLowerCase().contains("write")) {
        log.warn "${key} is read-only on this appliance (access=${constraint.access})"
        return
    }

    def validated = value
    if (constraint) {
        validated = validateSettingValue(key, value, constraint)
        if (validated == null) return
    }

    // Refuse only if remote control is EXPLICITLY off. If the appliance never reported this key ("unknown"),
    // proceed - blocking on a concept the appliance doesn't have would brick every write on a fridge without it.
    if (device.currentValue("remoteControlActive") == "false") {
        log.warn "Write to ${key} refused - Remote Control is not active on the appliance. Enable it on the appliance's own control panel."
        return
    }

    Map pending = (state.pendingWrites ?: [:]) as Map
    pending[key] = validated
    state.pendingWrites = pending

    // 2s batching window: a dashboard slider or a rule that sets several settings at once collapses into one PUT.
    runIn(2, "flushWrites", [overwrite: true])
}

/** Range/step/enum validation against the cached constraints for one key. Returns the coerced value, or null
 *  (having warned why) on rejection. */
private def validateSettingValue(String key, def value, Map constraint) {
    String type = constraint.type as String

    if (type == "Boolean") {
        return (value == true || value == "true" || value == "on")
    }

    if (type == "Double" || type == "Int") {
        BigDecimal v
        try { v = new BigDecimal(value.toString()) }
        catch (Exception e) {
            log.warn "Rejected: ${key} value '${value}' is not a number"
            return null
        }
        if (constraint.min != null && v < (constraint.min as BigDecimal)) {
            log.warn "Rejected: ${key} value ${v} is below the minimum ${constraint.min}"
            return null
        }
        if (constraint.max != null && v > (constraint.max as BigDecimal)) {
            log.warn "Rejected: ${key} value ${v} exceeds the maximum ${constraint.max}"
            return null
        }
        if (constraint.step) {
            BigDecimal step = constraint.step as BigDecimal
            BigDecimal min = (constraint.min ?: 0) as BigDecimal
            BigDecimal offset = (v - min).remainder(step)
            if (offset != 0G) {
                log.warn "Rejected: ${key} value ${v} does not match the appliance's step size of ${step} (minimum ${min})"
                return null
            }
        }
        return (type == "Int") ? v.intValue() : v
    }

    if (constraint.allowed) {
        List allowed = constraint.allowed as List
        if (!(value in allowed)) {
            log.warn "Rejected: ${key} value '${value}' is not one of the allowed values: ${allowed}"
            return null
        }
    }

    return value
}

void flushWrites() {
    Map pending = (state.pendingWrites ?: [:]) as Map
    if (!pending) return
    state.pendingWrites = [:]

    if (pending.size() == 1) {
        Map.Entry e = pending.entrySet().first()
        putSettingSingle(e.key as String, e.value)
    }
    else {
        putSettingBatch(pending)
    }
}

private void putSettingSingle(String key, def value) {
    Map body = [data: [key: key, value: value]]
    Map r = apiCall("PUT", "/homeappliances/${state.haId}/settings/${key}", body)
    handleWriteResponse([(key): value], r)
}

private void putSettingBatch(Map keyValues) {
    // Single writes keep the per-key endpoint because the batch endpoint's partial-failure semantics are
    // unverified; batching is used only when 2+ writes land in the same 2s window.
    List data = keyValues.collect { k, v -> [key: k, value: v] }
    Map body = [data: data]
    Map r = apiCall("PUT", "/homeappliances/${state.haId}/settings", body)
    handleWriteResponse(keyValues, r)
}

private void handleWriteResponse(Map keyValues, Map r) {
    if (r.ok) {
        // Optimistic update, no read-back: the NOTIFY arrives free over the stream, and a read-back would be a
        // wasted request against the 1000/day quota.
        keyValues.each { key, value ->
            if (KEY_MAP[key]) applyItem([key: key, value: value])
        }
        state.remove("writeRetried")
        if (confirmWrites || !streamStatusIsHealthy()) {
            runIn(30, "confirmWrite", [data: [keys: keyValues.keySet() as List]])
        }
        return
    }

    if (r.errorKey == "BSH.Common.Error.LockedByLocalControl") {
        // Transient: someone is at the appliance's own control panel. One retry, never a loop - a user standing
        // there for two minutes would otherwise generate a dozen 409s and trip the API error budget.
        if (!state.writeRetried) {
            state.writeRetried = true
            log.warn "Write refused - the appliance is being operated at its own control panel. Retrying once in 10s."
            state.pendingWrites = keyValues
            runIn(10, "flushWrites")
        }
        else {
            state.remove("writeRetried")
            log.warn "Write refused - the appliance is being operated at its own control panel. Try again in a moment."
        }
        return
    }

    if (r.errorKey == "BSH.Common.Error.RemoteControlNotActive") {
        updateAttr("remoteControlActive", "false")
        log.warn "Write refused - enable Remote Control on the appliance."
        return
    }

    if (r.errorKey == "SDK.Error.HomeAppliance.Connection.Initialization.Failed") {
        updateAttr("applianceConnected", "false")
        log.warn "Write refused - the appliance appears to be offline."
        return
    }

    if (r.errorKey?.startsWith("SDK.Error.Unsupported") || r.errorKey?.startsWith("SDK.Error.InvalidSetting") ||
        r.errorKey == "SDK.Error.InvalidOptionValue") {
        // Permanent: remember it and refuse all future writes to this key with zero HTTP.
        Map unsupported = (state.unsupported ?: [:]) as Map
        keyValues.each { key, value -> unsupported[key] = [error: r.errorKey, at: now()] }
        state.unsupported = unsupported
        updateAttr("unsupportedKeyCount", unsupported.size())
        log.warn "Home Connect rejected ${keyValues.keySet()} as unsupported (${r.errorKey}) - remembering this and refusing future writes locally."
        return
    }

    if (r.status == 401) {
        log.warn "Write rejected (401) - refreshing the access token and retrying once."
        refreshAccessToken()
        state.pendingWrites = keyValues
        runIn(3, "flushWrites")
        return
    }

    if (r.status == 429) {
        log.warn "Write rate-limited (429) - re-queuing."
        state.pendingWrites = keyValues
        runIn(60, "flushWrites")
        return
    }

    log.error "Write to ${keyValues.keySet()} failed: ${r.error ?: r.errorKey ?: 'HTTP ' + r.status}"
}

void confirmWrite(Map data) {
    (data?.keys ?: []).each { key ->
        Map r = apiCall("GET", "/homeappliances/${state.haId}/settings/${key}")
        if (r.ok) applyItem(r.data as Map)
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Device commands. Every one of these resolves an attribute name to a Home Connect key via attrKey() and hands off
// to putSetting() - no command talks to the network directly.
// ---------------------------------------------------------------------------------------------------------------------

void setFridgeSetpoint(temperature)  { putSetting(attrKey("setpointRefrigerator"), temperature) }
void setFreezerSetpoint(temperature) { putSetting(attrKey("setpointFreezer"), temperature) }

void setCompartmentSetpoint(compartment, temperature) {
    String key = attrKey("setpoint${compartment}")
    if (!key) { log.warn "Unknown compartment '${compartment}'"; return }
    putSetting(key, temperature)
}

void setSuperModeRefrigerator(onOff) { putSetting(attrKey("superModeRefrigerator"), onOff == "on") }
void setSuperModeFreezer(onOff)      { putSetting(attrKey("superModeFreezer"), onOff == "on") }
void setEcoMode(onOff)               { putSetting(attrKey("ecoMode"), onOff == "on") }
void setSabbathMode(onOff)           { putSetting(attrKey("sabbathMode"), onOff == "on") }
void setVacationMode(onOff)          { putSetting(attrKey("vacationMode"), onOff == "on") }
void setFreshMode(onOff)             { putSetting(attrKey("freshMode"), onOff == "on") }
void setDispenser(onOff)             { putSetting(attrKey("dispenserEnabled"), onOff == "on") }
void setChildLock(onOff)             { putSetting(attrKey("childLock"), onOff == "on") }

void setInternalLight(onOff) { putSetting(attrKey("internalLightPower"), onOff == "on") }
void setExternalLight(onOff) { putSetting(attrKey("externalLightPower"), onOff == "on") }

void setInternalLightBrightness(level) {
    BigDecimal v = validateRange(level, 0, 100, "internal light brightness")
    if (v == null) return
    putSetting(attrKey("internalLightBrightness"), v)
}

void setExternalLightBrightness(level) {
    BigDecimal v = validateRange(level, 0, 100, "external light brightness")
    if (v == null) return
    putSetting(attrKey("externalLightBrightness"), v)
}

void setTemperatureUnit(unit) {
    putSetting(attrKey("temperatureUnit"), "BSH.Common.EnumType.TemperatureUnit.${unit}")
}

void setDoorAssistant(compartment, onOff) {
    String key = attrKey("doorAssistant${compartment}")
    if (!key) { log.warn "Unknown compartment '${compartment}'"; return }
    putSetting(key, onOff == "on")
}

void setDoorAssistantForce(compartment, force) {
    String key = attrKey("doorAssistantForce${compartment}")
    if (!key) { log.warn "Unknown compartment '${compartment}'"; return }
    putSetting(key, "Refrigeration.Common.EnumType.Door.AssistantForce.${force}")
}

void setDoorAssistantTrigger(compartment, trigger) {
    String key = attrKey("doorAssistantTrigger${compartment}")
    if (!key) { log.warn "Unknown compartment '${compartment}'"; return }
    putSetting(key, "Refrigeration.Common.EnumType.Door.AssistantTrigger.${trigger}")
}

void setDoorAssistantTimeout(compartment, seconds) {
    String key = attrKey("doorAssistantTimeout${compartment}")
    if (!key) { log.warn "Unknown compartment '${compartment}'"; return }
    putSetting(key, seconds)
}

void setSetting(key, value) {
    // Escape hatch: discovery will find keys on the real appliance that no dedicated command above covers. Best-
    // effort coercion so typed keys (e.g. BSH.Common.Setting.ChildLock's Boolean) still work from a raw string.
    def coerced = value
    if (value == "true") coerced = true
    else if (value == "false") coerced = false
    else if (value?.toString()?.isNumber()) coerced = new BigDecimal(value.toString())
    putSetting(key as String, coerced)
}

// ---------------------------------------------------------------------------------------------------------------------
// Transport. apiCall() is the single point of contact with /api/* - it never throws and never returns null, only
// [ok:, status:, data:, errorKey:, error:]. authCall() is kept separate for /security/oauth/* rather than unified
// into apiCall(), because those two endpoint families use genuinely incompatible response envelopes - /api/* wraps
// everything in {"data":...}/{"error":{"key":,"description":}}, while OAuth uses the RFC 6749 shape
// {"error": "invalid_grant", "error_description": "..."} with error as a bare string, not a nested object. Trying
// to make one function understand both shapes was the fastest way to a bug.
// ---------------------------------------------------------------------------------------------------------------------

private Map apiCall(String method, String path, Map body = null) {
    if (state.cooldownUntil && now() < (state.cooldownUntil as Long)) {
        Long secs = (((state.cooldownUntil as Long) - now()) / 1000) as Long
        logDebug "apiCall(${method} ${path}) refused - in cooldown for ${secs}s more"
        return [ok: false, status: null, data: null, errorKey: "LOCAL.Cooldown", error: "in cooldown"]
    }
    Integer budget = (dailyRequestBudget ?: 800) as Integer
    if (currentRequestCount() >= budget) {
        log.warn "Daily API request budget (${budget}) reached - refusing ${method} ${path} until the counter resets"
        return [ok: false, status: null, data: null, errorKey: "LOCAL.Budget", error: "budget exhausted"]
    }

    incrementRequestCount()

    Map params = [
        uri    : API_BASE + path,
        timeout: ((httpTimeout ?: 15) as Integer),
        headers: [
            "Accept"          : "application/vnd.bsh.sdk.v1+json",
            "Accept-Language" : (acceptLanguage ?: "en-GB"),
            "Authorization"   : "Bearer ${state.accessToken}"
        ],
        // Parses the RESPONSE as JSON regardless of the vendor Accept header above - the vendor type has no
        // registered response parser on Hubitat's HTTPBuilder-derived stack.
        contentType: "application/json"
    ]

    String bodyString = null
    if (body != null) {
        bodyString = JsonOutput.toJson(body)
        // The vendor content type has no registered REQUEST encoder either ("No encoder found for request content
        // type"). Pre-serialising to a String and setting requestContentType bypasses the encoder lookup entirely.
        params.requestContentType = "application/vnd.bsh.sdk.v1+json"
        params.body = bodyString
    }

    Map result = [ok: false, status: null, data: null, errorKey: null, error: null]

    Closure handler = { resp ->
        result.status = resp?.status as Integer
        def payload = resp?.data
        if (payload instanceof Map) {
            if (payload?.error) {
                result.errorKey = payload.error?.key
                result.error    = payload.error?.description ?: payload.error?.developerMessage
            }
            else {
                result.data = payload?.data
                result.ok   = (result.status != null && result.status >= 200 && result.status < 300)
            }
        }
        else {
            // 204 No Content, or a body Hubitat did not parse as JSON.
            result.ok = (result.status != null && result.status >= 200 && result.status < 300)
        }
    }

    try {
        switch (method) {
            case "GET": httpGet(params, handler);  break
            case "PUT": httpPut(params, handler);  break
            default:
                log.error "apiCall: unsupported method ${method} - this is a driver bug"
                return result
        }
    }
    catch (java.net.SocketTimeoutException e) {
        result.error = "Timed out after ${httpTimeout ?: 15}s waiting for Home Connect"
        recordApiError()
        return result
    }
    catch (java.net.UnknownHostException e) {
        result.error = "Cannot resolve api.home-connect.com - check the hub's internet connection"
        recordApiError()
        return result
    }
    catch (java.net.ConnectException e) {
        result.error = "Cannot connect to Home Connect - check the hub's internet connection"
        recordApiError()
        return result
    }
    catch (groovyx.net.http.HttpResponseException e) {
        result.status = e.statusCode as Integer
        try {
            def errBody = e.response?.data
            if (errBody?.error) {
                result.errorKey = errBody.error?.key
                result.error    = errBody.error?.description ?: errBody.error?.developerMessage
            }
        }
        catch (ignored) { }
        logHttpError(result.status as Integer, method, path)
        recordApiError()
        return result
    }
    catch (Exception e) {
        // Backstop. Nothing from the network layer may escape into device logic or kill the hub thread.
        result.error = "Unexpected error talking to Home Connect: ${e.class.simpleName} - ${e.message}"
        recordApiError()
        return result
    }

    if (result.ok) {
        recordSuccess()
    }
    else if (result.status && result.status >= 400) {
        logHttpError(result.status as Integer, method, path)
        recordApiError()
    }

    return result
}

/** POSTs to a /security/oauth/* endpoint. Form-urlencoded, OAuth-standard error shape - see the section banner. */
private Map authCall(String path, Map form) {
    if (state.cooldownUntil && now() < (state.cooldownUntil as Long)) {
        logDebug "authCall(${path}) refused - in cooldown"
        return [ok: false, status: null, json: null, transportError: "in cooldown"]
    }
    Integer budget = (dailyRequestBudget ?: 800) as Integer
    if (currentRequestCount() >= budget) {
        log.warn "authCall(${path}) refused - daily API request budget (${budget}) reached"
        return [ok: false, status: null, json: null, transportError: "budget exhausted"]
    }

    incrementRequestCount()

    String formBody = form.collect { k, v ->
        "${java.net.URLEncoder.encode(k.toString(), 'UTF-8')}=${java.net.URLEncoder.encode(v.toString(), 'UTF-8')}"
    }.join("&")

    Map params = [
        uri               : AUTH_BASE + path,
        timeout           : ((httpTimeout ?: 15) as Integer),
        requestContentType: "application/x-www-form-urlencoded",
        contentType       : "application/json",
        body              : formBody
    ]

    Map result = [ok: false, status: null, json: null, transportError: null]

    try {
        httpPost(params) { resp ->
            result.status = resp?.status as Integer
            result.json = (resp?.data instanceof Map) ? resp.data : null
            result.ok = (result.status != null && result.status >= 200 && result.status < 300 && !result.json?.error)
        }
    }
    catch (java.net.SocketTimeoutException e) {
        result.transportError = "Timed out after ${httpTimeout ?: 15}s waiting for the Home Connect auth server"
        recordApiError()
        return result
    }
    catch (groovyx.net.http.HttpResponseException e) {
        result.status = e.statusCode as Integer
        try { result.json = (e.response?.data instanceof Map) ? e.response.data : null } catch (ignored) { }
        recordApiError()
        return result
    }
    catch (Exception e) {
        result.transportError = "Unexpected error talking to the Home Connect auth server: ${e.class.simpleName} - ${e.message}"
        recordApiError()
        return result
    }

    if (!result.ok) recordApiError()
    return result
}

/** One diagnosis per HTTP status code - the number alone rarely tells you what to actually do about it. */
private void logHttpError(Integer status, String method = null, String path = null) {
    String ctx = (method && path) ? " (${method} ${path})" : ""
    switch (status) {
        case 400:
            log.error "HTTP 400 from Home Connect${ctx} - malformed request, or the body's key does not match the path."
            break
        case 401:
            log.error "HTTP 401 from Home Connect${ctx} - the access token is invalid, expired, or revoked."
            break
        case 403:
            log.error "HTTP 403 from Home Connect${ctx} - insufficient scope. Check that your Device Flow " +
                       "application was granted the Settings and Control scopes, not just Monitor."
            break
        case 404:
            log.error "HTTP 404 from Home Connect${ctx} - the haId is wrong, or the appliance has been removed " +
                       "from the Home Connect account (depaired)."
            break
        case 408:
            log.error "HTTP 408 from Home Connect${ctx} - request timed out server-side."
            break
        case 409:
            log.error "HTTP 409 from Home Connect${ctx} - a precondition failed (appliance offline, local control " +
                       "active, remote control not enabled, or the value/key is not supported). See the log line " +
                       "above for the specific reason."
            break
        case 415:
            log.error "HTTP 415 from Home Connect${ctx} - Home Connect rejected the request Content-Type. The " +
                       "driver sends a pre-serialised body specifically to avoid this - if you see this, please " +
                       "report it, something in Hubitat's HTTP layer has changed."
            break
        case 429:
            log.error "HTTP 429 from Home Connect${ctx} - rate limited."
            break
        case 500:
        case 503:
            log.error "HTTP ${status} from Home Connect${ctx} - problem on Home Connect's side, not this driver."
            break
        default:
            log.error "HTTP ${status} from Home Connect${ctx}"
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Failure tracking, request budget and generic helpers.
// ---------------------------------------------------------------------------------------------------------------------

private void recordSuccess() {
    if ((state.commFailures ?: 0) > 0) {
        log.info "Home Connect is responding again"
    }
    state.commFailures = 0
    state.backoff = 1
    updateCommStatus()
}

private void recordFailure(String reason) {
    Integer failures = ((state.commFailures ?: 0) as Integer) + 1
    state.commFailures = failures
    Integer threshold = (failureThreshold ?: 3) as Integer

    if (failures == threshold) {
        // Logged once at the transition, not on every subsequent failure, so a prolonged cloud outage does not
        // fill the log.
        log.error "Home Connect marked OFFLINE after ${failures} consecutive failures (${reason})"
    }
    else if (failures < threshold) {
        log.warn "Home Connect call failed (${reason}) - failure ${failures} of ${threshold}"
    }
    else {
        logDebug "Home Connect call failed (${reason}) - still offline after ${failures} failures"
    }

    if (failures >= threshold) {
        // 1x, 2x, 4x, 8x the base interval, then hold.
        state.backoff = Math.min(((state.backoff ?: 1) as Integer) * 2, 8)
    }
    updateCommStatus()
}

/**
 * Tracks API errors in a 10-minute sliding window and pre-emptively pauses all requests before Home Connect's own
 * "10 error-producing requests in 10 minutes -> blocked for 10 minutes" rule kicks in. The threshold is 6, not 10,
 * deliberately: the goal is to stay under Bosch's limit, not discover exactly where it is.
 */
private void recordApiError() {
    Long cutoff = now() - 600000L
    List timestamps = ((state.errorTimestamps ?: []) as List).findAll { (it as Long) > cutoff }
    timestamps << now()
    state.errorTimestamps = timestamps

    Boolean alreadyInCooldown = state.cooldownUntil && now() < (state.cooldownUntil as Long)
    if (timestamps.size() >= ERROR_BUDGET_THRESHOLD && !alreadyInCooldown) {
        state.cooldownUntil = now() + 600000L
        updateAttr("streamStatus", "cooldown")
        log.error "${timestamps.size()} API errors in the last 10 minutes. Home Connect blocks a client after 10, " +
                   "for 10 minutes. Pausing all requests until ${new Date(state.cooldownUntil as Long).format('HH:mm:ss', location?.timeZone)} to avoid that."
    }
    recordFailure("API error")
}

private void updateCommStatus() {
    Boolean authorized = device.currentValue("authStatus") == "authorized"
    Boolean inCooldown = state.cooldownUntil && now() < (state.cooldownUntil as Long)
    Boolean tooManyFailures = ((state.commFailures ?: 0) as Integer) >= ((failureThreshold ?: 3) as Integer)

    String status
    if (!authorized || inCooldown || tooManyFailures) {
        status = "offline"
    }
    else if (streamStatusIsHealthy() || ((state.commFailures ?: 0) as Integer) == 0) {
        status = "online"
    }
    else {
        status = "offline"
    }
    updateAttr("commStatus", status)
}

private String utcDateString() {
    return new Date().format("yyyy-MM-dd", TimeZone.getTimeZone("UTC"))
}

private Integer currentRequestCount() {
    String today = utcDateString()
    if (state.requestDay != today) {
        state.requestDay = today
        state.requestCount = 0
        updateAttr("apiRequestsToday", 0)
    }
    return (state.requestCount ?: 0) as Integer
}

private void incrementRequestCount() {
    Integer count = currentRequestCount() + 1
    state.requestCount = count
    updateAttr("apiRequestsToday", count)
}

/**
 * Emits an event only when the value has actually changed. Every attribute update in this driver goes through
 * here, so an idle poll cycle (or a keep-alive) produces zero events and zero dashboard re-renders.
 */
private void updateAttr(String name, def value, String unit = null) {
    def current = device.currentValue(name)
    String newValue = value?.toString()
    String oldValue = current?.toString()

    // Numeric attributes come back from currentValue() as BigDecimal, so "0" and "0.0" describe the same state.
    if (oldValue != null && newValue != null && oldValue.isNumber() && newValue.isNumber()) {
        if ((oldValue as BigDecimal).compareTo(newValue as BigDecimal) == 0) return
    }
    else if (oldValue == newValue) {
        return
    }

    Map evt = [name: name, value: value, descriptionText: "${device.displayName} ${name} is ${newValue}"]
    if (unit) evt.unit = unit

    sendEvent(evt)
    logDebug "${name}: ${oldValue} -> ${newValue}"
}

/** Coerces a command argument to a BigDecimal and range-checks it. Returns null - having warned why - if unusable. */
private BigDecimal validateRange(def value, BigDecimal min, BigDecimal max, String label) {
    if (value == null) {
        log.warn "Rejected: ${label} was not supplied"
        return null
    }
    String s = value.toString().trim()
    if (!s.isNumber()) {
        log.warn "Rejected: ${label} '${s}' is not a number"
        return null
    }
    BigDecimal v = s as BigDecimal
    if (v < min || v > max) {
        log.warn "Rejected: ${label} ${v} is outside the valid range ${min}-${max}"
        return null
    }
    return v
}

private String nowTimestamp() {
    return new Date().format("yyyy-MM-dd HH:mm:ss", location?.timeZone)
}

private void logDebug(String msg) {
    if (isDebug) log.debug msg
}

/***********************************************************************************************************************
* Home Connect API reference (source: https://api-docs.home-connect.com, https://apiclient.home-connect.com/hcsdk.yaml)
*
* Auth (form-urlencoded, https://api.home-connect.com):
*   GET  /security/oauth/authorize                (Authorization Code grant - not used by this driver)
*   POST /security/oauth/device_authorization      client_id, scope -> device_code, user_code, verification_uri(_complete), expires_in, interval
*   POST /security/oauth/token                     grant_type=device_code|refresh_token|authorization_code, ...
*   POST /security/oauth/revoke
*
* API (https://api.home-connect.com/api), Authorization: Bearer, Accept: application/vnd.bsh.sdk.v1+json:
*   GET  /homeappliances                                        -> {data:{homeappliances:[{haId,name,brand,type,vib,enumber,connected}]}}
*   GET  /homeappliances/{haId}/status                          -> {data:{status:[{key,value,unit?}]}}
*   GET  /homeappliances/{haId}/status/{key}                    -> {data:{key,value,unit?,type?}}
*   GET  /homeappliances/{haId}/settings                        -> {data:{settings:[{key,value,name?,displayvalue?}]}}  (THIN - no constraints)
*   GET  /homeappliances/{haId}/settings/{key}                  -> {data:{key,value,type,unit?,constraints:{min,max,stepsize,access,allowedvalues,default}}}
*   PUT  /homeappliances/{haId}/settings/{key}   {data:{key,value}}        -> 204
*   PUT  /homeappliances/{haId}/settings         {data:[{key,value},...]}  -> 204   (batch)
*   GET  /homeappliances/{haId}/events           Accept: text/event-stream (SSE) or vendor JSON (one-shot)
*   GET  /homeappliances/events                  all-appliances SSE; adds PAIRED/DEPAIRED
*
* Error envelope: {"error":{"key":"SDK.Error.UnsupportedSetting","description":"..."}} - never both data and error.
*
* SSE wire format (one blank-line-delimited message per event; Hubitat delivers it one LINE per parse() call):
*   event: NOTIFY
*   data: {"items":[{"key":"...","value":...,"unit":"°C","timestamp":...,"level":"hint","handling":"none"}]}
*   id: <haId>
*   (blank line terminates the message; keep-alives are a bare ':' comment line, not "event: KEEP-ALIVE")
*
* Rate limits (per client_id + Home Connect account): 1000 req/day, 50 req/min, 10 req/s avg (20 burst),
* 10 token refreshes/min (100/day), 10 error-producing requests per 10 min -> blocked 10 min. Opening an SSE
* stream costs 1 request; messages and keep-alives delivered over it are free. Max 10 monitoring channels.
*
* Credits: SSE line-reassembly, the STOP/ERROR-while-still-alive quirk, and the "Too many follow-up requests" rate
* signal are lessons documented by craigde/hubitat-homeconnect-v3 (https://github.com/craigde/hubitat-homeconnect-v3).
***********************************************************************************************************************/

