/*
 * Off-hub regression tests for both Bosch drivers. Runs the real driver source against a mock hub: a fake clock,
 * scheduler, HTTP layer and event stream. No network, no hub.
 *
 *   groovy driver-test.groovy [directory holding the drivers] [one driver file]
 */
import groovy.json.JsonSlurper
import org.codehaus.groovy.control.CompilerConfiguration

final File DIR = new File(args ? args[0] : '.')

class HubLog { List lines = []; void info(m) { lines << "I $m" }; void warn(m) { lines << "W $m" }; void error(m) { lines << "E $m" }; void debug(m) { lines << "D $m" } }
class HubDevice {
    String displayName = 'Test'; Map attrs = [:]; List events = []
    def currentValue(String n) { attrs[n] }
    void updateSetting(String n, Map v) { }
}
class HubStream {
    def hub; boolean open = false; int connects = 0; List opts = []
    // The real client reports a STOP for our own close() a few ms later, after the replacement is already opening.
    void close() { if (open) { open = false; hub.after(9) { hub.status('STOP') } } }
    void connect(String url, Map o) {
        opts << o; connects++
        if (hub.streamFails) { hub.after(20) { hub.status('ERROR: refused') }; return }
        hub.after(55) { open = true; hub.status('START') }
    }
}

abstract class MockHub extends Script {
    long clock = 1798500000000L
    Map state = [:]; HubLog log = new HubLog(); HubDevice device = new HubDevice()
    Map interfaces; HubStream stream; boolean streamFails = false
    Map jobs = [:]; List pending = []; Map crons = [:]; List http = []; Closure responder
    def location = [timeZone: TimeZone.getTimeZone('UTC')]
    MockHub() { stream = new HubStream(hub: this); interfaces = [eventStream: stream] }

    void metadata(Closure c) { }
    Long now() { clock }
    void sendEvent(Map e) { device.attrs[e.name] = e.value; device.events << e }
    void after(long ms, Closure c) { pending << [at: clock + ms, run: c] }
    void status(String s) { eventStreamStatus(s) }
    void runIn(Number s, String h, Map o = [:]) { jobs[h] = [at: clock + (s as Long) * 1000, data: o.data] }
    void runInMillis(Number ms, String h, Map o = [:]) { jobs[h] = [at: clock + (ms as Long), data: o.data] }
    void schedule(String cron, String h) { crons[h] = cron }
    void unschedule() { jobs.clear(); crons.clear() }
    void unschedule(String h) { jobs.remove(h) }

    /** Advance the fake clock, firing jobs and callbacks in order. Keep-alives and the watchdog run too. */
    void advance(long seconds) {
        long end = clock + seconds * 1000
        while (true) {
            def cand = []
            jobs.each { h, j -> cand << [at: j.at, kind: 'job', h: h, j: j] }
            pending.each { cand << [at: it.at, kind: 'cb', p: it] }
            if (stream.open) cand << [at: (clock.intdiv(55000) + 1) * 55000, kind: 'ka']
            if (crons.streamWatchdog) cand << [at: (clock.intdiv(300000) + 1) * 300000, kind: 'wd']
            def n = cand.min { it.at }
            if (!n || n.at > end) break
            clock = Math.max(clock, n.at as long)
            if (n.kind == 'job') { jobs.remove(n.h); n.j.data != null ? invokeMethod(n.h, [n.j.data] as Object[]) : invokeMethod(n.h, [] as Object[]) }
            else if (n.kind == 'cb') { pending.remove(n.p); n.p.run() }
            else if (n.kind == 'ka') { ['data:\n', 'event:KEEP-ALIVE\n', '\n'].each { parse(it) } }
            else streamWatchdog()
        }
        clock = end
    }
    private void call(String m, Map p, Closure c) {
        String path = (p.uri as String).replaceAll('https://api.home-connect.com(/api)?', '')
        http << [m: m, path: path, body: p.body, at: clock]
        Map r = responder(m, path, p) as Map
        if (r.status >= 400) throw (Throwable) binding.getVariable('mkError').call(r)
        c([status: r.status, data: r.data])
    }
    void httpGet(Map p, Closure c) { call('GET', p, c) }
    void httpPut(Map p, Closure c) { call('PUT', p, c) }
    void httpPost(Map p, Closure c) { call('POST', p, c) }
    int count(String re) { http.count { "${it.m} ${it.path}" ==~ re } as int }
    boolean logged(String re) { log.lines.any { it =~ re } }
}

def gcl = new GroovyClassLoader(this.class.classLoader)
def errClass = gcl.parseClass('''package groovyx.net.http
class HttpResponseException extends RuntimeException { int statusCode; def response
  HttpResponseException(int s, def r) { super("status code: " + s); statusCode = s; response = r } }''')
def cfg = new CompilerConfiguration(scriptBaseClass: MockHub.name)

final String U = 'BSH.Common.Setting.TemperatureUnit'
def makeDriver = { String file ->
    def b = new Binding(clientId: 'id', clientSecret: null, haId: null, primaryDoor: 'Refrigerator', acceptLanguage: 'en-US',
        streamEnabled: true, reconcileHours: '6', pollFallbackMinutes: '20', confirmWrites: false, dailyRequestBudget: 800,
        httpTimeout: 15, failureThreshold: 3, isDebug: true,
        mkError: { Map r -> errClass.newInstance(r.status, [data: r.data, getFirstHeader: { n -> null }]) })
    def d = new GroovyShell(gcl, b, cfg).parse(new File(DIR, file))
    boolean fridge = file == 'bosch.groovy'
    Map settings = fridge ? [(U): 'BSH.Common.EnumType.TemperatureUnit.Fahrenheit', 'Refrigeration.Common.Setting.EcoMode': false] :
                            ['BSH.Common.Setting.PowerState': 'BSH.Common.EnumType.PowerState.On']
    int tok = 0
    Map special = [:]
    d.responder = { m, path, p ->
        def s = special.find { k, v -> "$m $path" ==~ k }
        if (s) return s.value instanceof Closure ? s.value.call() : s.value
        if (path == '/security/oauth/token') { tok++; return [status: 200, data: [access_token: "a$tok".toString(), refresh_token: "r$tok".toString(), expires_in: 86400]] }
        if (path == '/security/oauth/device_authorization') return [status: 200, data: [device_code: 'dc', user_code: 'uc', verification_uri: 'http://x', expires_in: 300]]
        if (path == '/homeappliances') return [status: 200, data: [data: [homeappliances: [[haId: 'HA', name: 'n', brand: 'Bosch', vib: 'v', type: fridge ? 'FridgeFreezer' : 'Dishwasher', connected: true]]]]]
        if (path.endsWith('/status')) return [status: 200, data: [data: [status: [[key: 'BSH.Common.Status.DoorState', value: 'BSH.Common.EnumType.DoorState.Closed']]]]]
        if (path.endsWith('/settings') && m == 'GET') return [status: 200, data: [data: [settings: settings.collect { k, v -> [key: k, value: v] }]]]
        if (path.contains('/settings') && m == 'PUT') return [status: 204, data: null]
        if (path.contains('/settings/')) { String k = path.tokenize('/')[-1]; return [status: 200, data: [data: [key: k, value: settings[k], type: settings[k] instanceof Boolean ? 'Boolean' : 'Enum', constraints: [access: 'readWrite']]]] }
        return [status: 404, data: [error: [key: 'SDK.Error.NoProgramSelected', description: 'none']]]
    }
    [d: d, special: special, settings: settings, fridge: fridge]
}
def paired = { String file ->
    def t = makeDriver(file)
    t.d.installed(); t.d.startPairing(); t.d.advance(120)
    assert t.d.device.attrs.authStatus == 'authorized'
    assert t.d.device.attrs.streamStatus == 'connected'
    t
}

int failed = 0, passed = 0
def test = { String name, Closure c ->
    (args.length > 1 ? [args[1]] : ['bosch.groovy', 'bosch-dishwasher.groovy']).each { f ->
        try { c(f); passed++; println "ok    $f: $name" }
        catch (Throwable e) { failed++; println "FAIL  $f: $name\n      ${e.toString().readLines().take(14).join('\n      ')}" }
    }
}

test('stream stays up for a day; no 60s reconnect loop') { f ->
    def t = paired(f); int c = t.d.stream.connects
    t.d.connectStream()          // replaces a live stream, so the old one reports STOP
    t.d.advance(12 * 3600)
    assert t.d.stream.connects == c + 1
    assert t.d.device.attrs.streamStatus == 'connected' && t.d.stream.open
}
test('START cancels a pending reconnect') { f ->
    def t = paired(f); t.d.runIn(60, 'connectStream'); t.d.eventStreamStatus('START')
    assert !t.d.jobs.connectStream
}
test('a real drop reconnects once') { f ->
    def t = paired(f); t.d.advance(60); int c = t.d.stream.connects
    t.d.stream.open = false; t.d.eventStreamStatus('STOP')
    assert t.d.device.attrs.streamStatus == 'disconnected'
    t.d.advance(900)
    assert t.d.stream.connects == c + 1 && t.d.device.attrs.streamStatus == 'connected'
}
test('failed reconnects keep retrying and back off') { f ->
    def t = paired(f); t.d.advance(60); t.d.streamFails = true; int c = t.d.stream.connects
    t.d.stream.open = false; t.d.eventStreamStatus('ERROR: gone'); t.d.advance(3 * 3600)
    int tries = t.d.stream.connects - c
    assert tries > 5 && tries < 20
    t.d.streamFails = false; t.d.advance(1800)
    assert t.d.device.attrs.streamStatus == 'connected'
}
test('a stream flapping all day stays inside the daily cap') { f ->
    def t = paired(f); int c = t.d.stream.connects
    long end = t.d.clock + 20 * 3600000L
    while (t.d.clock < end) { t.d.advance(30); if (t.d.stream.open) { t.d.stream.open = false; t.d.eventStreamStatus('STOP') } }
    assert t.d.stream.connects - c < 100
    assert t.d.state.requestCount < 500
}
test('disabled stream recovers after UTC midnight') { f ->
    def t = paired(f); t.d.advance(60)
    t.d.state.reconnectsToday = 100; t.d.stream.open = false; t.d.eventStreamStatus('STOP'); t.d.advance(120)
    assert t.d.device.attrs.streamStatus == 'disabled'
    t.d.advance(24 * 3600)
    assert t.d.device.attrs.streamStatus == 'connected'
}
test('disconnectStream stays disconnected') { f ->
    def t = paired(f); t.d.advance(60); int c = t.d.stream.connects
    t.d.disconnectStream(); t.d.advance(6 * 3600)
    assert t.d.stream.connects == c && t.d.device.attrs.streamStatus == 'disconnected'
}
test('after a reboot a stale "connected" status does not block reconnecting') { f ->
    def t = paired(f); int c = t.d.stream.connects
    t.d.stream.open = false; t.d.clock += 600000; t.d.initialize(); t.d.advance(5)
    assert t.d.stream.connects == c + 1 && t.d.device.attrs.streamStatus == 'connected'
}
test('token refresh costs no discovery') { f ->
    def t = paired(f); t.d.advance(60); t.d.http.clear()
    t.d.refreshAccessToken(); t.d.advance(120)
    assert t.d.count('POST .*') == 1 && t.d.count('GET .*') == 0
    assert t.d.state.accessToken == 'a2' && t.d.state.refreshToken == 'r2' && t.d.state.refreshTokenPrev == 'r1'
    assert t.d.device.attrs.streamStatus == 'connected'
    assert t.d.log.lines.count { it =~ /pairing complete/ } == 1
}
test('refresh costs only the read calls') { f ->
    def t = paired(f); t.d.advance(60); t.d.http.clear(); t.d.refresh(); t.d.advance(120)
    assert t.d.http.size() == (t.fridge ? 2 : 4)
}
test('discovery asks for constraints on settings only') { f ->
    def t = paired(f)
    assert t.d.count('GET .*/settings/.*') == t.settings.size()
}
test('unit change re-reads constraints exactly once') { f ->
    def t = paired(f); if (!t.fridge) return
    t.d.advance(60); t.d.http.clear(); t.settings[U] = 'BSH.Common.EnumType.TemperatureUnit.Celsius'
    t.d.refresh(); t.d.advance(600)
    assert t.d.count('GET .*/settings/.*') == 2 && t.d.device.attrs.temperatureUnit == 'C'
}
test('daily 429 pauses for the stated time and logs once') { f ->
    def t = paired(f); t.d.advance(60)
    t.special['GET /homeappliances/HA/.*'] = [status: 429, data: [error: [key: '429', description: 'The rate limit "1000 calls in 1 day" was reached. Requests are blocked during the remaining period of 20000 seconds.']]]
    t.d.stream.open = false; t.d.eventStreamStatus('ERROR: x'); t.d.http.clear()
    t.d.refresh(); t.d.advance(19000)
    assert t.d.http.size() == 1
    t.special.clear(); t.d.advance(1500)
    assert t.d.device.attrs.streamStatus == 'connected' && t.d.device.attrs.commStatus == 'online'
}
test('token refresh still works during a 429 pause and past the budget') { f ->
    def t = paired(f); t.d.state.rateLimitedUntil = t.d.now() + 9000000L; t.d.state.requestCount = 900
    t.d.refreshAccessToken(); t.d.advance(10)
    assert t.d.state.accessToken == 'a2' && t.d.stream.open
}
test('pairing approved at 4.5 minutes succeeds') { f ->
    def t = makeDriver(f); t.d.installed(); t.d.startPairing()
    t.special['POST /security/oauth/token'] = [status: 400, data: [error: 'authorization_pending']]
    t.d.advance(255); t.special.clear(); t.d.advance(60)
    assert t.d.device.attrs.authStatus == 'authorized' && !t.d.state.cooldownUntil
}
test('cancelling a re-pair keeps the existing authorisation') { f ->
    def t = paired(f); t.d.startPairing(); t.d.cancelPairing()
    assert t.d.device.attrs.authStatus == 'authorized'
}
test('outage marks expired, then recovers by itself') { f ->
    def t = paired(f); t.special['POST .*'] = [status: 503, data: null]
    t.d.refreshAccessToken(); t.d.advance(3 * 3600)
    assert t.d.device.attrs.authStatus == 'expired'
    t.special.clear(); t.d.tokenWatchdog(); t.d.advance(600)
    assert t.d.device.attrs.authStatus == 'authorized' && t.d.device.attrs.streamStatus == 'connected'
}
test('revoked authorisation stops retrying') { f ->
    def t = paired(f); t.special['POST .*'] = [status: 400, data: [error: 'invalid_grant']]
    t.d.refreshAccessToken(); t.d.http.clear()
    3.times { t.d.tokenWatchdog(); t.d.advance(3600) }
    assert t.d.http.isEmpty() && t.d.device.attrs.authStatus == 'expired'
}
test('stale queued write is dropped, not sent with the next one') { f ->
    def t = paired(f); t.d.advance(60)
    t.d.state.pendingWrites = ['Refrigeration.Common.Setting.EcoMode': true]   // as left behind by the old version
    t.d.http.clear(); t.d.setSetting('X.Setting.New', 'true'); t.d.advance(5)
    assert t.d.http.size() == 1 && t.d.http[0].path.endsWith('/settings/X.Setting.New')
    t.d.state.pendingWrites = [a: 1]; t.d.state.remove('pendingWritesMs'); t.d.initialize()
    assert !t.d.state.pendingWrites
}
test('a write that keeps failing with 401 is retried once') { f ->
    def t = paired(f); t.d.advance(60); t.special['PUT .*'] = [status: 401, data: null]; t.d.http.clear()
    t.d.setSetting('X.Y', '1'); t.d.advance(300)
    assert t.d.count('PUT .*') == 2 && !t.d.state.writeRetried
}
test('unknown door state never reads as closed') { f ->
    def t = paired(f); t.d.applyItem([key: 'BSH.Common.Status.DoorState', value: 'X.Open'])
    t.d.applyItem([key: 'BSH.Common.Status.DoorState', value: 'X.Weird'])
    assert t.d.device.attrs.contact == 'open' && t.d.device.attrs.doorState == 'unknown'
}
test('keep-alives do not flood events, in either form') { f ->
    def t = paired(f); t.d.device.events.clear(); t.d.advance(3600)
    assert t.d.device.events.count { it.name == 'lastStreamMessage' } <= 5
    t.d.device.events.clear(); 60.times { t.d.clock += 55000; t.d.parse(':'); t.d.parse('') }
    assert t.d.device.events.count { it.name == 'lastStreamMessage' } <= 5
}
test('live updates apply however the hub splits the stream') { f ->
    def msg = { String s -> ['data:{"haId":"HA","items":[{"key":"BSH.Common.Status.DoorState","value":"BSH.Common.EnumType.DoorState.' + s + '"}]}', 'event:STATUS', 'id:HA'] }
    Map forms = [
        'lines without breaks'   : { it + '' },
        'lines with breaks'      : { it.collect { l -> l + '\n' } + '\n' },
        'lines with CRLF'        : { it.collect { l -> l + '\r\n' } + '\r\n' },
        'type before data'       : { [it[1] + '\n', it[0] + '\n', '\n'] },
        'space after the colon'  : { it.collect { l -> l.replaceFirst(':', ': ') } + '' },
        'whole message at once'  : { [it.join('\n') + '\n\n'] },
        'data cut in two'        : { [it[0][0..40], it[0][41..-1], it[1], it[2], ''] },
        'data only'              : { [it[0].substring(5)] },
    ]
    def t = paired(f); t.d.advance(60); List bad = []
    forms.each { name, form ->
        ['Open', 'Closed'].each { st ->
            form(msg(st)).each { t.d.parse(it as String) }
            if (t.d.device.attrs.contact != st.toLowerCase()) bad << "$name/$st".toString()
        }
    }
    assert bad == []
    assert !t.d.logged('^[WE] .*(SSE|stream)')
}
test('appliance going away and coming back is noticed; broken data is reported') { f ->
    def t = paired(f); t.d.advance(60)
    ['data:\n', 'event:DISCONNECTED\n', '\n'].each { t.d.parse(it) }
    assert t.d.device.attrs.applianceConnected == 'false' && t.d.device.attrs.commStatus == 'online'
    t.d.advance(1800); t.d.http.clear()
    ['data:\n', 'event:CONNECTED\n', '\n'].each { t.d.parse(it) }; t.d.advance(15)
    assert t.d.device.attrs.applianceConnected == 'true' && t.d.count('GET .*/status') == 1
    ['data:{"items":[{"key"\n', 'event:STATUS\n', '\n'].each { t.d.parse(it) }
    assert t.d.logged('^W .*incomplete') && !t.d.state.sseBuffer
}
test('network exception text is reported, certificate checks are on') { f ->
    def t = paired(f); assert t.d.stream.opts.every { it.ignoreSSLIssues == false }
    t.special['GET .*'] = { throw new IOException('boom') }
    assert t.d.apiCall('GET', '/x').error.contains('boom')
}
test('source is single threaded and avoids blocked reflection') { f ->
    String src = new File(DIR, f).text
    assert src.contains('singleThreaded: true')
    assert !(src =~ /\.getClass\(\)|e\.class/)
}

println "\n$passed passed, $failed failed"
System.exit(failed ? 1 : 0)
