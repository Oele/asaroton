"""Headless Element Web peer for call tests: log in, open a room, start or join the Element Call
and stay in it, reporting the video elements it renders.

usage: webcall.py USER PASS ROOM_ID [SECONDS]
       webcall.py --lab [SECONDS]  (read the web account and room from lab.json)
Environment: ELEMENT_WEB (default http://localhost:8089), EMULAB_OUT (screenshots and
web-console.log, default .), SAMPLE_S (seconds between video samples, default 15) and TOGGLE,
a list of in-call actions at seconds after joining, e.g.
"camera-off@30,camera-on@60,screen-on@90,screen-off@120": the peer clicks Element Call's
camera or screen-share button then. Every sample lists each video element as
[V|h]WIDTHxHEIGHT/FRAMES/TRACK (V visible, h hidden; TRACK live, ended, muted or none), so an
observer shows when another peer's camera or screen share appears and goes.
Needs `pip install playwright && playwright install chromium`.
"""
import os, shlex, sys, time, json
from playwright.sync_api import sync_playwright

if sys.argv[1:2] == ["--lab"]:
    with open("lab.json") as session:
        lab = json.load(session)
    account, pw, _ = lab["web"]
    user = account.removeprefix("@").split(":", 1)[0]
    room_id = lab["room_id"]
    duration = sys.argv[2:]
else:
    user, pw, room_id = sys.argv[1:4]
    duration = sys.argv[4:]
stay = int(duration[0]) if duration else 180
BASE = os.environ.get("ELEMENT_WEB", "http://localhost:8089")
OUT = os.environ.get("EMULAB_OUT", ".")
log = open(f"{OUT}/web-console.log", "a")

# Pop-ups that stand between the login and the call, by the button that closes each: device
# verification prompts ("Later" on the "Verify this device" toast since 1.12.38) and feature
# introductions ("Ok" on 1.12.38's "Introducing Sections"). A label matches as a substring,
# case ignored, except the short ones marked exact: "Ok" alone would also hit "Bookmarks".
DISMISS = [("Skip verification", False), ("I'll verify later", False), ("Verify later", False),
           ("Later", True), ("Skip", False), ("Not now", False), ("Dismiss", False),
           ("Ok", True), ("OK", True), ("Got it", True), ("Close", False)]


def dismiss(page):
    for label, exact in DISMISS:
        try:
            b = page.get_by_role("button", name=label, exact=exact).first
            if b.is_visible(timeout=1500):
                b.click(); note(f"clicked {label}"); time.sleep(2)
        except Exception:
            pass

# TOGGLE actions and the Element Call button each one clicks (camera and screen share toggle).
TOGGLE_BUTTONS = {"camera-off": "incall_videomute", "camera-on": "incall_videomute",
                  "screen-on": "incall_screenshare", "screen-off": "incall_screenshare"}
# One entry per video element: [V|h]WIDTHxHEIGHT/FRAMES/TRACK. The frame count shows whether it
# is live; h (hidden) with track none is how a tile looks once its camera is unpublished.
VIDEO_SAMPLE = """Array.from(document.querySelectorAll('video')).map(v => {
    const r = v.getBoundingClientRect(), st = getComputedStyle(v);
    const shown = r.width > 2 && r.height > 2 && st.visibility !== 'hidden' && st.display !== 'none';
    const t = v.srcObject && v.srcObject.getVideoTracks ? v.srcObject.getVideoTracks()[0] : null;
    const frames = v.getVideoPlaybackQuality ? v.getVideoPlaybackQuality().totalVideoFrames : '?';
    return `${shown ? 'V' : 'h'}${v.videoWidth}x${v.videoHeight}/${frames}/${t ? t.readyState + (t.muted ? '-muted' : '') : 'none'}`;
}).join(',')"""

def note(msg):
    line = f"{time.strftime('%H:%M:%S')} {msg}"
    print(line, flush=True); log.write(line + "\n"); log.flush()

with sync_playwright() as p:
    # CHROME_ARGS adds flags (shell quoting), e.g. --force-webrtc-ip-handling-policy=disable_non_proxied_udp
    # to imitate a network that blocks UDP (the client must then relay through TURN over TLS), or
    # --host-resolver-rules="MAP turn.lab.test 127.0.0.1" to point a TURN name at the lab.
    browser = p.chromium.launch(args=[
        "--use-fake-device-for-media-stream", "--use-fake-ui-for-media-stream",
        "--autoplay-policy=no-user-gesture-required",
        *shlex.split(os.environ.get("CHROME_ARGS", "")),
    ])
    ctx = browser.new_context(viewport={"width": 1280, "height": 900}, permissions=["camera", "microphone"])
    page = ctx.new_page()
    if os.environ.get("ICE_DEBUG"):
        # Log the ICE servers handed to each peer connection and every candidate error, which
        # shows whether a TURN relay is offered and why it fails.
        ctx.add_init_script("""(() => {
            const P = window.RTCPeerConnection; if (!P) return;
            const W = function(cfg, ...rest) {
                const pc = new P(cfg, ...rest);
                const servers = ((cfg || {}).iceServers || []).map(s => s.urls);
                console.log('[icedebug] iceServers ' + JSON.stringify(servers).slice(0, 800));
                pc.addEventListener('icecandidateerror', e => console.log(`[icedebug] error ${e.errorCode} ${e.url} ${e.errorText}`));
                pc.addEventListener('iceconnectionstatechange', () => console.log('[icedebug] state ' + pc.iceConnectionState));
                pc.addEventListener('icecandidate', e => { if (e.candidate) console.log('[icedebug] local ' + e.candidate.candidate.split(' ').slice(2, 8).join(' ')); });
                pc.addEventListener('connectionstatechange', async () => {
                    if (pc.connectionState !== 'connected') return;
                    const stats = await pc.getStats();
                    stats.forEach(r => { if (r.type === 'candidate-pair' && r.nominated) {
                        const l = stats.get(r.localCandidateId), m = stats.get(r.remoteCandidateId);
                        console.log(`[icedebug] pair local ${l.candidateType}/${l.protocol}${l.relayProtocol ? '/' + l.relayProtocol : ''} remote ${m.candidateType}/${m.protocol} ${m.address}:${m.port}`);
                    }});
                });
                return pc;
            };
            W.prototype = P.prototype; Object.setPrototypeOf(W, P); window.RTCPeerConnection = W;
        })();""")
    page.on("console", lambda m: log.write(f"{time.strftime('%H:%M:%S')} [{m.type}] {m.text[:300]}\n"))
    page.goto(f"{BASE}/#/login")
    page.wait_for_selector("input[name=username], input[autocomplete=username]", timeout=60000)
    page.fill("input[name=username], input[autocomplete=username]", user)
    page.fill("input[type=password]", pw)
    page.keyboard.press("Enter")
    # An account with cross-signing keys first gets "Confirm your digital identity", and setting
    # up its crypto can take longer than ten seconds: wait until the login page is left or that
    # screen shows (its close button is labelled "Skip").
    for _ in range(60):
        time.sleep(1)
        if "#/login" not in page.url or page.get_by_text("Confirm your digital identity").count():
            break
    time.sleep(3)
    page.screenshot(path=f"{OUT}/web-postlogin.png")
    note("post-login url " + page.url)
    dismiss(page)
    buttons = page.locator("button").all_inner_texts()
    note("buttons: " + " | ".join(t.strip() for t in buttons if t.strip())[:300])
    # What is left after the dismissals (a dialog the list above does not know shows here).
    page.screenshot(path=f"{OUT}/web-afterdismiss.png")
    # Skip "verify this device" prompts if any by navigating straight to the room.
    page.goto(f"{BASE}/#/room/{room_id}")
    try:
        page.wait_for_selector("[data-testid=room-header-name], .mx_RoomHeader", timeout=60000)
    except Exception:
        # Not in the room (left, or never invited), or a dialog in the way: show which.
        page.screenshot(path=f"{OUT}/web-noroom.png")
        note(f"no room header for {room_id} after 60 s: is {user} in the room? see web-noroom.png")
        raise
    time.sleep(3)
    dismiss(page)
    page.screenshot(path=f"{OUT}/web-room.png")
    # Start a video call: the header "Video call" button; if a call is active, it's "Join".
    # When a call is already going, Element Web may also show a "Group call started" toast
    # with its own Join button; any of them will do. Since 1.12.38 the header button has no
    # aria-label: its name is a tooltip it points at with aria-labelledby, which the role
    # query resolves.
    clicked = False
    for attempt in range(15):
        for loc in (page.locator("button[aria-label='Video call'], button[aria-label='Join']").first,
                    page.get_by_role("button", name="Video call", exact=True).first,
                    page.get_by_role("button", name="Join").first):
            try:
                if loc.is_visible(timeout=1000):
                    loc.click(timeout=5000); clicked = True; break
            except Exception:
                pass
        if clicked:
            break
        time.sleep(2)
    if not clicked:
        page.screenshot(path=f"{OUT}/web-no-call-button.png")
        raise SystemExit("no call button found")
    note("clicked call button")
    # Possibly a menu offering Element Call vs legacy.
    try:
        page.get_by_text("Element Call", exact=False).first.click(timeout=4000)
        note("chose Element Call")
    except Exception:
        pass
    # The call lobby lives inside the widget iframe.
    t0 = time.time()
    joined = False
    while time.time() - t0 < 90 and not joined:
        for fr in page.frames:
            if fr != page.main_frame:
                try:
                    jb = fr.locator("button:has-text('Join call'), button:has-text('Join')").first
                    if jb.is_visible(timeout=1000):
                        jb.click(timeout=5000); note("joined call"); joined = True; break
                    # Sometimes (seen on 1.12.38, joining a running call) there is no lobby:
                    # the widget opens in the call, with its "End call" button.
                    if fr.locator("button[data-testid='incall_leave']").first.is_visible(timeout=500):
                        note("joined call (no lobby)"); joined = True; break
                except Exception:
                    pass
        time.sleep(2)
    page.screenshot(path=f"{OUT}/web-call-start.png")
    sample_every = int(os.environ.get("SAMPLE_S", "15"))
    plan = sorted((int(at), act) for act, _, at in
                  (item.partition("@") for item in os.environ.get("TOGGLE", "").split(",") if item))
    for _, act in plan:
        if act not in TOGGLE_BUTTONS:
            raise SystemExit(f"TOGGLE: unknown action {act!r}; known: {', '.join(TOGGLE_BUTTONS)}")

    def call_frames():
        return [fr for fr in page.frames if fr != page.main_frame]

    def toggle(act):
        testid = TOGGLE_BUTTONS[act]
        for fr in call_frames():
            button = fr.locator(f"button[data-testid='{testid}']").first
            try:
                if not button.count():
                    continue
                # The button's visible name is a tooltip it points at with aria-labelledby.
                label = button.evaluate("b => (document.getElementById(b.getAttribute('aria-labelledby')) || {}).textContent || ''")
                button.click(timeout=5000)
                note(f"action {act}: clicked {testid} ({label})")
                return
            except Exception as e:
                note(f"action {act}: {testid} failed: {e}")
                return
        note(f"action {act}: no {testid} button in the call")

    # Tick at the sampling interval, or every 5 s while actions are due, and do each thing when
    # its time has come: actions, samples, and a screenshot every 15 s.
    tick = min(sample_every, 5) if plan else sample_every
    t0 = time.time()
    next_sample, next_shot = sample_every, 15
    while time.time() - t0 < stay:
        time.sleep(tick)
        elapsed = int(time.time() - t0)
        while plan and plan[0][0] <= elapsed:
            toggle(plan.pop(0)[1])
        if elapsed >= next_shot:
            next_shot += 15
            page.screenshot(path=f"{OUT}/web-call-{elapsed:03d}.png")
        if elapsed < next_sample:
            continue
        next_sample += sample_every
        for fr in call_frames():
            try:
                note(f"videos in frame {fr.url[:40]} t+{elapsed:03d}: {fr.evaluate(VIDEO_SAMPLE)}")
            except Exception as e:
                note(f"eval failed: {e}")
    note("leaving")
    browser.close()
