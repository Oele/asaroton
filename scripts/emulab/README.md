# Emulator lab: Element X calls without a phone

Run a headless Android emulator with Element X and a Chromium instance with Element Web
against a local Asaroton server. Both clients join an encrypted room and make a MatrixRTC
call. `sstest.py` can also inspect the room state returned by sliding sync.

## Prepare a Linux lab

Use a disposable Asaroton instance with registration enabled, `public_base_url =
"http://localhost:8008"` and a lab LiveKit server. Configure `[rtc.livekit]` with
`url = "ws://localhost:7890"` and the API key and secret of that LiveKit instance.
Keep the development services accessible only to the lab. See the [deployment
guide](../../docs/deployment.md) for RTC configuration.

In the Asaroton checkout, start a Bash shell and create a private directory for this
run. It will hold `lab.json` (passwords and access tokens), screenshots and browser logs.

```sh
emulab_scripts="$(git rev-parse --show-toplevel)/scripts/emulab"
umask 077
lab=$(mktemp -d)
cd "$lab"
python3 -m venv venv
. venv/bin/activate
python -m pip install playwright
export PLAYWRIGHT_BROWSERS_PATH="$lab/browsers"
python -m playwright install chromium
```

- **Element Web.** Extract a release of Element Web into its own directory. In that
  directory, set `default_server_config` in `config.json` to your lab server, then run
  `python3 -m http.server 8089 --bind 127.0.0.1` from a second shell there. Serve only
  the extracted web app. `webcall.py` opens `http://localhost:8089` by default.
- **Element X.** Download the x86_64 release APK from Element X Android. Set
  `ELEMENT_X_APK` to its absolute path in the lab shell.
- **Android tools.** Install a JDK (the lab uses OpenJDK 21), the Android SDK command-line
  tools and the emulator's Linux prerequisites. Set `JAVA_HOME` and `ANDROID_HOME` to
  their installation directories. The commands below use the SDK's `latest` directory;
  adjust it if you installed a numbered version.

```sh
export PATH="$JAVA_HOME/bin:$ANDROID_HOME/cmdline-tools/latest/bin:$ANDROID_HOME/platform-tools:$ANDROID_HOME/emulator:$PATH"
export ANDROID_AVD_HOME="$lab/avd" ANDROID_ADB_SERVER_PORT=5038 ANDROID_SERIAL=emulator-5600
mkdir -p "$ANDROID_AVD_HOME"
sdkmanager platform-tools emulator 'system-images;android-35;google_apis;x86_64'
avdmanager create avd -n calltest -k 'system-images;android-35;google_apis;x86_64' -d pixel_6
```

## Run the two clients

Keep the AVD directory, adb server port and emulator serial set in each shell that drives
the lab. The examples use a dedicated adb server and one emulator on port 5600. Choose
unused ports if those are occupied, updating `ANDROID_SERIAL` to match the emulator port.
`ui.sh` uses `adb` on your `PATH`. If your SDK needs a setup script, `ANDROID_ENV` can
point to it.

```sh
adb start-server
QT_QPA_PLATFORM=offscreen emulator -avd calltest -port 5600 -no-window -no-audio \
    -gpu swiftshader_indirect -no-boot-anim -no-snapshot -memory 4096 \
    -camera-back emulated -camera-front emulated &
adb wait-for-device
until [ "$(adb shell getprop sys.boot_completed | tr -d '\r')" = 1 ]; do sleep 2; done
adb reverse tcp:8008 tcp:8008
adb reverse tcp:7890 tcp:7890
adb install -r "$ELEMENT_X_APK"
adb shell monkey -p "$(apkanalyzer manifest application-id "$ELEMENT_X_APK")" 1

lab_password=$(openssl rand -hex 16)
LAB_PASSWORD="$lab_password" python "$emulab_scripts/setup-room.py"
python "$emulab_scripts/webcall.py" --lab 600 &
"$emulab_scripts/ui.sh" shot1
```

`setup-room.py` creates the lab accounts `webdev` and `exdev`, an encrypted room and
its call permissions. `webcall.py --lab` reads the web account and the actual room ID
from `lab.json`. When repeating setup against the same accounts, use their existing lab
password. The adb reverse mappings make the host's HTTP and WebSocket services available
at `localhost` on Android.

Sign in to Element X as `exdev` on `http://localhost:8008` using the lab password. Each
`ui.sh` invocation writes a screenshot and prints the bounds of UI controls. Use the
bounds on your own screen to locate the inputs and buttons. For example, after focusing
the password field, `"$emulab_scripts/ui.sh" password-entry text "$lab_password" key 4`
types the password and dismisses the keyboard. Open the lab room and join the call.
The embedded call screen is visible in screenshots even when its controls do not appear in
the UI tree. To inspect the room's initial and incremental sync, run
`python "$emulab_scripts/sstest.py"` from the lab directory.

When finished, `adb emu kill` stops the selected emulator. Stop the lab adb server with
`adb kill-server`. Keep any results you need private, then discard the temporary lab
directory and its test credentials.

## Turn the camera and screen share off and on

`TOGGLE` makes a web peer click Element Call's camera or screen-share button at set seconds
after joining, and `SAMPLE_S` samples the videos more often. Run it on one peer of a call
with two or three others, which sample every 5 s too:

```sh
SAMPLE_S=5 TOGGLE=camera-off@30,camera-on@60,screen-on@90,screen-off@120 \
    python "$emulab_scripts/webcall.py" USER PASSWORD ROOM_ID 200
```

Each sample lists the peer's video elements as `[V|h]WIDTHxHEIGHT/FRAMES/TRACK`. When the
camera goes off, the other peers' tile for it turns hidden with no track (`h0x0/0/none`)
within a few seconds, and a new live one appears when it comes back. A screen share adds a
1920x1080 video while it runs. A tile that stays visible with a frame count that stops
rising means the SFU did not tell the others that the track ended. Headless Chromium shares
a generated screen; pass `CHROME_ARGS="--auto-select-desktop-capture-source=Entire\ screen"`
if it asks which one.

## Test the TURN relay

For this optional check, configure the lab SFU for TURN over TLS with a certificate for
`turn.lab.test`. Disable ICE-TCP with `tcp_port: 0` and allow the SFU's own private
address in `allow_peer_cidrs` if needed. Install `certutil` (Debian: `libnss3-tools`), and
set `LAB_CA_CERT` to the path of the CA certificate that signed the lab server certificate.
Create an NSS certificate database in the temporary directory and run the web peer with
that browser home. Keep the explicit `PLAYWRIGHT_BROWSERS_PATH` from setup.

```sh
browser_home=$(mktemp -d "$lab/chromium-home.XXXXXX")
nss_dir="$browser_home/.pki/nssdb"
mkdir -p "$nss_dir"
certutil -N --empty-password -d "sql:$nss_dir"
certutil -A -d "sql:$nss_dir" -n 'Emulab TURN CA' -t 'C,,' -i "$LAB_CA_CERT"
HOME="$browser_home" XDG_CONFIG_HOME="$browser_home/.config" \
    XDG_CACHE_HOME="$browser_home/.cache" XDG_DATA_HOME="$browser_home/.local/share" ICE_DEBUG=1 \
    CHROME_ARGS='--host-resolver-rules="MAP turn.lab.test 127.0.0.1" --force-webrtc-ip-handling-policy=disable_non_proxied_udp' \
    python "$emulab_scripts/webcall.py" --lab 600
```

The web console log records the selected candidate pair. A local `relay` candidate with
the TLS relay protocol confirms the call used TURN over TLS.
