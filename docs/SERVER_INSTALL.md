# Install on the Windows MT5 History server

The router and the native feeder must run on the **same Windows machine** for this build. The router listens only on `127.0.0.1:8091`; no public firewall rule is required. Use Remote Desktop to open the dashboard on the server. This installs quote delivery only; it does not implement DOM or live trade execution.

## Prerequisites

* Git for Windows.
* Python **3.11 x64**, with `python` available in PowerShell.
* Node.js with `npm.cmd` (Node 20.19+ or 22.12+).
* .NET Framework 4.8 or later.
* Your licensed MetaTrader 5 SDK, including its `Libs` folder.
* Your licensed FxCubic `FXCAPI.dll`.
* The installed MT5 History server and its actual `Datafeed` directory.

Vendor binaries, SDK documentation, credentials and runtime data are deliberately excluded from this public repository. Obtain SDKs through your existing licensed installation. For example, transfer your local `D:\FxCEngines\vendor\fxcapi\FXCAPI.dll` directly to `C:\Vendor\FxCubic\FXCAPI.dll` on the server. Supply the MT5 SDK separately; do not upload either SDK to GitHub.

## First installation

Run PowerShell on the **MT5 server** using the Windows account that will own the router. Elevate it if necessary to write the History server's Datafeed directory. Keep that same account for subsequent starts and connection-setting changes.

Disable the existing FxCubic TOB Feeder in MT5 before replacing its executable. Stop quote publication from the old workstation installation for the same target symbols before enabling server output. Leave other providers alone.

```powershell
git clone https://github.com/4noris/FxCBridge.git C:\FxCBridge
cd C:\FxCBridge
python --version
npm.cmd --version

powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/setup-server.ps1 -SdkRoot 'C:\MetaTrader5SDK' -FxcApiDll 'C:\Vendor\FxCubic\FXCAPI.dll' -DatafeedDirectory 'C:\MetaTrader 5 Platform\History\Datafeed' -InstallAutostart
```

Replace the three SDK/Datafeed paths with the real paths on your server. If `python` selects a different version, also pass `-PythonExecutable 'C:\Path\To\Python311\python.exe'`.

The installer:

1. Creates/reuses `.venv`, verifies Python 3.11 x64, and installs the pinned router dependencies.
2. Builds the dashboard and FxCubic SDK connector.
3. Builds the native feeder and tests the real MT5 `/description` discovery command.
4. Selects native transport persistently in `config/router-runtime.json`, generates a local token and installs the feeder plus its token into the chosen Datafeed directory.
5. Refuses to overwrite a shared SDK DLL whose contents differ. If this happens, use an SDK matching the DLLs already installed on the History server, then rerun setup. Existing feeder EXEs must be stopped/unlocked for replacement.
6. With `-InstallAutostart`, registers the existing current-user Windows sign-in task (or current-user Run entry), then starts the watchdog and checks `/health`.

Autostart occurs at **Windows sign-in**, not before sign-in at machine boot. It runs as the same user so Windows DPAPI can decrypt saved credentials. A dedicated boot-time Windows service is not installed by this script.

## Enter connections and verify quotes

On the server, open **http://127.0.0.1:8091/**.

1. In Connections, enter the MT5 Manager and FxCubic Hub details. Re-enter passwords on this server: the old PC's DPAPI-protected credentials cannot be copied to a different machine/account.
2. Confirm both connections show connected. The HTTP `/health` check confirms worker health, not successful broker/Hub authentication or live price delivery.
3. Configure the required existing MT5 target symbol and LP bid/ask mappings. Verify provider/source symbols before turning Live feed on.
4. In MT5 Administrator, reopen/refresh Data Feeds, choose **FxCubic TOB Feeder**, choose **Quotes**, and enable it. Leave Feed login/password blank; the local router token provides source authentication. The current executable fixes its source URL to loopback; the Feed server field does not change that URL.
5. Independently check changing quotes on the MT5 server and in a terminal with the appropriate symbol/group permissions. Native source connection alone does not establish terminal delivery. The dashboard deliberately keeps native delivery marked unverified.

Keep both programs on the server. The workstation router is not a network source for this build. Do not enable Manager TickAdd from another instance or another competing publisher for the same symbols.

## Start, stop and inspect

```powershell
cd C:\FxCBridge
.\.venv\Scripts\python.exe scripts/server.py status
.\.venv\Scripts\python.exe scripts/server.py stop
.\.venv\Scripts\python.exe scripts/server.py start
```

Use these as separate commands for the action you need. Disable the MT5 feeder before maintenance. Startup checks reject an occupied port rather than starting a duplicate backend. `config/router-runtime.json` retains native mode across sign-in/restart; an explicitly set `ROUTER_TICK_TRANSPORT` environment variable overrides it.

Logs: `logs/router-service.log` (rotating) and recent `logs/YYYYMMDD.log` SDK diagnostics (seven-day retention). Settings: `config/`; token/history/database: `data/`. These are ignored by Git and remain on the server.

## Pull updates on the server

Disable the MT5 feeder, then:

```powershell
cd C:\FxCBridge
.\.venv\Scripts\python.exe scripts/server.py stop
git status --short
git pull --ff-only origin main
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/setup-server.ps1 -SdkRoot 'C:\MetaTrader5SDK' -FxcApiDll 'C:\Vendor\FxCubic\FXCAPI.dll' -DatafeedDirectory 'C:\MetaTrader 5 Platform\History\Datafeed' -InstallAutostart
```

Check the dashboard connections and re-enable the feeder after setup succeeds. Pull/build does not reset the ignored connection settings, native runtime selection, token or database. Back up `config/` and `data/` privately before upgrades; encrypted connection settings remain tied to the same machine/account.

If `git status` reports local source changes, preserve or commit those changes before pulling. Do not use `git reset --hard`, `git clean -fdx` or force-push as an update procedure.

## Push code changes from the development PC

The development folder is linked to the same repository. From `D:\FxCEngines`:

```powershell
git status
git pull --ff-only origin main
git add README.md docs scripts router native requirements-server.txt .gitignore
git diff --cached --stat
git commit -m "Describe the code change"
git push origin main
```

Use only the changed paths when staging. Do not force-add ignored configuration, tokens, SDK files, logs, databases or build outputs. Authenticate Git with your GitHub account/Git Credential Manager when prompted; never put a token in a repository URL. The server normally only pulls changes; it does not need a write credential unless you deliberately develop there.

## Troubleshooting

* **Connection refused on 8091:** run `scripts/server.py start` on the History server. Inspect `logs/router-service.log` if startup fails.
* **Module absent:** run `.\FxCubicTOBFeeder.exe /description` in the server's Datafeed folder; check that its `.description` file is generated. Reopen/refresh Administrator and inspect the History server journal for discovery errors. Coordinate any required History service restart with your maintenance process.
* **Module listed but disconnected:** check `/health` on the server, the installed `native-feeder.token`, native transport selection, MT5 metadata/clock connection and the History server feeder journal. Do not share the token in screenshots or GitHub.
* **Hub/MT5 disconnected in dashboard:** verify credentials, endpoint, access and permissions. Discovery and healthy worker threads do not establish provider connectivity.
* **Connected but no prices:** check Live feed, source freshness, actual LP subscriptions, existing target symbol, symbol translations and independently observed server/terminal prices.

The installer and runtime checks have been verified locally; the remote server installation and end-to-end native quote delivery still require the checks above on that server.
