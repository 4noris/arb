# Cleanup — 26 November 2026

Application scope: `D:\FxCEngines`, confirmed by the user.

Moved to `D:\FxCEngines-archive\2026-11-26-cleanup`:

* `legacy/`: retired markup/router UI and tracker files, including their existing history/configuration. The entire tree remains recoverable.
* `logs/YYYYMMDD.log` dated before 20 November 2026: 13 old SDK diagnostic files. Recent daily diagnostics and service logs remain in the application.

807 files, 79,203,392 bytes (approximately 75.5 MiB) were moved out of the application directory. Restore individual trees/files from the archive if needed; no archive contents were deleted.

Retained active router source, native feeder source/build, tests, installed environments, vendor SDKs, C# execution engine, runtime databases, configuration and MT5 caches. Retained reporting code: `router/mt5_live.py`, `router/probe_mt5.py` and the tests still depend on `reporting_core.py`, so removing the reporting files would leave broken imports. They require a separate migration before removal.

The watchdog now retains seven calendar days of daily SDK diagnostic files, with pruning at startup and hourly. This policy applies only to names matching a valid `YYYYMMDD.log` date, skips symlinks, and leaves service logs, audit records, databases and history alone. Its existing service log rotation remains 5 MiB plus three backups.

The updated watchdog was restarted in the existing Manager transport mode. Native feeder activation and trading configuration changes were not performed.
