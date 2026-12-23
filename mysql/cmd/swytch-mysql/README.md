# swytch-mysql runtime signals

On Unix, send signals to the running swytch-mysql process.

| Signal | Action |
| --- | --- |
| SIGUSR1 | Enable debug output from the engine’s Go structured logger. |
| SIGUSR2 | Restore info-level logging. |
| SIGHUP | With `-data-dir`, run the engine’s storage sync and report completion or failure. Without it, log a warning. |

A sync leaves resident graphs, subscriptions, and membership intact. The server continues accepting writes, so this is a per-key flush and does not provide a cluster-wide point-in-time backup. Wait for the completion message before inspecting storage. Repeated hangups may coalesce. Shutdown waits for an active sync to finish.

The separate `SWYTCH_TRACE_RECLAMATION` startup setting can produce info-level trace messages even with debug disabled.

## Recovery after an unclean shutdown

For a single recovery attempt, add `-force-start` to the usual command with the original `-data-dir`. Remove the flag for subsequent starts.

The engine warns when it bypasses the clean shutdown check. It requires the existing identity and runs normal storage and graph checks. A readable checkpoint can still predate the last acknowledged writes or subscription changes. A successful clean shutdown clears the marker.
