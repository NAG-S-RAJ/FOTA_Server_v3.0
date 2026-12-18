<<<<<<< HEAD
# FOTA_SERVER
=======
# FOTA Server

## Code Layout

The launch file remains `server.py`; application code lives in `fota_server/`.

| File | Responsibility |
| --- | --- |
| `server.py` | Exposes `app` for Uvicorn and supports `python server.py` |
| `fota_server/application.py` | App factory, CORS, router registration, startup/shutdown, basic/log APIs |
| `fota_server/config.py` | Environment configuration, port, authentication constant, upload location |
| `fota_server/database.py` | PostgreSQL connection, reconnect logic, schema initialization and migrations |
| `fota_server/state.py` | Shared connected/pending devices, authentication challenges and activity logs |
| `fota_server/campaigns.py` | Campaign creation, execution, stopping, deletion, listing and timeout watchdog |
| `fota_server/campaign_status.py` | Pure campaign-state, progress and timeout rules |
| `fota_server/vehicles.py` | VIN registration, inventory, approval, rejection and deletion |
| `fota_server/packages.py` | GitHub package folder/file listing and protected, create-only package uploads |
| `fota_server/storage.py` | Local binary upload/download and SHA-256 calculation |
| `fota_server/websocket.py` | Device authentication, heartbeats, progress and completion messages |

Database connections are created during application startup, not during imports.
Route modules access the database module directly so reconnections cannot leave
them holding an obsolete connection or cursor. Device registries and logs are
shared through the state module.

The TBM client scripts and their `campaign_control.py` helper remain separate
from the server package and keep their existing launch commands.

## Run and Build

From `FOTA_Server_v3.0`, install dependencies:

```console
python -m pip install -r requirements.txt
```

Set `DATABASE_URL` in the environment, then launch using the existing command:

```console
python server.py
```

The server listens on `0.0.0.0` and uses `PORT`, defaulting to `8000`. The existing
ASGI import target remains `server:app`. For local development with reload:

```console
python -m uvicorn server:app --host 127.0.0.1 --port 8000 --reload
```

When deploying with Uvicorn directly, pass the hosting platform's port using
`--port`. Use a single Uvicorn worker because WebSocket connections and pending
approvals are process-local. Multiple workers require shared connection routing
and coordination, which this demo does not implement.

Configuration is centralized in `fota_server/config.py`:

| Environment Variable | Purpose |
| --- | --- |
| `DATABASE_URL` | PostgreSQL connection URL, required at startup |
| `PORT` | Port used by `python server.py` |
| `PUBLIC_URL` | Public server origin; defaults to `https://fota-server-v3-0.onrender.com` |
| `GITHUB_TOKEN` | Server-side GitHub token: Contents read for browsing private repositories, Contents read/write to publish packages |
| `PACKAGE_REPOSITORY` | Package folder repository, defaults to `NAG-S-RAJ/Packages`; uses its default branch |
| `CAMPAIGN_ACK_TIMEOUT_SECONDS` | Acknowledgement-stage deadline |
| `CAMPAIGN_RUNNING_TIMEOUT_SECONDS` | Running/progress stall deadline |

Local firmware binaries are stored in the `uploads/` directory next to
`server.py`, independently of the shell's working directory. Startup applies the
existing idempotent migrations; the database user needs schema-alter permissions.

Check syntax and run the test suite without a live database or vehicle:

```console
python -m compileall -q server.py fota_server
python test_campaigns.py -q
```

The tests cover campaign behavior plus actual FastAPI route registration, HTTP
requests, WebSocket authentication, shared reconnect state and startup/shutdown.
They use isolated database/network fixtures; they do not contact PostgreSQL,
GitHub or physical devices.

## Vehicle Inventory

Manifest-enabled TBMs include an optional `inventory` object in their WebSocket
`register_request`, alongside `vin`. It contains `ecu_id`, `sgw_serial_number`,
`hw_part_number`, `sgw_scomo_id`, `unified_sw_part_number`, and `proxi_model_yr`.
Each field supplies its byte `offset`, `length`, `hex`, and Windows-1252 `ansi`
value. The server validates the offsets, lengths, and matching ANSI/hex bytes.
Invalid inventory produces `registration_error` and closes the connection.

Inventory is saved only after successful device authentication. Registered VINs
refresh their inventory when reconnecting. For new VINs, inventory remains
pending until operator approval and is discarded if the pending device
disconnects or is rejected. Older clients without inventory remain supported
and do not erase previously saved inventory.

### VIN-Matched Campaign Dispatch

Execute always places the campaign in `waiting_vehicle`, including when the
VIN is already online. The dashboard labels this **Waiting for Matching VIN
Ping**. It does not send campaign details until the next authenticated ping.

Each approved TBM heartbeat includes only `type: "heartbeat"` and its VIN.
Inventory is retained from registration. Before dispatch, the server verifies the sending socket is
the approved connection for that VIN and the payload VIN equals its authenticated
VIN. Only queued campaigns with this same VIN are eligible. Other inventory
parameters are not compared or required for dispatch.
An already-connected TBM simply sends its next 30-second heartbeat; no reconnect
or new SGW file transfer is required.

Missing or different heartbeat VINs cannot dispatch campaigns. Legacy clients
without inventory can receive campaigns after authentication and approval by
sending a matching VIN ping. Registration inventory, when supplied, is still
validated and stored for display; this is separate from campaign matching.
Due scheduled campaigns enter the same queue, and retries also require a valid
VIN ping. One active deployment per VIN and atomic claim updates prevent
duplicate dispatch. A busy VIN's queued work waits for a later valid ping.

Startup adds a nullable `inventory TEXT` column to `registered_tbms` using an
idempotent migration. The column holds JSON text, not JSONB, because manifest
fields contain NUL bytes, which PostgreSQL JSONB cannot represent. JSON escapes
preserve these bytes without placing NUL characters in PostgreSQL text.
`GET /registered_tbm/{vin}` now also returns `inventory` (or `null`), `added_on`,
and `vehicle_connected`. Saved inventory remains available when the VIN is offline.

Deploy/restart the updated server first to apply this migration, then deploy the
updated TBM and v3 dashboard. The configured database user needs permission to
alter `registered_tbms`. Database configuration is unchanged. The public server
origin is `https://fota-server-v3-0.onrender.com`; update any existing Render
`PUBLIC_URL` override to this value.

## Package-Name Campaigns

`GET /packages` lists root-level directories from
`https://github.com/NAG-S-RAJ/Packages` (or `PACKAGE_REPOSITORY`), excluding files.
The existing optional `GITHUB_TOKEN` authenticates package-list requests using
`Authorization: Bearer ...`, just as before. Set it in the server's Render
environment, never in dashboard JavaScript. The same token is sufficient if it
has access to `NAG-S-RAJ/Packages`: a fine-grained token needs **Contents: Read**
for that repository. A token restricted to the previous repository must be
granted access to this one. Public repositories can also be listed without a
token, subject to GitHub's lower unauthenticated rate limit.

Set `PACKAGE_REPOSITORY=NAG-S-RAJ/Packages` (already the default).
`GITHUB_OWNER`, `GITHUB_REPO`, and `GITHUB_BRANCH` are no longer used.
The old firmware-repository page and upload, latest-release, history, download,
and GitHub-test APIs have been removed. Existing local-file delivery for older
campaign records is independent of the removed GitHub repository feature.

GitHub errors return HTTP 502, not an empty/successful package list. Package
folders need a tracked placeholder such as `.gitkeep`; Git does not track empty
directories.

The **Packages** dashboard page uses `GET /package_repository` for upload
availability, `GET /packages` for folders, and `GET /packages/{package_name}`
for file names, sizes, and missing or empty required binaries. These routes do
not expose binary contents or credentials. `GET /packages/{package_name}/download`
returns the folder's top-level files as `<package_name>.zip` (up to 100 MiB),
fetched through the server's `GITHUB_TOKEN` so private repositories work.

To enable publishing, give the server's `GITHUB_TOKEN` access to the package
repository with **Contents: Read and write**. Uploads are disabled when it is
unset. No separate upload key is required, so anyone who can reach the server
API can publish new folders; share the server URL only with trusted users.
`POST /packages` accepts multipart `package_name` and three repeatable `files`
parts named `vsp.bin`, `dp.bin`, and `sig.bin` (nonempty, at most 25 MiB each),
with a `Content-Length` header. Use a
folder name starting with a letter or number and containing only letters,
numbers, dots, underscores, or hyphens. Each upload creates one commit on
the default branch; the branch must allow direct updates by the token owner.
Existing folder names are rejected (case-insensitive), and branch updates
are never forced. If publishing cannot be confirmed, refresh before retrying.
Publishing to GitHub does not provision the TBM's local `Packages` directory.

Create a campaign with `target_ecu=SGW|SPAAK|BOTH` and `package_name=<folder name>`
alongside the normal VIN, campaign metadata, initiation, and retry settings.
No firmware file or version is accepted in a package-name campaign. Creation
verifies that the folder is currently available. Startup adds a nullable
`campaigns.package_name VARCHAR(255)` column; deploy/restart the server before
the updated dashboard and TBM.

Execute, scheduling, retries, and VIN-only heartbeat matching are unchanged.
The device message includes the selected folder name, not a path, archive,
download URL, checksum, or software version. The TBM echoes `package_name` in
`campaign_ack`. A matching acknowledgement becomes **acknowledged**, not completed.
TBM then pushes local VSP, DP, and signature files to SGW on four separate TCP
connections (framed campaign JSON, raw VSP, raw DP, raw signature). Files live in
`FOTA_DEMO/TBM_SW/Packages/<package_name>/`, beside `TBM_SW_v2.0`; no GitHub download occurs.

SGW sends the agreed temporary length-prefixed JSON report to TBM port 5000:
`{"type":"campaign_status","status":"installed","erc":0}`. TBM forwards it unchanged
inside `{"type":"sgw_status","campaign_id":"...","report":{...}}` on its approved
VIN's authenticated socket. Optional report `campaign_id` must also match.
Statuses `received` and `installing` keep the campaign active; only `installed`
with ERC 0 completes it. `failed` or any nonzero unsigned 32-bit ERC invokes the
failure path (`SGW_FAILED` or `SGW_ERC_<number>`), with automatic retry disabled
and recovery required after SGW contact. Legacy device
`completed`/progress messages cannot complete package campaigns.

Startup adds `sgw_status`, `sgw_erc`, and `sgw_report` columns. Campaign details
return the latest raw report and history preserves every accepted report.
Retries clear the previous attempt's latest SGW fields, not its history.
Duplicate status reports do not extend the stage deadline; vehicle versions are
not inferred. Existing campaign timeouts still apply while waiting for SGW.
Each file requires its own SGW `file_request` and positive `file_ack`; VSP
additionally waits 120 seconds after campaign JSON closes. All three verified
files are required before an installed/ERC-0 report can complete a campaign.
Stage/byte progress is reported separately from VIN-only heartbeats.

Dispatch generates a fresh `attempt_id`; stale attempts cannot modify a newer
campaign attempt. Durable TBM reports carry `message_id`; the `device_reports`
table deduplicates accepted reports and `report_ack` confirms persistence.
Details expose stage, verified files, retryability, and recovery requirement.
Permanent precheck errors do not consume automatic retries; transient pre-contact
failures may retry within the configured limit. Watchdog/send failures with an
uncertain SGW state require manual recovery, not blind package retransmission.
Reset/verify SGW idle, then restart TBM using `--confirm-sgw-reset` before a new
transfer. No remote SGW reset/query command is defined.

Startup removes obsolete SGW/SPAAK/BCM software-version columns from vehicle and
campaign tables. Back up these values first if historical retention is required.
New vehicle registration needs only VIN; decoded inventory remains supported.
On an idle heartbeat with no active/queued/retrying campaign, the server sends
`{"type":"campaign_available","campaignAvailable":false}`. TBM sends SGW the full
framed empty availability message only after five idle minutes, once per idle
period. No start-install command or installation time is defined/sent here.
Previously stored firmware campaigns retain their existing delivery behavior.

## Campaign Timeouts

The server starts a campaign watchdog with the FastAPI application and checks
active campaigns every 5 seconds. The dashboard does not need to be open.

| Error Code | Condition | Default |
| --- | --- | --- |
| `HEARTBEAT_TIMEOUT` | No authenticated vehicle heartbeat | 600 seconds |
| `ACK_TIMEOUT` | Campaign remains sent or acknowledged without advancing | 600 seconds per stage |
| `RUNNING_TIMEOUT` | Running/downloading deployment makes no forward progress | 600 seconds |

Acknowledgement and running deadlines can be configured with the positive-integer
environment variables `CAMPAIGN_ACK_TIMEOUT_SECONDS` and
`CAMPAIGN_RUNNING_TIMEOUT_SECONDS`. The heartbeat deadline is fixed at 10 minutes.

Timers start at actual dispatch after the matching authenticated VIN ping, not at
creation or when Execute queues the campaign. Heartbeats update only the heartbeat
timer. Repeated acknowledgements, repeated running notifications, and unchanged
or decreasing download percentages do not extend the progress deadline.

On timeout, the server persists `status=failed`, `error_code`, `error_message`,
and `failed_at`, then attempts to send a `stop_campaign` message to the vehicle.
Campaign History displays the failure code; explanations remain available through
the API and server logs. Late device messages
cannot reopen failed campaigns or overwrite their recorded failure. Pending and
already finished campaigns are excluded from timeout checks.

Timing is stored in the database and survives server restarts. Active campaigns
without existing timing data receive an initial grace period on their first
watchdog scan. Existing timestamps are not reset by restarting the server.

Deploy the updated server to apply the additional database columns. The database
user must have permission to alter the campaigns table. Devices must run the
updated clients that process `stop_campaign`. An offline device cannot be forcibly
interrupted; firmware already transferred or installed cannot be rolled back by
this stop request.

Validate the PostgreSQL migration and live vehicle behavior in staging before
production deployment.
>>>>>>> 9dab4e6 (New server)
