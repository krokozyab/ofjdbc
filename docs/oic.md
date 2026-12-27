# Oracle Integration (OIC) Reference

Monitor Oracle Integration from your Fusion connection in DBeaver: investigate failed runs, follow a document across integrations and compare instances after a deployment.

- **What needs attention?** Open `OIC.OVERVIEW`.
- **Where did a run fail?** Run `OIC STEPS '<instance id>'`.
- **What happened to a document?** Run `OIC DOCUMENT 'INV-001'`.
- **Who changed an integration?** Open `OIC.AUDIT`.
- **What became slower?** Open `OIC.RUN_DURATIONS`.
- **What changed after a deployment?** Open `OIC.DEPLOYMENT_CHECK`.

```text
I have a document number            I have a run id
  ├── OIC FIND      its runs          ├── OIC TRACE   its parent and child runs
  └── OIC DOCUMENT  their chains      └── OIC STEPS   the actions inside it
```

Results are ordinary result sets: filter them, join them with Fusion data, keep them in `DUCK`. **Read-only:** the driver never resubmits, aborts, activates or changes anything in OIC.

## Contents

1. [Set it up](#1-set-it-up)
2. [Schema OIC: the views](#2-schema-oic-the-views)
3. [Commands and table functions](#3-commands-and-table-functions)
4. [One run: chain and steps](#4-one-run-chain-and-steps)
5. [One document](#5-one-document)
6. [Two instances: compare and deploy](#6-two-instances-compare-and-deploy)
7. [Snapshots: what a release changed](#7-snapshots-what-a-release-changed)
8. [Freshness, limits and completeness](#8-freshness-limits-and-completeness)
9. [Settings](#9-settings)

---

## 1. Set it up

1. Open Oracle Integration in your browser and copy the address from the address bar. It looks like
   `https://design.integration.<region>.ocp.oraclecloud.com/?integrationInstance=<instance>`.
2. In the SQL editor of your **Fusion** connection, run it once:

   ```sql
   OIC USE 'https://design.integration.eu-frankfurt-1.ocp.oraclecloud.com/?integrationInstance=myinstance-abc-fr';
   ```

3. Refresh the connection in the navigator. A schema `OIC` appears next to `FUSION`, `DUCK`, `REST` and `OFJDBC`.

The address is kept in your local workspace for this Fusion environment, so every connection to it knows its OIC. `OIC USE` with no address shows what is set, `OIC USE NONE` forgets it. The instance URL (`https://<instance>.integration.<region>.ocp.oraclecloud.com`) works too. An administrator can set the Driver property `oicInstance` instead, and it wins over `OIC USE`.

**Sign-in.** OIC accepts only a browser session, so the first OIC query opens a browser window for the OIC sign-in (SSO and MFA as usual). After that the sign-in is reused without a window until it expires. The browser profile is the driver's own, under `~/.ofjdbc/`. It is separate from your normal browser and from the Fusion sign-in. Nothing is asked of OIC before you open the data.

`HELP OIC` lists every command with an example to copy.

## 2. Schema OIC: the views

Open a view in DBeaver, and the Data tab gives you filters, sorting, grouping and export without writing SQL. Each column has a description: times are UTC (a schedule's start is in the schedule's own time zone), durations are in seconds, and the description says what `DATA_COMPLETE` means. The views are linked for an ER diagram: integrations by code and version, connections by id, and runs by instance id and parent.

**Start of the day**

| View | What it shows |
|---|---|
| `OVERVIEW` | Where to start: active and failed integrations, failed messages, runs in progress, long runs, error groups and health findings of the last 24 hours. Each row has the SQL that shows its rows. |
| `HEALTH` | What needs a look. One row per problem: `ALL_FAILED` and `REPEATED_FAILURES` (ERROR), and `PARTIAL_FAILURE`, `FAILURES` and `LONG_RUNNING` (WARNING; a run in progress for over 60 minutes). Also connectivity agents that are not active (`AGENTS_UNAVAILABLE`: none of the group is; `AGENT_UNAVAILABLE`, INFO: some are not) and certificates that expired or expire within 30 days (`CERTIFICATE_EXPIRED`, `CERTIFICATE_EXPIRES`). Each row has the last success and error, and how sure it is (`DATA_COMPLETE`, `CONFIDENCE`, `CHECK_REASON`). |
| `SCHEDULE_HEALTH` | Active schedules with no run started for two of their intervals (`MISSED_SCHEDULE`), with a run in progress for longer than one interval (`SCHEDULE_OVERRUN`), with fewer runs in the last 24 hours than the frequency has due (`SKIPPED_RUNS`; for example, a run every 10 minutes that takes 16), or with a rule the driver cannot read and no finished run that OIC still keeps (`NO_ACTIVITY`, INFO). It reads every schedule, so it takes longer. |
| `HEALTH_DETAILED` | `HEALTH`, plus `SCHEDULE_HEALTH`, plus the latest runs of the 20 most failing integrations read one by one, and how many activated integrations record message payloads (`PAYLOAD_TRACING`: Debug tracing left on). |
| `RUN_STATISTICS` | Each integration's messages in the last 24 hours, in the 24 hours before, and the daily mean of the week before. Taken from OIC's own counts; nothing is stored. |
| `RUN_DURATIONS` | How long each integration's runs took, by day for the last 8 days: number of runs, average, shortest, longest and standard deviation. A day without runs has `RUNS` 0. The first and last day may be cut (`PARTIAL_PERIOD`). It reads each integration that had messages, so it takes longer. |
| `SILENT_FAILURES` | Integrations that went quiet without an error: no message in 24 hours where 10 a day came before, or a fall of 90% from at least 50 a day. A flow fed only on working days reads as quiet on a weekend. |

**Errors**

| View | What it shows |
|---|---|
| `ERRORS` | Failed runs of the last day: error code, message, location, and whether the run can be recovered. |
| `ERROR_GROUPS` | The errors of the last day grouped by integration, error code and the message without its varying parts (UUIDs, times, ids). Most frequent first, with a category (`AUTHENTICATION`, `CONNECTIVITY`, `TIMEOUT`, `VALIDATION`, `MAPPING`, …), the documents affected and a sample. |
| `INCIDENTS` | Likely common causes of the last day's errors: alike errors close in time, the connection that every integration involved uses, the errors, integrations and documents, and what to check first. The connection is a lead; `CONFIDENCE` says how strong it is. |
| `IMPACT` | Connections ranked by how many of the integrations using them failed in the last day, with the errors, the first and last failure, and the most common error code. A connection that many failing integrations share is a lead, not a proven cause. |
| `RECOVERY` | The last day's failures by integration and document, each with whether a later successful run held the same identifier: `POSSIBLY_RESOLVED`, `MANUAL_REVIEW`, `RETRY_CANDIDATE`, `UNRESOLVED` or `UNKNOWN`. You get `UNKNOWN` when the identifier is no document number (a time or a run id is none), or when not all successes were read. A success in OIC is not proof that the document reached Fusion. |

**What runs and how**

| View | What it shows |
|---|---|
| `INTEGRATIONS` | Activated integrations with their message counts (received, processed, successful, errors, aborted, success rate) in OIC's default monitoring window (`TIME_WINDOW_HOURS`). |
| `INSTANCES` | The latest 500 runs of the last day, newest first. Each has its tracking fields (`PRIMARY_`, `SECONDARY_`, `TERTIARY_NAME`/`VALUE`) and its start, end and status. The duration is there once the run has finished. No payloads. |
| `AUDIT` | Who changed what in OIC in the last 8 days, newest first: integrations, connections, lookups, schedules and libraries that were created, updated, imported, activated, deactivated or deleted, and schedules started or stopped. |
| `SCHEDULES` | Schedules of the activated integrations: state, frequency, time zone and start. For an active one, also when its runs last started, finished and succeeded. |
| `CONNECTIONS` | Connections with adapter, status, address, and the properties that are not secret. Passwords, keys, certificates and security settings are never shown. |
| `INTEGRATION_VERSIONS` | Every integration version, activated or not (`ACTIVATED`, `CONFIGURED`, `INPROGRESS`, `FAILEDACTIVATION`): its tracing level, who has it locked, who changed it last. It reads the whole list, so it takes longer. |
| `PROJECTS` | The OIC projects of the instance, also those you may not open. |
| `PROJECT_INTEGRATIONS`, `PROJECT_INSTANCES`, `PROJECT_ERRORS`, `PROJECT_CONNECTIONS` | The same inside the OIC projects you may open: integration versions, runs and errors of the last day, connections. `PROJECT_CODE` names the project. All other views show what lies outside projects (see section 3). |
| `LOOKUPS` | Lookups with their columns, number of rows, and how many integrations use them. |
| `AGENTS` | Connectivity agents with their group, status and version. |
| `CERTIFICATES` | Certificates and keys with their kind, expiry and days left. The certificates and keys themselves are not shown. |
| `DEPENDENCIES` | What each activated integration reads and calls: one row per endpoint with its connection, adapter and address. |
| `ENVIRONMENT_CHECK` | Connection addresses that point to a Fusion environment other than this connection's, and plain `http`. The other environment may be one you are connected to, or one the driver does not know (for example, a connection left pointing elsewhere after a clone). |
| `SESSION_STATUS` | This connection's OIC as the driver knows it, without asking OIC: instance, browser, last answer, number of requests, cache. |

**Two instances** (section 6): `VERSION_DIFF`, `CONNECTION_DIFF`, `SCHEDULE_DIFF`, `DEPENDENCY_DIFF`, `LOOKUP_DIFF`, `DEPLOYMENT_CHECK`.

**Links to OIC.** Rows carry links that open the object in OIC: click the link column in DBeaver, or copy it into a ticket.

| Column | Opens |
|---|---|
| `RUN_URL` | The run: its flow with the activity stream. In `ERROR_GROUPS`, `INCIDENTS` and `RECOVERY`, the sample or last failed run. |
| `INTEGRATION_URL` | The integration version. |
| `CONNECTION_URL` | The connection. |
| `LOOKUP_URL` | The lookup, with its values. |
| `PROJECT_URL` | The project, in `PROJECTS` and in rows read inside a project. |

```sql
SELECT integration_name, error_code, error_message, run_url FROM OIC.ERRORS;
```

The links open in your own browser with your own OIC sign-in and rights, in view mode. OIC keeps its own buttons there: a failed run's page has Abort and Resubmit if you have the right. Runs and lookups inside an OIC project have no link of their own: use `PROJECT_URL`. An incident that names several connections has no `CONNECTION_URL`. The differences between two instances (section 6), `OVERVIEW` and `AUDIT` have none either.

The views are read-only and come with the driver: a new driver version brings its own. To keep a result, copy it into `DUCK`:

```sql
CREATE TABLE DUCK.oic_errors_monday AS SELECT * FROM OIC.ERRORS;
```

## 3. Commands and table functions

A view uses fixed defaults (mostly the last day). A command or table function takes your own window, integration, status and limit, and OIC applies them as filters. `LAST` is 500 unless you give it, and 1000 at most.

| Command | Table function | What it gives |
|---|---|---|
| `OIC USE ['address' \| NONE]`, `OIC USE COMPARE ['address' \| NONE]` | | Sets, shows or forgets the instance (section 1) and the one to compare with (section 6) |
| `OIC INTEGRATIONS [WINDOW 'w']` | `oic_integrations(time_window := '1d')` | Activated integrations with their counts in the window |
| `OIC INSTANCES [WINDOW 'w'] [CODE 'c'] [STATUS s] [MIN_SECONDS n] [LAST n] [INSTANCE 'url']` | `oic_instances(time_window := '6h', code := 'MY_FLOW', status := 'FAILED', min_seconds := 300, last := 1000)` | Runs, newest first. `MIN_SECONDS` gives only finished runs that took at least that long. Status is `COMPLETED`, `FAILED`, `IN_PROGRESS`, `ABORTED` or `SCHEDULE_WAITING`. |
| `OIC INSTANCE 'id'` | `oic_instance('id')` | One run with its end and duration |
| `OIC ERRORS [WINDOW 'w'] [CODE 'c'] [LAST n] [INSTANCE 'url']` | `oic_errors(time_window := '3d')` | Failed runs with their error |
| `OIC ERROR GROUPS [WINDOW 'w'] [CODE 'c'] [LAST n]` | `oic_error_groups(…)` | Errors grouped, as the view `ERROR_GROUPS` |
| `OIC INCIDENTS [WINDOW 'w']` | `oic_incidents(…)` | As the view `INCIDENTS` |
| `OIC RECOVERY [WINDOW 'w'] [CODE 'c']` | `oic_recovery(…)` | As the view `RECOVERY` |
| `OIC HEALTH [WINDOW 'w'] [LONG minutes] [DETAILED] [INSTANCE 'url']` | `oic_health(time_window := '3d', long_minutes := 30)` | As the view `HEALTH`; `LONG` sets when a run counts as long |
| `OIC SCHEDULE HEALTH [CODE 'c']` | `oic_schedule_health(…)` | As the view `SCHEDULE_HEALTH` |
| `OIC SCHEDULES [CODE 'c'] [CONFIG]` | `oic_schedules(code := 'MY_FLOW', config_only := true)` | Schedules; `CONFIG` reads the settings alone, without runs |
| `OIC AUDIT [WINDOW 'w'] [CODE 'c'] [ACTION 'a'] [USER 'login'] [LAST n]` | `oic_audit(time_window := '3d', code := 'MY_FLOW', action := 'activate', login := 'ann@example.com')` | As the view `AUDIT`. Viewed runs, exports, locks and tracing changes are left out, because they fill most of the log. Name one with `ACTION` to see it: `view`, `export`, `lock`, `unlock`, `integration_trace_update`. |
| `OIC RUN DURATIONS [WINDOW 'w'] [CODE 'c'] [HOURLY] [INSTANCE 'url']` | `oic_run_durations(code := 'MY_FLOW', time_window := '1d', hourly := true)` | As the view `RUN_DURATIONS`. By day for 8 days, or by hour for 1 day, unless you give a window. |
| `OIC INTEGRATION VERSIONS [STATUS s] [CODE 'c'] [PROJECT 'p'] [INSTANCE 'url']` | `oic_integration_versions(status := 'FAILEDACTIVATION')` | As the view `INTEGRATION_VERSIONS`; with a status or a code, much faster. |
| `OIC PROJECTS [INSTANCE 'url']` | `oic_projects()` | As the view `PROJECTS` |
| `OIC LOOKUPS [INSTANCE 'url']` | `oic_lookups()` | As the view `LOOKUPS` |
| `OIC LOOKUP 'name' [INSTANCE 'url']` | `oic_lookup('MY_LOOKUP')` | The values of one lookup, a row per value (`ROW_NO`, `COLUMN_NAME`, `VALUE`). OIC gives them only as an export, so its audit log records one. A lookup whose values hold quotes and commas together (HTML texts) may be refused: OIC does not escape them in its export. |
| `OIC AGENTS [INSTANCE 'url']` | `oic_agents()` | As the view `AGENTS` |
| `OIC CERTIFICATES [INSTANCE 'url']` | `oic_certificates()` | As the view `CERTIFICATES` |
| `OIC CONNECTIONS` | `oic_connections()` | Connections, no secrets |
| `OIC DEPENDENCIES [CODE 'c']` | `oic_dependencies(…)` | Endpoints of each integration |
| `OIC ENVIRONMENT CHECK` | `oic_environment_check()` | As the view `ENVIRONMENT_CHECK` |
| `OIC TRACE 'id' [CROSS INSTANCE]` | `oic_trace('id', cross_instance := true)` | The chain of runs a run belongs to (section 4) |
| `OIC STEPS 'id' [WITH PAYLOAD]` | `oic_steps('id', payload := true)` | The steps of one run (section 4) |
| `OIC FIND 'value' [WINDOW 'w'] [CODE 'c'] [LAST n]` | `oic_find('value', time_window := '8d')` | Runs whose tracking fields hold a document number (section 5) |
| `OIC DOCUMENT 'value' [WINDOW 'w'] [CODE 'c'] [LAST n]` | `oic_document('value', time_window := '8d')` | A document's whole history (section 5) |
| `OIC SNAPSHOT 'name'`, `OIC SNAPSHOTS`, `OIC CHANGES SINCE 'name'` | `oic_snapshots()`, `oic_changes('name')` | Configuration snapshots (section 7) |
| `OIC REFRESH [MONITORING \| CONFIG \| ALL]` | | The next query reads OIC again (section 8) |
| `OIC SESSION STATUS` | `oic_session_status()` | As the view `SESSION_STATUS` |

**Inside OIC projects.** OIC lists what lives in a project apart from everything else. Add `PROJECT 'MY_PROJECT'` to a command, or `project := 'MY_PROJECT'` to a function, to read one project. `'*'` reads every project you may open, one after the other:

```sql
SELECT * FROM oic_errors(project := '*', time_window := '3d');
SELECT * FROM oic_health(project := 'MY_PROJECT');
OIC LOOKUP 'MY_LOOKUP' PROJECT 'MY_PROJECT';
```

It works with `INTEGRATIONS`, `INTEGRATION VERSIONS`, `INSTANCES`, `ERRORS`, `ERROR GROUPS`, `INCIDENTS`, `RECOVERY`, `HEALTH`, `SCHEDULES`, `SCHEDULE HEALTH`, `RUN DURATIONS`, `CONNECTIONS`, `DEPENDENCIES`, `LOOKUPS`, `ENVIRONMENT CHECK`, `FIND` and `DOCUMENT`, and with `LOOKUP` for one named project. The column `PROJECT_CODE` says where a row came from. With `'*'`, `LAST` counts for each project, and projects you have no right to are left out with a warning that names them. `TRACE`, `STEPS` and `INSTANCE` take a run's id and need no project. In `DOCUMENT`, `PROJECT_CODE` is the project the document was found in; its chain may include runs from outside it. With `'*'`, chains are numbered within each project.

Windows: `1h`, `6h`, `1d`, `2d`, `3d`, `8d`, `32d` and `RETENTIONPERIOD`. Note that `window` is a DuckDB keyword, so the functions call it `time_window`. A function joins like any table:

```sql
-- failed runs of one flow in the last 3 days, with the Fusion invoice they were about
SELECT i.instance_id, i.start_time, i.primary_value, a.invoice_id, a.approval_status
FROM oic_instances(time_window := '3d', code := 'AP_INVOICE_IMPORT', status := 'FAILED') i
LEFT JOIN fusion('SELECT invoice_id, invoice_num, approval_status FROM ap_invoices_all
                  WHERE creation_date > SYSDATE - 3') a ON a.invoice_num = i.primary_value;
```

```sql
-- what was changed in the 24 hours before each of today's incidents
SELECT i.incident_key, i.first_seen, a.change_time, a.user_name, a.action, a.object_type, a.object_code
FROM OIC.INCIDENTS i
JOIN OIC.AUDIT a ON a.change_time BETWEEN i.first_seen - INTERVAL 1 DAY AND i.first_seen
ORDER BY i.first_seen, a.change_time DESC;

-- integrations whose average run took twice as long yesterday as in the days before
SELECT integration_code, version,
       avg(avg_seconds) FILTER (WHERE period_start = current_date - 1) AS yesterday,
       avg(avg_seconds) FILTER (WHERE period_start < current_date - 1) AS before
FROM OIC.RUN_DURATIONS
GROUP BY ALL
HAVING yesterday > 2 * before
ORDER BY yesterday DESC;
```

A change shortly before an incident is a lead, not a proven cause.

## 4. One run: chain and steps

**The chain.** `OIC TRACE '<instance id>'` shows a run with its parents up to the first run, and every run they called, in order. Each failed run comes with its error. The chain follows OIC's own parent ids, never times or names, so it is the same from any run in it.

```sql
SELECT * FROM oic_trace('<instance id>') ORDER BY trace_order;
```

**The steps.** `OIC STEPS '<instance id>'` shows what one run did, step by step, from OIC's activity stream:

```sql
OIC STEPS '<instance id>';

-- where it failed: the failed step and the loop and iteration it was in
SELECT step_no, depth, action_type, action_name, iteration, error_message
FROM oic_steps('<instance id>')
WHERE is_error;

-- the slow calls
SELECT action_name, connection_id, start_time, duration_ms
FROM oic_steps('<instance id>')
WHERE action_type = 'INVOKE'
ORDER BY duration_ms DESC;

-- the same by action: how often each call was made and what it took altogether
SELECT action_name, connection_id, count(*) AS calls, count(*) FILTER (WHERE is_error) AS failed,
       sum(duration_ms) AS total_ms, max(duration_ms) AS longest_ms
FROM oic_steps('<instance id>')
WHERE action_type = 'INVOKE' AND milestone LIKE '%-dummy'
GROUP BY ALL
ORDER BY total_ms DESC;
```

`milestone LIKE '%-dummy'` keeps the call itself and leaves out its request and response steps, so nothing is counted twice.

| Column | Meaning |
|---|---|
| `STEP_NO`, `PARENT_STEP`, `DEPTH` | The step's place in the tree: an invoke holds its own request and response steps, and a loop holds its iterations |
| `MILESTONE` | OIC's own code of the step |
| `ACTION_TYPE` | `TRIGGER`, `INVOKE`, `MAP`, `ASSIGN`, `SWITCH`, `ROUTE`, `FOR_EACH`, `SCOPE`, `STITCH`, `LOG`, `STAGE_FILE`, `FAULT_HANDLER`, `FAULT_RETHROW`, `ERROR`, `START`, `END` or `UNKNOWN` |
| `ACTION_NAME` | The name you gave the action in the integration (`exportBulkData`, `ForEachFile`, …) |
| `ITERATION` | The loop iteration the step ran in |
| `START_TIME`, `DURATION_MS` | When the step started (UTC) and how long it took. A call that failed counts until its error. |
| `IS_ERROR` | True for the step that failed, and for the loop, iteration and invoke it is in |
| `ERROR_MESSAGE` | The step's own error. At the step that failed this is its cause, and at the final rethrow it is the message `ERRORS` shows. |
| `ADAPTER`, `CONNECTION_ID` | For an invoke: the adapter and connection it called |
| `ERROR_DETAILS`, `PAYLOAD`, `PAYLOAD_HEADERS` | Empty unless asked for (below) |
| `TRACING_LEVEL`, `DATA_COMPLETE` | The run's tracing level, and whether the whole stream was read |

**What the result may contain.** Action names, times and error messages — an error message may hold business data. OIC also records message data (a mapper's input at Debug tracing, the request of a failed call even at Production); the driver leaves it out unless you ask:

```sql
OIC STEPS '<instance id>' WITH PAYLOAD;
SELECT step_no, action_name, error_details, payload FROM oic_steps('<instance id>', payload := true) WHERE is_error;
```

- A warning then says that the result holds message data. Review it before saving, exporting or sharing.
- Headers known to be harmless (content type, length, date, `opc-request-id`, `Retry-After`, rate limits, …) are shown. Any other header, `Authorization` for example, is shown by its name only, with `[withheld]` for its value.
- A value longer than 64 KB is cut, and a warning says so.
- Steps are read fresh each time and are never cached or logged.

How much OIC records depends on the integration's tracing level: at Production, a successful run shows its steps and times, but little data.

## 5. One document

`OIC FIND 'INV-2026-001234'` finds the runs whose tracking fields (business identifiers) hold a document number, exact matches first:

```sql
SELECT * FROM oic_find('INV-2026-001234', time_window := '8d');
```

OIC searches whole words, so a part of a word is not found. When the whole value matches nothing, the driver also tries its words.

`OIC DOCUMENT 'INV-2026-001234'` gives the document's whole history: every run that holds it, each with its chain of runs and their errors. Chains are numbered by their start (`ATTEMPT_NUMBER`). `DIRECT_MATCH` marks the runs whose own tracking fields hold the value.

```sql
SELECT * FROM oic_document('INV-2026-001234', time_window := '8d') ORDER BY attempt_number, trace_order;
```

Both look at the last 3 days unless you give a window, and read up to 1000 runs. `OIC DOCUMENT` follows up to 20 chains; when there are more, a warning says so.

These work only for integrations that track the document number. When tracking holds only a time or a run id, there is nothing to find.

## 6. Two instances: compare and deploy

Name a second instance with `OIC USE COMPARE '<address>'`, or with the Driver property `oicCompareInstance`. It is signed in through the same browser sign-in. Then:

| View | What it shows |
|---|---|
| `VERSION_DIFF` | Activated integration versions here and there: `ONLY HERE`, `ONLY THERE` |
| `CONNECTION_DIFF` | Connections here and there, one row per setting that differs (`HERE_VALUE`, `THERE_VALUE`) |
| `SCHEDULE_DIFF`, `DEPENDENCY_DIFF` | Schedules and integration endpoints, version with version. When the pairing is not clear, you get one `AMBIGUOUS_VERSION` row. |
| `LOOKUP_DIFF` | Lookups on one side only, or with other columns or another number of rows. Values are not compared (see below). |
| `DEPLOYMENT_CHECK` | After a deployment, refresh or clone: integrations missing there, there but not active, or whose activation failed; versions, connections, schedules and endpoints that differ, and addresses pointing elsewhere. WARNING or INFO only, since environments differ on purpose. Filter with `WHERE integration_code = …`; connection rows belong to no integration, so that filter leaves them out. |

A whole object present on one side only is one row. `INTEGRATIONS`, `INTEGRATION VERSIONS`, `CONNECTIONS`, `DEPENDENCIES`, `SCHEDULES`, `PROJECTS`, `LOOKUPS`, `LOOKUP`, `AGENTS`, `CERTIFICATES`, `ERRORS`, `INSTANCES`, `HEALTH` and `RUN DURATIONS` also take another instance directly: `OIC INTEGRATIONS INSTANCE '<url>'`, or `oic_integrations(instance := '<url>')`. `'@compare'` instead of the address is the instance `OIC USE COMPARE` names:

```sql
-- the errors of both instances side by side
SELECT * FROM oic_errors() UNION ALL SELECT * FROM oic_errors(instance := '@compare') ORDER BY error_time DESC;
```

The rows of one lookup that differ, whatever their order:

```sql
WITH here AS (SELECT row_no, string_agg(column_name || '=' || coalesce(value, ''), ', ' ORDER BY column_name) AS line
              FROM oic_lookup('MY_LOOKUP') GROUP BY row_no),
     there AS (SELECT row_no, string_agg(column_name || '=' || coalesce(value, ''), ', ' ORDER BY column_name) AS line
               FROM oic_lookup('MY_LOOKUP', instance := '@compare') GROUP BY row_no)
SELECT 'ONLY HERE' AS side, line FROM here WHERE line NOT IN (SELECT line FROM there)
UNION ALL
SELECT 'ONLY THERE', line FROM there WHERE line NOT IN (SELECT line FROM here);
```

**A chain across instances.** `OIC TRACE '<id>' CROSS INSTANCE` also follows a tracking field named like *parent* that holds the id of a run in the compared instance. `LINK_TYPE` says which links are OIC's own and which come from a tracking field.

## 7. Snapshots: what a release changed

```sql
OIC SNAPSHOT 'before_26D';        -- before the release
OIC CHANGES SINCE 'before_26D';   -- after it: ADDED, REMOVED, CHANGED
OIC SNAPSHOTS;                    -- the ones kept
```

A snapshot keeps the configuration (active versions, connection settings, schedules, endpoints) in your local workspace. It keeps no runs and no secrets. It is kept only when everything was read. A name used before is replaced, with a warning. `OIC CHANGES SINCE` always reads OIC again.

## 8. Freshness, limits and completeness

- **Cache.** Monitoring answers are kept for 45 seconds, so several views of one moment ask OIC once. Integrations, schedules and connections change seldom and are kept for 10 minutes. `OIC REFRESH` (monitoring), `OIC REFRESH CONFIG` or `OIC REFRESH ALL` makes the next query read OIC again; the sign-in stays. `OIC STEPS`, `OIC SNAPSHOT` and `OIC CHANGES SINCE` always read OIC.
- **How much is read.** OIC gives at most about 1000 runs for one query. For more, narrow the window or the integration. A view reads what it needs once, and a `WHERE` you add filters what came back.
- **`DATA_COMPLETE`** is true only when what was read is enough for the row's conclusion. It is false when a list was cut (`LAST`, or OIC's paging limit), when a read failed, or when a limit of reads was reached; a warning says which. `STATUS UNKNOWN` in `OVERVIEW` means OIC gave too little to say OK.
- **Times** are UTC. A run's start is when it began, not when its schedule queued it.
- **What is counted.** Only activated integrations are listed (except in `INTEGRATION_VERSIONS`), and counts cover the window asked for.
- **Projects.** Views and commands show what lies outside OIC projects, unless you name a project (section 3). The comparisons with another instance, snapshots, `DOCUMENT` and `OVERVIEW` do not look inside projects. Reading runs and errors inside a project follows Oracle's documented filter, but has not been tried on a project with real runs yet.
- **Cancel.** Cancel and the query timeout also stop OIC reads.
- **Speed.** Most views answer in a few seconds. Schedules read one answer per integration, so the first read of `SCHEDULES`, `SCHEDULE_HEALTH`, `RUN_DURATIONS`, `INTEGRATION_VERSIONS` or `DEPLOYMENT_CHECK` can take 10–30 seconds on an instance with many integrations.
- **Who sees what.** OIC decides with your own sign-in. Monitoring needs a monitoring role; schedules, connections, certificates, integration versions and dependencies need read access to the design time. Without the right to read agents or certificates, `HEALTH` gives the rest and a warning.

## 9. Settings

Driver properties (DBeaver: Edit Connection → Driver properties), URL parameters, `-Dofjdbc.<name>` or environment variables:

| Setting | Environment variable | Meaning |
|---|---|---|
| `oicInstance` | `OFJDBC_OIC_INSTANCE` | The OIC instance (address from the browser, or instance URL). Wins over `OIC USE`. |
| `oicCompareInstance` | `OFJDBC_OIC_COMPARE_INSTANCE` | The instance to compare with. Wins over `OIC USE COMPARE`. |

`OFJDBC.DRIVER_SETTINGS` shows which value applies and where it comes from.
