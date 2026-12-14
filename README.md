
<h1 align="center">SQL Developer experience for Oracle Fusion Cloud</h1>

<p align="center">
  <strong>Run SQL queries directly against Oracle Fusion. Free. Open-source.</strong>
</p>

<p align="center">
  <a href="https://github.com/krokozyab/ofjdbc/blob/master/LICENSE.md"><img src="https://img.shields.io/badge/License-MIT-blue.svg?style=for-the-badge&logo=mit" alt="MIT License"></a>
  <a href="https://github.com/krokozyab/ofjdbc/stargazers"><img src="https://img.shields.io/github/stars/krokozyab/ofjdbc?style=for-the-badge" alt="Stars"></a>
  <a href="https://oraclefusionsql.com"><img src="https://img.shields.io/badge/Website-oraclefusionsql.com-orange?style=for-the-badge" alt="Website"></a>
</p>

<p align="center">
  <a href="#-quick-start">Quick Start</a> · 
  <a href="#schemas-fusion-rest-duck-ofjdbc-oic">Schemas</a> · 
  <a href="#duck-workspace-datasets-refresh-history">DUCK Workspace</a> · 
  <a href="#rest-schema-browse-and-query-fusion-rest-resources">REST</a> · 
  <a href="#ready-made-views-schemas-ofjdbc-and-oic">OIC</a> · 
  <a href="#-documentation">Docs</a>
</p>

<!--[![GitHub Downloads](https://img.shields.io/github/downloads/krokozyab/ofjdbc/total?style=for-the-badge&logo=github)](https://github.com/krokozyab/ofjdbc/releases)-->

## The Problem

Oracle Fusion Cloud doesn't allow direct database connections. Developers and consultants are forced to use **OTBI** (limited subject areas, 65K row cap), **BI Publisher** (tiny SQL editor, multi-step process), or **paid third-party tools** — just to run a simple `SELECT` query.

**OFJDBC fixes this.** It's a lightweight JDBC driver that sends standard SQL to Oracle Fusion's BI Publisher service and also reads Fusion's REST resources. Plug it into DBeaver, IntelliJ, or any JDBC-compatible tool — and query Oracle Fusion tables like a normal database.
<p align="center">
  <a href="https://www.youtube.com/watch?v=7HQwmzQriRM">
    <img src="https://img.youtube.com/vi/7HQwmzQriRM/maxresdefault.jpg" alt="OFJDBC Oracle Fusion SQL query tool" width="800">
  </a>
</p>


<p align="center">
  <a href="https://youtu.be/9npf2rTBW-Q">
    <img src="https://img.youtube.com/vi/9npf2rTBW-Q/maxresdefault.jpg" alt="OFJDBC ER Diagrams" width="800">
  </a>
</p>


## ✨ Why OFJDBC

- **A standard JDBC driver** — DBeaver, IntelliJ, any JDBC tool or JVM program. Fusion sits next to your other databases (EBS, PostgreSQL, …) in the same window.
- **Windows, macOS, Linux** — wherever Java runs.
- **Metadata autocomplete** — Fusion tables and columns are cached locally.
- **Keys and ER diagrams** — primary keys from Fusion's own key catalog and foreign keys inferred from Oracle's views, so DBeaver draws ER diagrams and suggests JOIN conditions.
- **Exports** — whatever your client offers (DBeaver: CSV, Excel, JSON, Parquet, …), and `#d COPY` straight to Parquet or CSV.
- **Pipelines and code** — any JVM job (Airflow, NiFi, Talend, your own Java/Kotlin) runs the same SQL.
- **Ready-made views** — failed and hanging scheduled processes, approvals, setup checks, environment comparisons, and Oracle Integration monitoring as views in DBeaver's tree.
- **AI** — the [ofrag](https://github.com/krokozyab/ofrag) MCP server lets Claude, OpenAI or Gemini query Fusion through it.

## 🚀 Quick Start

### 1. Download the JAR
Get the latest `orfujdbc-x.x.jar` from [Releases](https://github.com/krokozyab/ofjdbc/releases).

### 2. Upload the BI Publisher Reports
You need permission to upload to the BI Publisher catalog, or help from your Fusion administrator.

Download the four files and upload them to `/Shared Folders/Custom/Financials` in your Oracle Fusion instance (Catalog → **Upload**), data models first:

1. [DM_ARB.xdmz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/DM_ARB.xdmz)
2. [DM_ARB2_V3.xdmz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/DM_ARB2_V3.xdmz)
3. [RP_ARB.xdoz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/RP_ARB.xdoz)
4. [RP_ARB2_V3.xdoz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/RP_ARB2_V3.xdoz)

The driver uses `DM_ARB2_V3` by itself: wide tables and large results come back several times faster with far less network traffic, and a query may be longer than 32 KB. `DM_ARB` covers the few queries the newer model cannot take and older driver versions. `CHECK SETUP` (step 5) shows what the driver finds.

Using another folder? Name it in the URL (step 3), and point each report to the data model in that folder (open the report → **Edit** → data model). Each report names its data model by a fixed path in `/Custom/Financials`: otherwise it keeps reading the one there, or fails when there is none.

### 3. Connect
In DBeaver, create a JDBC driver, add the downloaded JAR under Libraries, then enter the driver class and connection URL below.

| Setting | Value |
|---|---|
| **JDBC URL** | `jdbc:wsdl://<host>/Custom/Financials` — the catalog folder you uploaded the reports to (`jdbc:wsdl://<host>` alone means `/Custom/Financials`). The long form `jdbc:wsdl://<host>/xmlpserver/services/ExternalReportWSSService?WSDL:/Custom/Financials/RP_ARB.xdo` keeps working. |
| **Driver Class** | `my.jdbc.wsdl_driver.WsdlDriver` |
| **Authentication** | Fusion Username & Password, Browser SSO with MFA (`?authType=BROWSER`), **or** OAuth 2.0 client credentials for headless jobs (`?authType=OAUTH`, see [OAuth](docs/environment-variables.md#oauth-authentication)) |

### 4. Query

```sql
SELECT * FROM FUSION.GL_LEDGERS FETCH FIRST 10 ROWS ONLY;
```

### 5. Something not working?
Run `CHECK SETUP` in the SQL editor. It answers with one row per step — the driver JAR your tool loaded, the server, the login, the reports in the folder and a test query — each OK, WARNING or FAILED with what to do. `HELP` lists every driver command with an example to copy.

<p align="center">
  <img src="pics/formatted_sql.png" alt="OFJDBC — SQL queries in DBeaver against Oracle Fusion" width="700"/>
</p>

👉 [**Full Setup Guide with Screenshots**](docs/setup_guide.md)  
🔐 [**SSO Browser Authentication**](docs/sso_authentication.md)

## Schemas: FUSION, REST, DUCK, OFJDBC, OIC

| Schema | What it gives you | SQL |
|---|---|---|
| `FUSION` | Live Fusion tables and views through BI Publisher | Oracle SQL |
| `REST` | Fusion REST resources presented as tables (Financials and SCM by default; HCM, CRM in `REST_HCM`, `REST_CRM` on request) | DuckDB SQL; supported filters are sent to REST |
| `DUCK` | Local tables, saved results and file analysis | DuckDB SQL |
| `OFJDBC` | The driver's ready-made views: scheduled processes, approvals, setup checks, environment comparison ([below](#ready-made-views-schemas-ofjdbc-and-oic)) | DuckDB SQL |
| `OIC` | Oracle Integration monitoring as views, shown once an instance is named ([below](#ready-made-views-schemas-ofjdbc-and-oic)) | DuckDB SQL |

> Fusion, REST, OFJDBC and OIC are read-only. DUCK tables are local and writable.
> Unqualified table names go to Fusion, regardless of the schema selected in DBeaver.

`FUSION.AP_INVOICES_ALL` and `REST.invoices` are different interfaces to the same application: column names, the set of rows and fields you get, and what your roles let you read can differ.

## 🔧 Key Features

**Standard JDBC Driver** — Not a standalone app, but a real JDBC driver. Use it anywhere JDBC works: DBeaver, IntelliJ DataGrip, Apache Airflow, custom Java/Kotlin apps, ETL platforms.

**Smart Metadata Cache** — Local DuckDB-based cache of Oracle Fusion metadata for autocomplete, syntax highlighting, and table/column discovery. Cached metadata avoids repeated requests to Fusion.

**SSO, MFA & OAuth** — Browser-based Single Sign-On with MFA support: add `?authType=BROWSER` to your JDBC URL and authenticate through your corporate identity provider. For ETL jobs and schedulers without a browser, `?authType=OAUTH` gets an OAuth 2.0 token with client credentials, caches it and renews it automatically; custom providers (e.g. a vault) plug in via `oauthProviderClass`. See [OAuth Authentication](docs/environment-variables.md#oauth-authentication).

**Automatic Pagination** — Handles large datasets transparently by injecting `FETCH FIRST` clauses. No manual pagination needed.

**`FUSION` Schema in the Tree** — All objects appear under the schema `FUSION` (Tables, Views, Indexes, …). Generated SQL uses `FUSION.TABLE` names, which Fusion accepts — secured HR views included.

**`DUCK` Schema — Embedded DuckDB Workspace** — A local DuckDB 2.0 database next to Fusion: run local joins, aggregates and repeated analysis without another Fusion request. Import Fusion data with one statement; types are inferred using Fusion metadata — codes keep their leading zeros and Oracle `DATE` keeps its time ([details](docs/duck_workspace.md#1-basics)):

```sql
CREATE TABLE DUCK.je AS
SELECT je_header_id, currency_code, running_total_dr
FROM FUSION.GL_JE_HEADERS
WHERE ledger_id = 300000000100001; -- replace with your ledger ID

SELECT currency_code, SUM(running_total_dr)
FROM DUCK.je
GROUP BY currency_code;
```

One query can also mix both: `UNION` branches and parenthesized subqueries that read only `FUSION.*` tables are read from Fusion, and the whole query runs locally. Keep the Fusion part filtered. When the query has a row limit — its own `LIMIT`, or the result set size DBeaver sets — and the part reads plain Fusion columns, only the pages the query needs are read (the first 200 rows of a join in about a second instead of the whole table); otherwise the part is read in full:

```sql
SELECT l.*, f.enabled_flag
  FROM DUCK.gcc l
  JOIN (SELECT code_combination_id, enabled_flag FROM FUSION.GL_CODE_COMBINATIONS
         WHERE segment2 = '1110') f ON f.code_combination_id = l.code_combination_id;
```

**Live views.** A view in DUCK can read Fusion or REST: it keeps no copy, and every query of it reads the source again, with column types from the Fusion dictionary or the REST description. Put the filters inside the view ([details](docs/duck_workspace.md#3-mixed-queries-and-the-next-result-page)):

```sql
CREATE VIEW DUCK.open_invoices AS
  SELECT invoice_id, invoice_num, invoice_amount FROM ap_invoices_all WHERE payment_status_flag = 'N';

CREATE VIEW DUCK.big_invoices AS
  SELECT InvoiceId, InvoiceNumber, InvoiceAmount FROM REST.invoices WHERE InvoiceAmount > 1000;
```

**Fusion SQL and driver commands inside DuckDB queries.** `fusion('<Oracle SQL>')` returns the rows of a Fusion query, and every consultant command below is a table too — `lookup('…')`, `profile('…')`, `ess_requests(…)`, `user_access('…')`, … — to filter, join or export. With connections to two environments open in the same tool, `host := '…'` reads the other one, so one query compares them:

```sql
SELECT * FROM ess_requests(job := 'ImportPayables%', last := 200) WHERE state = 'ERROR';
SELECT * FROM lookup('YES_NO', host := 'test') EXCEPT SELECT * FROM lookup('YES_NO');
```

A statement prefixed with `#d` (or `#duck`) runs in DuckDB as written — its full SQL dialect and functions, CSV, Parquet, JSON and Excel files, `COPY`, `SUMMARIZE`:

```sql
#d SUMMARIZE DUCK.je
#d CREATE TABLE DUCK.excel_list AS SELECT * FROM read_csv('~/Downloads/list.csv')
#d COPY DUCK.je TO '~/je.parquet'
```

The workspace `~/.ofjdbc/duck.duckdb` is shared by all your Fusion connections, so data imported from DEV, TEST and PROD can be compared in one query. Set `?duckDb=<file>` to use another file, or `:memory:` for none.

**Consultant Commands** — Run these in the SQL editor like any query:

| Command | Result |
|---|---|
| `HELP ['word']` | Every driver command with its syntax, what it does and an example to copy; `HELP DUCK`, `HELP REST`, `HELP JOIN KEYS` show one area or command. |
| `CHECK SETUP` | What the connection finds: driver JAR, server, login, the reports in the folder and a test query, each OK / WARNING / FAILED with what to do. |
| `FIND FUSION TABLE 'GL_JE%'` | Tables and views whose name or description matches the pattern (`'%journal%'` searches descriptions). Answered from the local cache in milliseconds. |
| `FIND FUSION COLUMN 'INVOICE_NUM'` | Tables and views having a matching column (`'%invoice number%'` searches column descriptions), with type, width and description. |
| `JOIN KEYS AP_INVOICES_ALL [AP_INVOICE_LINES_ALL]` | How tables join, learned from Oracle's own view definitions (all `FND_VIEWS`): join condition, number of views using it, example views. For two tables with no key of their own it finds paths through up to two intermediate tables. |
| `CLEAR METADATA CACHE` | Empties the local metadata cache (tables, columns, keys, join index) so it is read again from Fusion; refresh the connection afterwards. DUCK tables and history stay. |
| `LOOKUP 'INVOICE TYPE'` | Values of a lookup type (code, meaning, description, enabled, dates); suggests similar type names when nothing matches. |
| `ESS REQUESTS ['ImportPayables%'] [LAST 20]` | Latest ESS requests (job, decoded state, submitter, start/end, elapsed, error message); `ESS REQUEST 1234567` shows one request with its parameters, properties and child requests; `TIMELINE ESS 1234567` the request and all requests below it in time order. |
| `USER ACCESS 'john.smith'` | A user's account, roles (job/abstract/data, how provisioned) and data access (business units, ledgers, …). |
| `ORG STRUCTURE ['AT%']` | Business units with their primary ledger (currency, chart of accounts) and legal entity, then ledgers and legal entities without a business unit. |
| `VALUESET XX_COMPANY` | Values of an independent/dependent value set, or the validation SQL of a table-validated one. |
| `PROFILE '%DATE%FORMAT%'` | Profile option values at site, product and user level. |
| `EXPLAIN FUSION VIEW FND_CURRENCIES_ACTIVE_V` | Objects the view reads, the join keys between them and single-object filters, read from the full view text. |
| `DESCRIBE FLEXFIELD AP_INVOICES_ALL` | Segment → column mapping (`ATTRIBUTE1..N` / `SEGMENT1..N`) of the descriptive or key flexfields of a table, with contexts/structures, required flags and value sets. |

**Troubleshooting and Configuration Commands** — For support engineers: why an import failed, what a process logged, who changed a record, which approvals are stuck, how the instance is configured. Every rule, column and message is in the [reference](docs/support_commands.md).

| Command | Result |
|---|---|
| `IMPORT ERRORS 1234567 [FOR AP]` | Rows an import rejected and why, one row per error in the same columns for 17 interfaces: Payables invoices, AutoInvoice, journals, suppliers, customers, purchase orders, receipts, items, bank statements, inventory, cycle counts, shipping, asset mass additions, project costs, intercompany, leases, card statements. The import is recognized from the request's jobs; without an id, the errors now in the interfaces. |
| `ESS LOG 1234567 [OUT \| ALL]` | The log (or output) files of a scheduled process and its child requests, one row per line — search them with `SELECT … FROM ess_log(1234567) WHERE text ILIKE '%ORA-%'`. |
| `TIMELINE ESS 1234567` | A request and every request below it in time order: submitted, scheduled, started (and how long it waited), ended with state, duration and message. |
| `AUDIT POZ_SUPPLIERS DAYS 30` | Who changed what and when, from Fusion's audit history: one row per changed attribute with old and new value, table and column, user, time (UTC). Name a table, or an audited object to include its child objects; `FROM '…' TO '…'` (up to a year), `USER 'login'`. `AUDIT OBJECTS ['supplier']` lists what is audited. |
| `APPROVAL TASKS ['Invoice'] [WITH ASSIGNEES]` | Approval tasks waiting for an approver (or `ERRORED`, `ALERTED`, `COMPLETED`, …), newest first, with the days each has waited and who has it; `APPROVAL TASK 1234567` shows one. |
| `FEATURES ['payables']` | Opt-in features: the enabled ones, or those whose code or name matches, with the options chosen. |
| `BUSINESS EVENTS ['invoice']` | ERP business events: the enabled ones, or those matching — an integration waiting for an event that is off never hears of it. |
| `ENDPOINTS ['payment']` | Topology endpoints of applications, modules and third-party applications: those set, or those matching. |
| `FLEXFIELD DEPLOYMENT ['AP_INVOICES']` | Descriptive and extensible flexfields not deployed (or matching), with the deployment status and error. |

Every command is also a table in DUCK queries — `import_errors(request_id := 1234567)`, `audit_history('POZ_SUPPLIERS', days := 30)`, `approval_tasks(keyword := 'Invoice')`, `features(pattern := 'payables', host := 'test')` — to filter, join, keep or compare environments.

**Errors That Say What to Do** — A report missing from the folder in the URL names the folder and the files to check instead of a bare HTTP 500. `ORA-00942` lists the tables of your query, which names are known and which look like a known one (`AP_INVOCES_ALL` → did you mean `AP_INVOICES_ALL`?); `ORA-00904` offers the column you probably meant (`AI.INVOICE_NUM`) or the table of your query that has it.

**Query Profiler** — Add `?profile=true` to the JDBC URL and every fetched page reports its telemetry in the IDE's Output panel: SOAP round trip vs download and parse time, payload size, whether the page was read completely, and the exact SQL sent. See [Query Profiler](docs/environment-variables.md#query-profiler-ofjdbc_profile).

**Runs Locally** — The driver runs on your computer and connects directly to your Fusion instance. No third-party relay, no SaaS intermediary.

## DUCK Workspace: Datasets, Refresh, History

The `DUCK` schema remembers where each imported table came from, can bring it up to date, keeps your past results, and compares versions of a table. Everything is a plain SQL statement, and the answers come back as ordinary result sets. **Every rule, limit and message is in the [DUCK Workspace Reference](docs/duck_workspace.md).**

| I want to… | Use | Section |
|---|---|---|
| Read only the Fusion rows for a list I have locally | `… WHERE col IN (SELECT col FROM DUCK.ids)` | [Filter Fusion by a list](#filter-fusion-by-a-list-kept-in-duck) |
| See current Fusion or REST data under a DUCK name, without copying it | `CREATE VIEW DUCK.x AS SELECT … FROM …` | [Views that read Fusion and REST](docs/duck_workspace.md#3-mixed-queries-and-the-next-result-page) |
| Filter, join or export a command's result; compare DEV with TEST in one query | `lookup('…')`, `ess_requests(…)`, `fusion('…', host := 'test')` | [Commands as tables](docs/duck_workspace.md#3-mixed-queries-and-the-next-result-page) |
| Save a big Fusion result to a file | `#d COPY (SELECT … FROM FUSION.x) TO 'f.parquet'` | [Export](#export-to-parquet-or-csv) |
| See which tables came from which environment, and refresh them | `DUCK TABLES`, `REFRESH DUCK.x` | [Datasets](#datasets-where-a-table-came-from-and-refresh) |
| Get a table with names instead of ids and codes | `… DECODE FLEXFIELDS, NAMES, ACCOUNTS, LOOKUP …` | [Readable imports](#readable-imports-decode) |
| Find how two tables join, or the path between two that share no key | `JOIN KEYS A B` | [JOIN KEYS](#find-how-two-tables-join-join-keys) |
| Compare a setup table before and after a patch, or DEV with PROD | `SNAPSHOT`, `DIFF` | [Snapshots and DIFF](#snapshots-and-diff-see-what-a-patch-changed) |
| Look at yesterday's slow result without asking Fusion again | `HISTORY` (with `?history=true`) | [History](#history-look-at-a-result-again-without-fusion) |
| Roll back a local change | `?duckTransactions=true`, then Rollback in your client | [Transactions](#transactions) |

### Filter Fusion by a list kept in DUCK

Put the keys in a DUCK table (typed in, `read_csv` from a file, an earlier import) and use them in the Fusion filter:

```sql
SELECT f.* FROM (
  SELECT invoice_id, invoice_num, invoice_amount FROM FUSION.AP_INVOICES_ALL
   WHERE invoice_num IN (SELECT invoice_num FROM DUCK.ids)
) f;
```

The driver runs the subquery in DuckDB and sends its values to Fusion, so Fusion reads only those rows. The subquery must select one column, read only DUCK tables and not refer to the outer query; `NOT IN` is not supported; a list too long for one Fusion query is refused before Fusion is asked — import the Fusion rows and join them locally instead.

### Export to Parquet or CSV

A `#d` statement can read Fusion in a parenthesized subquery and write the result straight to a file, with no table in the workspace:

```sql
#d COPY (SELECT * FROM FUSION.GL_JE_LINES WHERE period_name = 'Oct-26') TO 'gl_oct.parquet' (FORMAT PARQUET);
#d COPY (SELECT * FROM FUSION.AP_INVOICES_ALL WHERE invoice_date > DATE '2026-01-01') TO 'ap.csv' (FORMAT CSV, HEADER);
```

### Datasets: where a table came from, and REFRESH

Three different things are called refresh:

| Action | What changes |
|---|---|
| Refresh the Navigator (F5) | Reloads the object tree |
| `REFRESH REST invoices` | Reloads the resource description, not its rows |
| `REFRESH DUCK.inv` | Reloads a saved local dataset |

Every import — from Fusion or from `REST` — is registered in the workspace with the Fusion host, the user, the source SQL, the time and row count. `DUCK TABLES` lists them (the workspace is shared by all environments, so this is what tells DEV from PROD). `REFRESH DUCK.x` reloads a table from its source and swaps it in one step — a failed load leaves the old data; a table imported from another host is refused.

> Incremental refresh is available for supported Fusion SQL imports. REST and mixed-source imports are refreshed in full.

```sql
REFRESH DUCK.ap_invoices KEY (invoice_id) SINCE (last_update_date);          -- remembered afterwards
REFRESH DUCK.ap_invoices OVERLAP '1 day';                                    -- re-read the last day too
REFRESH DUCK.ap_invoices FULL;                                               -- reload everything, keep KEY/SINCE
```

A delta reads the rows changed since the last refresh and merges them by key. It does not notice rows deleted in Fusion or rows that no longer match the source's `WHERE` (each incremental refresh says so) — reload those with `FULL`. A source whose rows are already limited or combined (`FETCH FIRST`, `ROWNUM`, `GROUP BY`, `DISTINCT`, `UNION`, …) is refused for an incremental refresh, because a delta could miss changes; `FULL` still reloads it.

### Readable imports: `DECODE`

End an import with `DECODE` and the new table gets extra columns to the right of the imported ones:

```sql
CREATE TABLE DUCK.inv AS
  SELECT invoice_id, invoice_type_lookup_code, vendor_id, org_id, attribute_category, attribute1, attribute2
    FROM ap_invoices_all WHERE invoice_date > DATE '2026-01-01'
  DECODE FLEXFIELDS, NAMES, LOOKUP invoice_type_lookup_code AS 'INVOICE TYPE';
```

- `LOOKUP col AS 'TYPE'` adds `col_meaning` with the meaning of each lookup code.
- `NAMES` adds names for the ids it knows — `VENDOR_ID` → `vendor_name`, `ORG_ID`/`BU_ID` → `business_unit`, `LEDGER_ID` → `ledger_name`, `PARTY_ID` → `party_name`, `CUST_ACCOUNT_ID` → `account_number`, `PERSON_ID` → `person_name`, `INVENTORY_ITEM_ID` → `item_number`.
- `ACCOUNTS` adds the account combination for each `…CODE_COMBINATION_ID` / `…_CCID` column (`dist_code_combination_id` → `dist_account`, e.g. `01-4100-000`).
- `FLEXFIELDS` adds a column per descriptive flexfield segment, filled from its `ATTRIBUTEn` column in the rows of its context — include `ATTRIBUTE_CATEGORY`. For a join, name the table: `DECODE FLEXFIELDS OF h`.

Each decoder is optional: if one cannot run, the import stands and a warning says why. `REFRESH` decodes the new rows again. `DECODE` works with `CREATE TABLE`, not `INSERT`.

### Find how two tables join: `JOIN KEYS`

Fusion tables carry no foreign keys you can query, but Oracle's own views show how they relate. The driver reads every `FND_VIEWS` text once and keeps the joins it finds:

```sql
JOIN KEYS AP_INVOICES_ALL                              -- everything it joins to, most used first
JOIN KEYS AP_INVOICES_ALL AP_INVOICE_LINES_ALL         -- the key between two tables
JOIN KEYS AP_INVOICES_ALL GL_JE_LINES                  -- no direct key: paths through one or two tables
-- AP_INVOICES_ALL → AP_INVOICE_DISTRIBUTIONS_ALL → GL_CODE_COMBINATIONS → GL_JE_LINES
```

A path is a hint taken from how Oracle's views join, not a guarantee of a correct join: check the cardinality before you build a report on it.

**Keys in DBeaver.** The same index gives your tools foreign keys: a join whose one side is that table's whole primary key (read from Fusion's `FND_PRIMARY_KEYS`), used by a view without a constant filter (or with the child's column named as the key's), becomes a key named `INF_<parent>_…`. Tables no view joins (`XLA_AE_HEADERS` → `XLA_EVENTS`) get keys from column names within one module, named `NAM_<parent>_…`; `?nameMatchedForeignKeys=false` turns only those off. DBeaver shows them under Foreign Keys and References, draws them in ER diagrams and offers the JOIN condition right after `ON`. The driver builds the index once in the background after a new installation or an update; refresh the table when it is done. `?inferredForeignKeys=false` turns them off. Details: [inferred foreign keys](docs/duck_workspace.md#11-join-keys-and-join-paths).

### Snapshots and DIFF: see what a patch changed

Fusion keeps no history of most setup data (profile options, lookups, value sets, approval rules). Take a snapshot of a DUCK table before a quarterly update or a P2T refresh and compare after:

```sql
SNAPSHOT DUCK.profile_options LABEL 'before 26D';
REFRESH DUCK.profile_options SNAPSHOT;                       -- snapshot, then reload
DIFF DUCK.profile_options KEY (profile_option_name, level_value);                        -- latest snapshot vs now
DIFF DUCK.profile_options KEY (…) BETWEEN LABEL 'before 26D' AND LABEL 'after 26D';
DIFF DUCK.lookups_prod WITH DUCK.lookups_test KEY (lookup_type, lookup_code);            -- two environments
```

`DIFF` returns one row per added or removed key and one per changed column (`CHANGE`, the key columns, `COLUMN_NAME`, `OLD_VALUE`, `NEW_VALUE`). The key must identify a row: repeated key values are refused.

### History: look at a result again without Fusion

With `?history=true` the rows of every Fusion query you run are also kept in the workspace: `HISTORY` lists them, `HISTORY SHOW 12` returns the rows, `HISTORY KEEP 12 AS DUCK.invoices_oct [DECODE …]` turns an entry into a typed table, `HISTORY CLEAR` empties it. Off by default; `?historyMaxRows=` caps the total (default 1,000,000 rows).

> History contains only the rows actually fetched; check `COMPLETE` before treating it as a full result.

### Transactions

DUCK statements commit at once by default. Rollback of local edits requires `duckTransactions=true` (URL parameter or connection property); then Auto-commit, Commit and Rollback in your client apply to DUCK tables. `REFRESH` and imports are all or nothing either way. [Why this default](docs/duck_workspace.md#2-transactions).

## REST Schema: Browse and Query Fusion REST Resources

The `REST` schema shows the REST resources of your Fusion (`invoices`, `suppliers`, `ledgersLOV`, …) as tables, with their attributes as columns — type, size, mandatory, and the title as the column comment. The driver only reads; it never changes anything through REST. **Every rule, limit and message is in the [REST Schema Reference](docs/rest_schema.md).**

By default `REST` is the Financials and Supply Chain API (`fscmRestApi`, which also holds most Common Features: lookups, value sets, setup tasks, …). Set `restApi` to see other families: `restApi=fscmRestApi,hcmRestApi` adds HCM as schema `REST_HCM`, `restApi=all` adds HCM and CRM (`REST_CRM`). A query may read several: `… FROM REST.invoices i JOIN REST_HCM.workers w ON …`. `REST APIS` shows which families your instance and user can read. [API families](docs/rest_schema.md#1-basics).

| You do | What you get |
|---|---|
| Expand `REST` → Tables | all resources of the API (the first time takes a few seconds, then it is remembered) |
| Expand a resource → Columns | its attributes, primary key and child resources |
| `REST RESOURCES ['inv']` | the resources of every REST schema whose name contains the word (or matches a `%`/`_` pattern) |
| `REST APIS` | the API families of your instance: connected, available or not available to your user |
| `DESCRIBE REST invoices` | attributes with type, size, mandatory, queryable, updatable, LOV and key, then child resources and finders |
| `REFRESH REST invoices` / `REFRESH REST RESOURCES` | reads the description or the list again |

### Query a resource with SQL

```sql
SELECT InvoiceNumber, InvoiceAmount FROM REST.invoices WHERE InvoiceAmount > 1000 AND InvoiceCurrency = 'EUR' LIMIT 50;
SELECT r.InvoiceNumber, d.tag FROM REST.invoices r JOIN DUCK.tags d ON d.id = r.InvoiceId;
CREATE TABLE DUCK.inv AS SELECT * FROM REST.invoices WHERE InvoiceDate >= DATE '2024-01-01';
```

A resource behaves like any table: filter it, join it with `DUCK` tables and `FUSION` queries, aggregate it, keep it in DUCK. The whole `WHERE` is always honoured; conditions on queryable attributes — comparisons, `IN`, `IS [NOT] NULL`, `LIKE` — make the read faster, also in a join (qualify the columns with the resource's alias there). Joined to a small DUCK table on a queryable attribute, a resource is read only for that table's keys.

REST is much slower than SQL, so filter what you read — or import it once with `CREATE TABLE DUCK.x AS …` and query the copy. The driver stops the read if it exceeds the configured row limit (`restMaxRows`, default 50,000).

### Child resources

Child resources (an invoice's lines, a line's distributions, flexfields, attachments) are tables named by their path — `invoices__invoiceLines`, `invoices__invoiceLines__invoiceDistributions` — and start with the keys of their parents (`__parent_InvoiceId`, …). They are always read for the parents you name. Opening a child table without a parent filter returns an explanation; use the SQL below:

```sql
-- parents in the WHERE
SELECT * FROM REST.invoices__invoiceLines WHERE __parent_InvoiceId IN (300000000200001, 300000000200002);
-- parents from a DUCK table, another REST resource or a FUSION subquery; LEFT JOIN keeps parents without lines
SELECT p.InvoiceId, l.LineNumber, l.LineAmount
FROM DUCK.selected_invoices p
LEFT JOIN REST.invoices__invoiceLines l ON l.__parent_InvoiceId = p.InvoiceId;
```

Children are fetched in batches where supported; speed depends on the resource and data volume. `restMaxParents` and `restMaxRequests` keep a statement from running away.

### Child resources in the navigator

The navigator cannot put tables inside a table, so child tables are listed next to their resource:

1. Expand the resource, e.g. `REST` → `invoices` → Columns (or run `DESCRIBE REST invoices`).
2. Refresh the table list of `REST` (F5).
3. The child tables appear right below it, with their keys and a foreign key to the level above:

```text
REST
└── Tables
    ├── invoices                                       comment: Invoices; children: …, invoiceLines, invoiceLines/invoiceDistributions, …
    ├── invoices__invoiceLines                         comment: child of invoices
    │   ├── Keys         invoices__invoiceLines_PK (__parent_InvoiceId, LineNumber)
    │   └── Foreign Keys __parent_InvoiceId → invoices.InvoiceId
    └── invoices__invoiceLines__invoiceDistributions   comment: child of invoices/invoiceLines
```

### Finders

Some resources are read only through a finder (as in the Fusion UI's search), and a finder may require parameters. `DESCRIBE REST FINDER` lists the parameters, marks the required ones `REQUIRED = Y` and ends with a call to copy; `REST_FIND` runs it:

```sql
DESCRIBE REST FINDER ledgerBalances AccountGroupBalanceFinder;
SELECT * FROM REST_FIND('ledgerBalances', 'AccountGroupBalanceFinder',
    ledgerName := 'Vision Operations', accountGroupName := 'Cash', accountName := 'Cash',
    accountingPeriod := 'Jan-24', currency := 'USD');
```

A plain `SELECT` on a resource that needs a finder fails with the finders to use and an example. The driver checks a call before sending it — missing required parameters, unknown names and values of the wrong type are reported. The result joins, aggregates and imports like any table.

### Settings

URL parameter, connection property `ofjdbc.<name>`, `-Dofjdbc.<name>` or environment variable:

| Setting | Default | Meaning |
|---|---|---|
| `rest` | `true` | `false` hides the `REST` schemas |
| `restApi` | `fscmRestApi` | the API families: one, a list (`fscmRestApi,hcmRestApi`) or `all` |
| `restVersion` | `latest` | the API version |
| `restMaxRows` | `50000` | most rows one statement may read |
| `restMaxParents` | `200` | most parents a child table is read for in one statement |
| `restMaxRequests` | `2000` | most REST requests one statement may make for child tables or for the keys of a join |
| `restMaxKeys` | `1000` | most keys of a DUCK table a join sends to a REST resource; with more it is read without them |

REST uses the connection's own sign-in; which resources a user may read is decided by their Fusion roles. A resource can show its description and still refuse its rows (`403`) — the message then says that a role is missing.

## Ready-Made Views: Schemas OFJDBC and OIC

**`OFJDBC` — the driver's tools as views.** Open them in DBeaver's navigator like any table, filter them with `WHERE`, join them with your data. Nothing to install, no SQL needed:

| Area | Views |
|---|---|
| Scheduled processes | `ESS_REQUESTS`, `ESS_ERRORS`, `ESS_RUNNING`, `ESS_LONG_RUNNING`, `ESS_WAITING`, `ESS_STATISTICS`, `IMPORT_ERRORS` |
| Setup | `FEATURES`, `BUSINESS_EVENTS`, `ENDPOINTS`, `FLEXFIELD_DEPLOYMENT`, `ACCOUNTING_PERIODS`, `LOCKED_USERS`, `APPROVAL_TASKS`, `APPROVAL_ERRORS` |
| What needs a look now | `HEALTH_CHECK`: failed and hanging requests, overdue waiting ones, approval errors, flexfields not deployed, closed periods — one row per check |
| Two environments | `DIFF_FEATURES`, `DIFF_BUSINESS_EVENTS`, `DIFF_FLEXFIELDS`, `DIFF_ENDPOINTS` against the environment the setting `compareHost` names |
| The driver itself | `DRIVER_SETTINGS`, `CACHE_STATUS`, `FOREIGN_KEYS`, `JOIN_KEYS`, `COMMANDS`, `CONNECTIONS` |

Every view and what it reads: [Schema OFJDBC](docs/duck_workspace.md#15-schema-ofjdbc-ready-made-views).

**`OIC` — Oracle Integration monitoring.** Copy the Oracle Integration address from your browser and run `OIC USE '<address>'` once. Schema `OIC` then shows the instance of your Fusion environment as views. The first query opens the OIC sign-in, which is reused after that. The driver only reads; nothing in OIC is changed.

| I want to… | Use |
|---|---|
| See what is wrong right now | `OIC.OVERVIEW`, `HEALTH`, `ERRORS`, `ERROR_GROUPS`, `INCIDENTS`, `SCHEDULE_HEALTH`, `SILENT_FAILURES` |
| See where one run failed, step by step | `OIC STEPS '<instance id>'` — every action with its type, name, loop iteration, time and error; message data only `WITH PAYLOAD` |
| Follow a run's chain of parents and children | `OIC TRACE '<instance id>'` |
| Find a document in any integration | `OIC FIND 'INV-001'`, `OIC DOCUMENT 'INV-001'`, `RECOVERY` |
| Compare two instances after a deployment | `OIC USE COMPARE '<address>'`, then `DEPLOYMENT_CHECK` and the `_DIFF` views |
| See what a release changed | `OIC SNAPSHOT 'before'`, later `OIC CHANGES SINCE 'before'` |

```sql
SELECT step_no, action_type, action_name, iteration, error_message
FROM oic_steps('<instance id>') WHERE is_error;
```

Every view, command and limit: [**OIC Reference**](docs/oic.md).

## 🌐 Ecosystem

Two ways into the same data: a JDBC driver for the JVM world, and an Oracle Net endpoint for everything that speaks to an Oracle database.

```
┌────────────────────────────────────────────────────────────┐
│                       AI / LLM Layer                       │
│       ofrag — MCP Server for Claude, Gemini, any LLM       │
│    Semantic search · SQL validation · Natural language     │
├────────────────────────────────────────────────────────────┤
│                     Data Access Layer                      │
├──────────────────────────┬─────────────────────────────────┤
│ OFJDBC (JDBC)            │ oratofusionproxy (Oracle Net)   │
│ JVM, DBeaver, Airflow,   │ SQL Developer, Excel,           │
│ any JDBC tool            │ Power BI, sqlplus, dblink       │
├──────────────────────────┴─────────────────────────────────┤
│                    Oracle Fusion Cloud                     │
│      BI Publisher SOAP services · REST API (OFJDBC)        │
└────────────────────────────────────────────────────────────┘
```

| Project | What it does | Link |
|---|---|---|
| **OFJDBC** | JDBC driver — SQL over BI Publisher and Fusion REST resources, from DBeaver, IntelliJ, JVM apps | [GitHub](https://github.com/krokozyab/ofjdbc) |
| **QExcel** | Oracle Fusion Cloud data in Excel tables and formulas | [GitHub](https://github.com/krokozyab/qexcel) |
| **ofrag** | MCP server for Oracle Fusion — metadata discovery, SQL validation, live queries, setup knowledge, and diagnostics for AI assistants | [GitHub](https://github.com/krokozyab/ofrag) |
| **oratofusionproxy** | Oracle Net/TNS proxy — Fusion as a real Oracle database for SQL Developer, Excel, Power BI and `dblink` from EBS | [GitHub](https://github.com/krokozyab/oracle-fusion-tns-proxy) |


## 💡 Use Cases

**Ad-hoc troubleshooting** — Query `GL_JE_HEADERS`, `AP_INVOICES_ALL`, `AR_PAYMENT_SCHEDULES_ALL` directly without creating OTBI reports or BI Publisher data models. Check failed ESS jobs, a user's roles and data access, or flexfield mappings with one-line [consultant commands](#-key-features).

**Local analysis** — Pull a filtered slice of Fusion into the `DUCK` schema once, then join, aggregate and re-query it without another round trip — or export it to Parquet/CSV with `#d COPY`.

**Data warehouse exports** — Build automated ETL pipelines with Airflow or NiFi. Export to Parquet, load into S3/BigQuery/Snowflake.

**AI-powered analysis** — Combine with [ofrag](https://github.com/krokozyab/ofrag) to let AI agents query Oracle Fusion in natural language. The AI discovers tables semantically, validates SQL locally, and executes against Fusion.

**EBS → Fusion migration** — Open EBS (native Oracle JDBC) and Fusion (OFJDBC) side by side in the same DBeaver workspace. Compare data, validate mappings, reconcile record counts — all without switching tools.

**Cross-environment comparison** — Connect to DEV, SIT, UAT, PROD from the same DBeaver workspace, or import each into the shared `DUCK` workspace and diff them in a single query.

**Integration support** — See which Oracle Integration flows failed, where a run broke step by step, and whether the document reached Fusion — in the same SQL editor as the Fusion data ([OIC Reference](docs/oic.md)).

**Integration development** — Use programmatically in Kotlin/Java to validate data during OIC integration development, reconcile source-to-target, or generate test datasets.

## ⚠️ Limitations

- **Read-only** — Oracle Fusion is queried with `SELECT` only (the BI layer permits no writes, and the driver never writes through REST); Oracle Integration is only read; writing is possible only in the local `DUCK` schema.
- **Performance** — SOAP and REST transports add overhead compared to native DB access. Automatic pagination helps, but very large exports take time.
- **Long queries** — The driver waits 120 seconds for BI Publisher's answer (`OFJDBC_HTTP_READ_TIMEOUT`). A query not answered in time is stopped with advice on making it faster and is not sent again, since it may still be running in Fusion.
- **SQL length** — With `DM_ARB` the query may be at most 32,767 bytes (UTF-8) as sent, up to about 375 KB with `DM_ARB2_V3` — comments are stripped, but the added pagination clause and secured-view names count. Longer queries are rejected before sending with a clear error (SQLState `54000`).
- **Security** — Ensure usage complies with your organization's security policies and Oracle Fusion terms of service.

## 📄 Documentation

| Guide | Description |
|---|---|
| [Setup Guide](docs/setup_guide.md) | Step-by-step installation with DBeaver screenshots |
| [SSO Authentication](docs/sso_authentication.md) | Browser-based SSO with MFA support |
| [Secured Views Mappings](docs/hr_secured_views.md) | HCM secured view reference |
| [DUCK Workspace Reference](docs/duck_workspace.md) | Datasets and `REFRESH`, `DECODE`, snapshots and `DIFF`, `HISTORY`, key pushdown, `JOIN KEYS` paths, transactions, DuckDB 2.0 upgrade, messages, schema `OFJDBC` |
| [REST Schema Reference](docs/rest_schema.md) | Queries and what makes them faster, child resources, finders, imports and `REFRESH`, commands, settings, messages |
| [OIC Reference](docs/oic.md) | Oracle Integration monitoring: setup, the views of schema `OIC`, run chains and steps, documents, comparing instances, snapshots, limits |
| [Troubleshooting and Configuration Commands](docs/support_commands.md) | Import errors, process logs and timelines, audit history, approval tasks, configuration checks |
| [Environment Variables](docs/environment-variables.md) | Configuration options, OAuth, DUCK workspace, REST, environment comparison, OIC, query history, query profiler |
| [Programmatic Examples](programmatically_examples/) | Java/Kotlin code samples |

## 📚 Articles & Tutorials

- [Analysis of Ad-Hoc SQL Query Tools for Oracle Fusion Cloud](https://www.linkedin.com/pulse/analysis-ad-hoc-sql-query-tools-oracle-fusion-cloud-sergey-rudenko-igaif/) — Detailed comparison of available tools
- [Building Oracle Fusion → AWS S3 → Athena → QuickSight Pipelines](https://www.linkedin.com/pulse/bridging-gap-using-open-source-jdbc-driver-oracle-fusion-rudenko-i6cwf/) — End-to-end data lake tutorial
- [Query Oracle Fusion & Visualize in Apache Superset](https://www.linkedin.com/pulse/query-oracle-fusion-arrow-flight-sql-visualize-apache-sergey-rudenko-7rwlf/)
- [Export Oracle Fusion Data to Google Sheets in Minutes](https://www.linkedin.com/pulse/export-oracle-fusion-data-google-sheets-minutes-sergey-rudenko-izj4f/)
- [Replace OIC Batch ETL — ofload Reference Implementation](https://github.com/krokozyab/ofload) — Production Oracle Fusion → Autonomous Database ETL service: REST-triggered, incremental pagination, MERGE idempotency, Prometheus metrics

## Upgrading: DuckDB 2.0 and your existing files

The driver embeds DuckDB 2.0. Your existing `~/.ofjdbc/duck.duckdb` and `~/.ofjdbc/metadata.db` open as they are, but a file written by DuckDB 2.0 cannot be read by DuckDB 1.x — an older driver build or DuckDB shell fails on it. A file the driver cannot read is set aside with a warning instead of failing the connection. Details, and how to go back to an older build: [DuckDB 2.0 and your existing files](docs/duck_workspace.md#12-duckdb-20-and-your-existing-files).

## 🤝 Contributing

Contributions are welcome! Open a [GitHub Issue](https://github.com/krokozyab/ofjdbc/issues) for bugs or feature requests, or submit a pull request. Join the [Discussions](https://github.com/krokozyab/ofjdbc/discussions) for questions and ideas.

## 📫 Contact

- **Website:** [oraclefusionsql.com](https://oraclefusionsql.com)
- **GitHub Issues:** [krokozyab/ofjdbc/issues](https://github.com/krokozyab/ofjdbc/issues)
- **Email:** sergey.rudenko.ba@gmail.com
- **LinkedIn:** [Sergey Rudenko](https://www.linkedin.com/in/sergey-rudenko-ba/)

---

<p align="center">
  If this project saved you time or money, consider leaving a ⭐
  <br><br>
  <strong>Free and open-source.</strong> Built by an Oracle Fusion consultant, for Oracle Fusion consultants.
</p>
