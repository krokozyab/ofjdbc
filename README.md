
<h1 align="center">Turn DBeaver into an Oracle Fusion SQL and analytics workstation</h1>

<p align="center">
  <strong>Query Oracle Fusion, investigate failed imports, reconcile financial transactions, compare environments and trace Oracle Integration runs.</strong>
</p>

<p align="center">
  Free. Read-only. No middleware. Your existing SQL client.<br>
  <strong>No Fusion account? <a href="https://oraclefusionsql.com/playground/">Try SQL in your browser</a> or <a href="docs/training_demo.md">practise on the full training database</a>.</strong>
</p>

<p align="center">
  <a href="https://github.com/krokozyab/ofjdbc/releases"><img src="https://img.shields.io/badge/Download-Free-success.svg?style=for-the-badge" alt="Free download"></a>
  <a href="#source-code-and-licensing"><img src="https://img.shields.io/badge/Public%20Source-MIT-blue.svg?style=for-the-badge" alt="Public source code licensed under MIT"></a>
  <a href="https://github.com/krokozyab/ofjdbc/stargazers"><img src="https://img.shields.io/github/stars/krokozyab/ofjdbc?style=for-the-badge" alt="Stars"></a>
  <a href="https://oraclefusionsql.com"><img src="https://img.shields.io/badge/Website-oraclefusionsql.com-orange?style=for-the-badge" alt="Website"></a>
</p>

<p align="center">
  <a href="https://github.com/krokozyab/ofjdbc/releases">Download</a> · 
  <a href="#-quick-start">Quick Start</a> · 
  <a href="#-training-project-try-it-without-fusion">Try it without Fusion</a> · 
  <a href="#pick-a-task">Pick a task</a> · 
  <a href="#how-it-works">How it works</a> ·
  <a href="#-documentation">Documentation</a> ·
  <a href="#source-code-and-licensing">Licensing</a>
</p>

<a name="sql-developer-experience-for-oracle-fusion-cloud"></a>
<a name="the-problem"></a>
<a name="-why-ofjdbc"></a>

OFJDBC is a free, read-only JDBC driver for Oracle Fusion Cloud.
It connects your existing SQL client directly to your Oracle Fusion
environment, with no OFJDBC-hosted services or intermediate data relay.

Use DBeaver, IntelliJ IDEA or another JDBC-compatible tool to explore
Fusion tables, investigate business transactions, monitor integrations
and build reusable analytical queries.

**🎓 Learn Fusion SQL without Fusion.** OFJDBC comes with a training
database: a fictional company with linked data from order to ledger, and
177 questions with answers and SQL. It is a local DuckDB file with the same
table structure as Fusion, not an Oracle product.
[Start practising →](docs/training_demo.md)

**Read-only by design. Customer-controlled deployment.**

- **Read-only access to Oracle Fusion.** The driver reads Fusion data,
  REST resources, RODS business object views and Oracle Integration
  monitoring information.
- **You control deployment.** Your administrator uploads the BI Publisher
  reports and data models, chooses their catalog location and manages
  access permissions.
- **No automatic deployment.** OFJDBC does not install or modify
  BI Publisher catalog objects.
- **No OFJDBC cloud service.** Connections go directly from your
  workstation to your Oracle environment.
- **Bring your own SQL client.** Keep your existing editor, shortcuts,
  scripts, result grids and export tools.
- **Local analytics with DuckDB.** Create tables, reusable views,
  snapshots and analytical queries in your local workspace.

**Already connected?** In DBeaver open `OFJDBC` → Views → `HEALTH_CHECK`. Each row is one check — failed and hanging processes, approval errors, flexfields not deployed — with the view that shows its rows.

<table align="center"><tr>
<td align="center"><a href="https://www.youtube.com/watch?v=7HQwmzQriRM"><img src="https://img.youtube.com/vi/7HQwmzQriRM/hqdefault.jpg" width="360" alt="OFJDBC in DBeaver"></a><br><b>▶ OFJDBC in DBeaver</b></td>
<td align="center"><a href="https://youtu.be/9npf2rTBW-Q"><img src="https://img.youtube.com/vi/9npf2rTBW-Q/hqdefault.jpg" width="360" alt="ER diagrams for Fusion"></a><br><b>▶ ER diagrams for Fusion</b></td>
</tr></table>

## How it works

```mermaid
flowchart TB
    subgraph Local["Your workstation"]
        A["DBeaver · IntelliJ IDEA · JDBC applications"]
        B["OFJDBC"]
        C[("Local DuckDB workspace")]
        A --> B
        B <--> C
    end

    subgraph Oracle["Your Oracle environment"]
        D["BI Publisher"]
        E["Fusion REST APIs"]
        F["RODS"]
        G["Oracle Integration"]
    end

    B -->|HTTPS| D
    B -->|HTTPS| E
    B -->|HTTPS| F
    B -->|HTTPS| G
```

Fusion SQL queries run through customer-managed BI Publisher reports.
REST, RODS and Oracle Integration use their respective Oracle endpoints.
Local tables, analytical views and snapshots are managed on your workstation.

<a name="-key-features"></a>
<a name="-use-cases"></a>

## Pick a task

Start with a business question. Many everyday checks are available
directly from the DBeaver navigator, without writing SQL.

| I want to… | Run or open | Guide |
|---|---|---|
| Query Fusion tables with autocomplete and ER diagrams | `SELECT * FROM GL_LEDGERS` | [Quick Start](#-quick-start) |
| See what needs attention today | `OFJDBC.HEALTH_CHECK` | [Ready-made views](docs/duck_workspace.md#15-schema-ofjdbc-ready-made-views) |
| Find out why an invoice import failed | `IMPORT ERRORS 1234567` | [Rejected rows](docs/support_commands.md#2-import-errors-rows-an-import-rejected) |
| Find failed or unusually slow scheduled processes | `OFJDBC.ESS_ERRORS`, `OFJDBC.ESS_LONG_RUNNING` | [Scheduled processes](docs/support_commands.md#3-ess-requests-ess-request-ess-log-scheduled-processes) |
| Check which accounting periods are open | `OFJDBC.ACCOUNTING_PERIODS` | [Ready-made views](docs/duck_workspace.md#15-schema-ofjdbc-ready-made-views) |
| Find who changed a supplier | `AUDIT POZ_SUPPLIERS DAYS 7` | [Audit history](docs/support_commands.md#4-audit-who-changed-what) |
| Compare enabled features in DEV and TEST | `OFJDBC.DIFF_FEATURES` | [Compare environments](docs/duck_workspace.md#15-schema-ofjdbc-ready-made-views) |
| Find which BI Publisher reports use a table or a column | `REFRESH BIP` once, then `BIP SEARCH 'GL_JE_LINES'` | [Search in reports](docs/bip_catalog.md) |
| Find how invoice headers and lines join | `JOIN KEYS AP_INVOICES_ALL AP_INVOICE_LINES_ALL` | [Join paths](docs/duck_workspace.md#11-join-keys-and-join-paths) |
| Follow an invoice through Oracle Integration | `OIC DOCUMENT 'INV-001'` | [Document history](docs/oic.md#5-one-document) |
| Find the failed step of an OIC run | `OIC STEPS '<instance id>'` | [Run details](docs/oic.md#4-one-run-chain-and-steps) |
| Query a REST resource with SQL | `SELECT * FROM REST.invoices WHERE …` | [REST schema](docs/rest_schema.md) |
| Extract business data the way Oracle recommends, without loading BI Publisher | `SELECT * FROM RODS.journalLinesExtract WHERE accountingDate >= DATE '2026-12-01'` | [RODS schema](docs/rods_schema.md) |
| Find a table, column, REST resource or RODS view by a word | `SEARCH 'supplier'` | [Driver commands](docs/support_commands.md#8-search-show-status-show-last-query-the-driver-itself) |
| Open an invoice, journal, payment or receipt in Fusion straight from a query result | `SELECT ai.invoice_num, deeplink(ai.invoice_id) FROM ap_invoices_all ai` | [Links to Fusion records](docs/deep_links.md) |
| Check that an export got every row | `SHOW LAST QUERY` | [Driver commands](docs/support_commands.md#8-search-show-status-show-last-query-the-driver-itself) |
| Keep a local copy and refresh it later | `CREATE TABLE DUCK.x AS SELECT …` | [DUCK workspace](docs/duck_workspace.md) |
| Save a reusable analysis with live Fusion data | `CREATE VIEW DUCK.x AS SELECT … FROM FUSION.…` | [Live views](#save-a-reusable-analysis) |
| Compare data before and after a quarterly update | `SNAPSHOT DUCK.x`, then `DIFF DUCK.x KEY (…)` | [Snapshots and DIFF](docs/duck_workspace.md#9-snapshots-and-diff) |
| Combine Fusion data with local tables | `SELECT … FROM DUCK.x JOIN FUSION.y …` | [Mixed queries](docs/duck_workspace.md#3-mixed-queries-and-the-next-result-page) |
| Validate my installation and connection | `CHECK SETUP` | [Setup Guide](docs/setup_guide.md) |
| Export a large result to Parquet or CSV | `#d COPY (SELECT … FROM FUSION.x) TO 'f.parquet'` | [File exports](docs/duck_workspace.md#5-export-to-parquet-or-csv) |

`HELP` lists every command with an example to copy; `HELP OIC`, `HELP DUCK` show one area.

## Who is it for?

| Role | What you can do |
|---|---|
| Functional Consultant | Check accounting periods, investigate approvals and open Fusion records from query results |
| Technical Consultant | Explore tables, discover relationships and develop SQL with autocomplete |
| Production Support | Investigate failed imports, scheduled processes and approval errors |
| Financial Consultant | Trace transactions across General Ledger, Subledger Accounting, Payables and Receivables |
| Integration Developer | Investigate Oracle Integration runs and query Fusion REST resources |
| QA and Release Management | Compare environments and identify configuration changes after updates |
| Data Engineer | Extract data, combine sources locally and export to Parquet or CSV |

<a name="training-project"></a>

## 🎓 Training Project: Try It Without Fusion

**No Fusion account? Start practising in minutes.** Explore a fictional company in a local DuckDB database with the same table structure as Fusion, and test yourself on 177 questions with answers and SQL, from Financials to Supply Chain and HR. No login, no network. An independent project, not an Oracle product.

👉 [**Start the training project**](docs/training_demo.md)

Nothing to install: [try 21 of the questions in your browser](https://oraclefusionsql.com/playground/).

## 🚀 Quick Start

### 1. Download the JAR
Download the latest prebuilt JDBC driver (`orfujdbc-1.0-SNAPSHOT.jar`) from
[GitHub Releases](https://github.com/krokozyab/ofjdbc/releases). It needs Java 11 or later (DBeaver brings its own).
`ofjdbc-demo.db` in the same release is only for the [training project](#-training-project-try-it-without-fusion).

The binary release contains the latest available functionality.
See [Source code and licensing](#source-code-and-licensing)
for information about the public source distribution.

> **For Fusion administrators**
>
> OFJDBC uses customer-managed BI Publisher artifacts.
> Installation is performed once per environment by an authorized user.
> The driver does not upload, replace or modify these artifacts.
> End users can connect after the administrator has completed setup
> and granted the required access.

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
| **URL Template** (DBeaver, to connect by Host) | `jdbc:wsdl://{host}/xmlpserver/services/ExternalReportWSSService?WSDL:{database}`, with `/Custom/Financials/RP_ARB.xdo` as the connection's Database |
| **Driver Class** | `my.jdbc.wsdl_driver.WsdlDriver` |
| **Authentication** | Fusion Username & Password, Browser SSO with MFA (`?authType=BROWSER`), **or** OAuth 2.0 client credentials for headless jobs (`?authType=OAUTH`, see [OAuth](docs/environment-variables.md#oauth-authentication)) |

### 4. Query

```sql
SELECT * FROM FUSION.GL_LEDGERS FETCH FIRST 10 ROWS ONLY;
```

### 5. Something not working?
Run `CHECK SETUP` in the SQL editor. It answers with one row per step — the driver JAR your tool loaded, the server, the login, the reports in the folder and a test query — each OK, WARNING or FAILED with what to do. `HELP` lists every driver command with an example to copy.

👉 [**Full Setup Guide with Screenshots**](docs/setup_guide.md)  
🔐 [**SSO Browser Authentication**](docs/sso_authentication.md)

<a name="schemas-fusion-rest-rods-duck-ofjdbc-oic"></a>

## Schemas: FUSION, REST, RODS, DUCK, OFJDBC, BIP, OIC

| Schema | What it gives you | SQL |
|---|---|---|
| `FUSION` | Live Fusion tables and views through BI Publisher | Oracle SQL |
| `REST` | Fusion REST resources presented as tables (Financials and SCM by default; HCM, CRM in `REST_HCM`, `REST_CRM` on request) | DuckDB SQL; supported filters are sent to REST |
| `RODS` | Oracle's business object views (Data Extraction) rows read through Oracle's extraction service, not BI Publisher; experimental, `rods=on` ([below](#rods-schema-oracles-own-data-extraction)) | SQL turned into Oracle's BQL; the rest in DuckDB |
| `DUCK` | Local tables, saved results and file analysis | DuckDB SQL |
| `OFJDBC` | The driver's ready-made views: scheduled processes, approvals, setup checks, environment comparison ([below](#ready-made-views-schemas-ofjdbc-and-oic)) | DuckDB SQL |
| `BIP` | Reports and data models of your BI Publisher catalog with their SQL, read into the local workspace by `REFRESH BIP` ([reference](docs/bip_catalog.md)) | DuckDB SQL |
| `OIC` | Oracle Integration monitoring as views, shown once an instance is named ([below](#ready-made-views-schemas-ofjdbc-and-oic)) | DuckDB SQL |

> Fusion, REST, RODS, OFJDBC, BIP and OIC are read-only. DUCK tables are local and writable.
> Unqualified table names go to Fusion, regardless of the schema selected in DBeaver.

`FUSION.AP_INVOICES_ALL` and `REST.invoices` are different interfaces to the same application: column names, the set of rows and fields you get, and what your roles let you read can differ.

## Ready-Made Views: Schemas OFJDBC and OIC

**`OFJDBC` — answers without SQL.** Open a view in DBeaver's navigator; filter, sort and export it like any table.

| Area | Views |
|---|---|
| Scheduled processes | `ESS_REQUESTS`, `ESS_ERRORS`, `ESS_RUNNING`, `ESS_LONG_RUNNING`, `ESS_WAITING`, `ESS_STATISTICS`, `IMPORT_ERRORS` |
| Setup | `FEATURES`, `BUSINESS_EVENTS`, `ENDPOINTS`, `FLEXFIELD_DEPLOYMENT`, `ACCOUNTING_PERIODS`, `LOCKED_USERS`, `APPROVAL_TASKS`, `APPROVAL_ERRORS` |
| Two environments | `DIFF_FEATURES`, `DIFF_BUSINESS_EVENTS`, `DIFF_FLEXFIELDS`, `DIFF_ENDPOINTS` |
| The driver itself | `SESSION_STATUS`, `LAST_QUERY`, `FIELD_MAPPINGS`, `DRIVER_SETTINGS`, `CACHE_STATUS`, `FOREIGN_KEYS`, `JOIN_KEYS`, `COMMANDS` |

**Compare DEV and TEST.** Open both connections. In the DEV connection set the Driver property `compareHost` to the TEST host (or a part of it, such as `test`), then open `OFJDBC.DIFF_FEATURES`: only what differs is listed. [All views](docs/duck_workspace.md#15-schema-ofjdbc-ready-made-views).

**`OIC` — Oracle Integration monitoring.** Copy the Oracle Integration address from your browser and run `OIC USE '<address>'` once. Schema `OIC` then shows the instance as views: `OVERVIEW`, `HEALTH`, `ERRORS`, `INCIDENTS`, `SCHEDULE_HEALTH`, `DEPLOYMENT_CHECK` and more. The first query opens the OIC sign-in, which is reused after that.

A supplier invoice has not arrived in Fusion? If the integration tracks its number:

```sql
OIC DOCUMENT 'INV-001';          -- the runs that processed it, each with its chain
OIC TRACE '<instance id>';       -- a run's parents and children
OIC STEPS '<instance id>';       -- every action of one run: where it failed and why
```

Then check the invoice in Fusion — a successful run is not proof the document was imported. [OIC Reference](docs/oic.md).

<a name="filter-fusion-by-a-list-kept-in-duck"></a>
<a name="datasets-where-a-table-came-from-and-refresh"></a>
<a name="readable-imports-decode"></a>
<a name="snapshots-and-diff-see-what-a-patch-changed"></a>
<a name="history-look-at-a-result-again-without-fusion"></a>
<a name="transactions"></a>
<a name="duck-workspace-datasets-refresh-history"></a>

## Local Analytics and Reusable Views with DuckDB

OFJDBC includes an embedded DuckDB analytical database.
Use it to build your own library of reusable Fusion queries,
combine live and local data, and investigate changes over time.

An embedded DuckDB 2.0 database next to Fusion. Read Fusion once, then join, aggregate and re-query locally:

```sql
CREATE TABLE DUCK.ledgers AS
SELECT ledger_id, name, currency_code FROM FUSION.GL_LEDGERS;

SELECT currency_code, COUNT(*) FROM DUCK.ledgers GROUP BY currency_code;

REFRESH DUCK.ledgers;            -- read the source again when it changes
```

The same workspace gives you live views that read Fusion or REST on every query, queries mixing Fusion and local tables, readable imports (`DECODE NAMES, LOOKUP …`), snapshots and `DIFF` before and after a patch, a history of results, and every driver command as a table (`SELECT * FROM ess_requests(last := 200) WHERE state = 'ERROR'`). It is shared by all your connections, so DEV, TEST and PROD can be compared in one query. [DUCK Workspace Reference](docs/duck_workspace.md).

### Save a reusable analysis

Create a view once and query it whenever you need current Fusion data.

```sql
CREATE VIEW DUCK.unpaid_invoices AS
SELECT invoice_id,
       invoice_num,
       invoice_amount,
       invoice_currency_code,
       vendor_id,
       invoice_date
FROM FUSION.AP_INVOICES_ALL
WHERE payment_status_flag = 'N';
```

Use it as a building block for further analysis. Amounts are summed per currency:

```sql
SELECT vendor_id,
       invoice_currency_code,
       COUNT(*) AS invoice_count,
       SUM(invoice_amount) AS total_amount
FROM DUCK.unpaid_invoices
GROUP BY vendor_id, invoice_currency_code
ORDER BY total_amount DESC;
```

The view stores the query definition and reads Fusion again on each use.
Keep the SQL definitions in version control and share them with your team.

Live Fusion views are bound to the environment where they were created.

### Choose how to work with your data

| Feature | Use it when |
|---|---|
| `CREATE VIEW` | You need a reusable query with current Fusion data |
| `CREATE TABLE AS SELECT` | You want to analyze a local copy repeatedly |
| `REFRESH` | You want to update a previously imported dataset |
| `SNAPSHOT` | You need to preserve data at a particular point in time |
| `DIFF` | You want to identify changes between snapshots |
| `HISTORY` | You want to revisit previously captured query results (turned on with `history=true`) |
| `COPY` | You need to export data to Parquet or CSV |

### Find how two tables join: `JOIN KEYS`

```sql
JOIN KEYS AP_INVOICES_ALL GL_JE_LINES     -- no direct key: paths through one or two tables
```

Learned from Oracle's own view definitions. The same index gives DBeaver foreign keys for ER diagrams and JOIN completion — from an invoice through subledger accounting to its journal lines. [Details](docs/duck_workspace.md#11-join-keys-and-join-paths).

### Export to Parquet or CSV

```sql
#d COPY (SELECT * FROM FUSION.GL_JE_LINES WHERE period_name = 'Oct-26') TO 'gl_oct.parquet' (FORMAT PARQUET);
```

<a name="query-a-resource-with-sql"></a>
<a name="child-resources"></a>
<a name="child-resources-in-the-navigator"></a>
<a name="finders"></a>
<a name="settings"></a>

## REST Schema: Browse and Query Fusion REST Resources

Schema `REST` shows the REST resources of your Fusion (`invoices`, `suppliers`, …) as tables. Filter them, join them with DUCK tables and Fusion queries, keep them in DUCK; supported conditions are sent to REST:

```sql
SELECT InvoiceNumber, InvoiceAmount FROM REST.invoices WHERE InvoiceAmount > 1000 AND InvoiceCurrency = 'EUR' LIMIT 50;
```

Financials and Supply Chain by default; HCM and CRM as `REST_HCM`, `REST_CRM` with `restApi`. Child resources, finders, limits and settings: [REST Schema Reference](docs/rest_schema.md).

## RODS Schema: Oracle's Own Data Extraction

Schema `RODS` (experimental) shows Oracle's business object views — the ones behind Fusion's Data Extraction, such as
`journalLinesExtract` — and reads them through Oracle's extraction service. It is a new Oracle Fusion feature and the
way Oracle recommends for extracting data, and reading rows puts no load on BI Publisher: no report runs (BI Publisher
is used only to read the catalog of views and fields).

```sql
-- jdbc:wsdl://<host>?authType=BROWSER&rods=on&rodsPod=<pod>   (finding <pod>: docs/rods_schema.md#finding-rodspod)
SELECT * FROM RODS.journalLinesExtract WHERE accountingDate >= DATE '2026-12-01';
```

Your SQL is turned into Oracle's query language (BQL), which does not match SQL one to one: simple conditions, totals and
`GROUP BY` go to Oracle, the rest of a query runs locally in DuckDB — so you can still join RODS views with DUCK, Fusion and REST, import
them and `REFRESH` them. `EXPLAIN RODS` shows the BQL a query sends. Setup, what is sent, speed and messages:
[RODS Schema Reference](docs/rods_schema.md).

<a name="links-to-fusion-records"></a>

## Open Oracle Fusion Records from SQL Results

Investigate a transaction in SQL and open the corresponding business
record in Oracle Fusion directly from the result grid.

Find an invoice, journal, payment or receipt and follow the generated
link to continue your investigation in the standard Fusion interface.
Put `deeplink(…)` in a SELECT and each row gets a link that opens its record itself, not a search page:

```sql
SELECT ai.invoice_num,
       ai.invoice_date,
       ai.invoice_amount,
       ai.invoice_currency_code,
       deeplink(ai.invoice_id) AS invoice_url
FROM ap_invoices_all ai
ORDER BY ai.creation_date DESC
FETCH FIRST 10 ROWS ONLY;
```

In DBeaver set **View/Format → Set … transform → URL** on the link column and click.

| Business area | Records |
|---|---|
| Payables | Invoices, payments, payment process requests, payment files |
| Receivables | Invoices, receipts |
| Cash Management | Bank statements, external cash transactions |
| General Ledger | Journals |
| Subledger Accounting | Subledger journals |
| Fixed Assets | Assets, transactions, depreciation |
| Procurement | Purchase orders, agreements, suppliers |
| Expenses | Expense reports |
| Order Management | Sales orders |
| Manufacturing | Work orders |
| Cost Management | Accounting distributions |

`SHOW DEEPLINKS` lists them. The page opens with your own Fusion login and rights: a page that needs a role opens only for users who have it. Receipts open on Fusion's Edit Receipt page, where a user with the right can change the receipt; every other link opens a view. A query per record, links of several keys and the rules: [Links to Fusion Records](docs/deep_links.md).

## ⚠️ Limitations

- **Read-only** — Fusion is queried with `SELECT` only, REST and Oracle Integration are only read; writing is possible only in the local `DUCK` schema.
- **Speed** — every Fusion query is a BI Publisher report run, so expect seconds, not milliseconds; REST is slower still. Filter what you read, or keep it in DUCK.
- **Long queries** — the driver waits 120 seconds for an answer (`OFJDBC_HTTP_READ_TIMEOUT`). A query not answered in time is not sent again, since it may still run in Fusion.
- **SQL length** — up to about 375 KB with `DM_ARB2_V3`, 32,767 bytes with `DM_ARB`; longer queries are refused before sending.
- **Security** — make sure your use complies with your organization's policies and Oracle Fusion terms of service.

## 📄 Documentation

| Guide | Description |
|---|---|
| [Setup Guide](docs/setup_guide.md) | Step-by-step installation with DBeaver screenshots, and what to do when something does not work |
| [Training Project](docs/training_demo.md) | A fictional company to learn Fusion's tables on, without a Fusion account: setup, learning paths, 177 questions |
| [SSO Authentication](docs/sso_authentication.md) | Browser-based SSO with MFA support |
| [DUCK Workspace Reference](docs/duck_workspace.md) | Imports, live views, mixed queries, `REFRESH`, `DECODE`, snapshots and `DIFF`, `HISTORY`, `JOIN KEYS`, schema `OFJDBC` |
| [REST Schema Reference](docs/rest_schema.md) | Queries and what makes them faster, child resources, finders, imports, settings, messages |
| [RODS Schema Reference](docs/rods_schema.md) | Oracle's business object views read through Oracle's extraction service: setup, SQL and BQL, joins and imports, large results, commands, messages |
| [OIC Reference](docs/oic.md) | Oracle Integration monitoring: views, run chains and steps, documents, comparing instances, snapshots |
| [Links to Fusion Records](docs/deep_links.md) | `deeplink(…)` columns that open the record in Fusion: the 22 kinds of records with a query for each, links of several keys, DBeaver's URL format, rules and messages |
| [Search in BI Publisher Reports](docs/bip_catalog.md) | `REFRESH BIP`, `BIP SEARCH`, schema `BIP`: which reports and data models use a table or a column |
| [Troubleshooting and Configuration Commands](docs/support_commands.md) | Import errors, process logs and timelines, audit history, approval tasks, configuration checks |
| [Environment Variables](docs/environment-variables.md) | All settings, OAuth, DUCK, REST, environment comparison, OIC, query profiler |
| [Secured Views Mappings](docs/hr_secured_views.md) | HCM secured view reference |
| [Programmatic Examples](programmatically_examples/) | Java/Kotlin and Python samples |

<a name="upgrading-duckdb-20-and-your-existing-files"></a>
**Upgrading from a driver before DuckDB 2.0?** Your local files open as they are, but older builds cannot read them afterwards: [DuckDB 2.0 and your existing files](docs/duck_workspace.md#12-duckdb-20-and-your-existing-files).

<a name="-ecosystem"></a>
<a name="-articles--tutorials"></a>

<details>
<summary><strong>Articles and related tools</strong></summary>

**Articles:**
- [Analysis of Ad-Hoc SQL Query Tools for Oracle Fusion Cloud](https://www.linkedin.com/pulse/analysis-ad-hoc-sql-query-tools-oracle-fusion-cloud-sergey-rudenko-igaif/)
- [Building Oracle Fusion → AWS S3 → Athena → QuickSight Pipelines](https://www.linkedin.com/pulse/bridging-gap-using-open-source-jdbc-driver-oracle-fusion-rudenko-i6cwf/)
- [Query Oracle Fusion & Visualize in Apache Superset](https://www.linkedin.com/pulse/query-oracle-fusion-arrow-flight-sql-visualize-apache-sergey-rudenko-7rwlf/)
- [Export Oracle Fusion Data to Google Sheets in Minutes](https://www.linkedin.com/pulse/export-oracle-fusion-data-google-sheets-minutes-sergey-rudenko-izj4f/)
- [Replace OIC Batch ETL — ofload Reference Implementation](https://github.com/krokozyab/ofload)

**Related tools** ([oraclefusionsql.com](https://oraclefusionsql.com)):
- [QExcel](https://github.com/krokozyab/qexcel) — Oracle Fusion data in Excel tables and formulas
- [ofrag](https://github.com/krokozyab/ofrag) — MCP server for Claude Code, Codex, Gemini CLI and other AI assistants: write and test SQL, investigate failed imports, compare environments, trace Oracle Integration runs. Also works without a Fusion connection, on the training database
- [Oracle Fusion TNS Proxy](https://github.com/krokozyab/oracle-fusion-tns-proxy) — Fusion as an Oracle database for SQL Developer, Excel, Power BI and `dblink` from EBS

</details>

## Source Code and Licensing

OFJDBC is available as a free, prebuilt JDBC driver through
[GitHub Releases](https://github.com/krokozyab/ofjdbc/releases).

The source code published in this repository is available under
the [MIT License](LICENSE.md).

The public source distribution represents an earlier version of
OFJDBC. Current binary releases include additional functionality
and improvements whose source code is not published in this repository.

The documentation describes the current binary releases.

<a name="-contributing"></a>
<a name="-contact"></a>

## 🤝 Contributing and Contact

Questions and ideas: [Discussions](https://github.com/krokozyab/ofjdbc/discussions) · Bugs and requests: [Issues](https://github.com/krokozyab/ofjdbc/issues) · [oraclefusionsql.com](https://oraclefusionsql.com) · [LinkedIn](https://www.linkedin.com/in/sergey-rudenko-ba/) · sergey.rudenko.ba@gmail.com

---

<p align="center">
  <strong>You already have a SQL client. Now it speaks Oracle Fusion.</strong>
  <br><br>
  Free to use. Read-only by design. Customer-controlled deployment.
  <br><br>
  Built by an Oracle Fusion consultant, for Oracle Fusion professionals.
  <br><br>
  If OFJDBC saves you time, consider leaving a ⭐
</p>
