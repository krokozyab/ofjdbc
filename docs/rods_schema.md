# RODS Schema Reference

The `RODS` schema shows Oracle Fusion's business object views — the ones behind Fusion's Data Extraction, such as
`journalLinesExtract` or `unitsOfMeasureExtract` — as tables you can browse, query with SQL, join with `DUCK`,
`FUSION` and `REST` data, and import into the `DUCK` workspace. This page holds every rule, limit and message; the
[README](../README.md#rods-schema-oracles-own-data-extraction) has the short tour.

> **Experimental.** RODS reads through a new Oracle Fusion feature (Business Object Services, the extraction service
> behind Data Extraction). Oracle is still extending it, and so is this schema.

## Contents

1. [Why RODS](#1-why-rods)
2. [Setup](#2-setup)
3. [Queries](#3-queries)
   - [How SQL becomes BQL and JSON](#how-sql-becomes-bql-and-json)
   - [See the BQL of your query and use it in Fusion](#see-the-bql-of-your-query-and-use-it-in-fusion)
4. [With other schemas, imports and REFRESH](#4-with-other-schemas-imports-and-refresh)
5. [Large results and speed](#5-large-results-and-speed)
6. [Commands](#6-commands)
7. [Settings](#7-settings)
8. [The login window](#8-the-login-window)
9. [Messages and what to do](#9-messages-and-what-to-do)

## 1. Why RODS

- **Oracle's own extraction path.** The rows come from Oracle's extraction service, the way Oracle recommends for
  extracting Fusion data. The views are Oracle's: their fields, types and keys are described by Oracle's own
  business object metadata.
- **No load on BI Publisher for the rows.** A RODS query runs no BI Publisher report: the rows come from Oracle's
  extraction service. BI Publisher is used only for the metadata — the catalog of views, fields and keys — which is
  read once and kept on your computer.
- **Your roles decide.** What you may read is decided by Oracle on every read, as for Data Extraction: a view you
  can see in the catalog is not proof that your roles let you read its rows.
- **SQL in front of BQL.** Oracle's service speaks its own query language, BQL. The driver turns your SQL into BQL.
  The two do not match one to one: what BQL takes is sent to Oracle (section 3), and the rest of a query runs on
  your computer, in DuckDB (section 4). `EXPLAIN RODS` shows the BQL a query sends.

## 2. Setup

Add to the connection URL (or DBeaver's Driver properties):

| Setting | Value |
|---|---|
| `authType` | `BROWSER` — RODS reads with the browser login |
| `rods` | `on` — schema `RODS` beside `FUSION`, `REST` and the others; `only` — `RODS` and the local workspace alone |
| `rodsPod` | The pod name of your environment in Oracle's identity domain — see [Finding rodsPod](#finding-rodspod) below |

```
jdbc:wsdl://<host>?authType=BROWSER&rods=on&rodsPod=<pod>
```

### Finding rodsPod

`rodsPod` is the `<pod>` in the **Primary audience** of the Oracle BOSS Cloud service:
`urn:opc:resource:fusion:<pod>:boss`. It is not always the start of your Fusion host name, so read it where Oracle
keeps it:

1. Sign in to the **OCI Console** (cloud.oracle.com) — or ask your identity domain administrator, since this needs
   an administrator's view.
2. **Identity & Security** → **Domains** → the identity domain of your Fusion environment.
3. **Oracle Cloud Services** → **Oracle BOSS Cloud (Spectra)**.
4. In its OAuth configuration ("Configure application APIs that need to be OAuth protected") copy **Primary
   audience**, for example `urn:opc:resource:fusion:abcd-dev1:boss`. The part between `fusion:` and `:boss`
   (`abcd-dev1`) is `rodsPod`.

Each environment (DEV, TEST, PROD) has its own identity domain entry and its own pod. If **Oracle BOSS Cloud** is not
listed there, the extraction service is not available for that environment yet, and RODS cannot read it.

No administrator at hand? Try the middle of your host name: `fa-abcd-dev1-saasfaprod1.fa.ocs.oraclecloud.com` →
`abcd-dev1`, then run `CHECK SETUP RODS`. If the step **token relay** fails with *gave no BOSS token*, the guess is
wrong and you need the Primary audience above.

With `rods=on` one browser login serves both BI Publisher and RODS.

- **The catalog.** Expand `RODS` → Tables: every view of the environment, with its business object in the comment.
  Columns, primary keys and foreign keys come from Oracle's metadata, so ER diagrams work. The first expansion reads
  the catalog (seconds); it is then kept on your computer and read in full in the background.
- **Rights.** Reading needs a role that grants read on the business object (Oracle's Data Extraction setup: a job
  role with its permission groups). Without it a read answers *may not read business object …* (section 9).
- **Check it.** `CHECK SETUP RODS` tries a read step by step and says where it stops: the login, the token, the
  right on the business object or the query.

## 3. Queries

A query on one RODS view is sent to Oracle as it is:

```sql
SELECT journalHeaderId, journalLineNumber, accountedDr, accountedCr, periodName
FROM RODS.journalLinesExtract
WHERE accountingDate >= DATE '2026-12-01' AND periodName IN ('Dec-26', 'Jan-27')
ORDER BY journalHeaderId, journalLineNumber;
```

| Part | What is sent to Oracle |
|---|---|
| `SELECT` | Fields, `*`, aliases; `COUNT(*)`, `COUNT([DISTINCT] field)`, `SUM`, `AVG`, `MIN`, `MAX`; `SELECT DISTINCT` |
| `GROUP BY` | Fields; sorting by a total, its name or its column number too |
| `WHERE` | Conditions joined by `AND`: text fields `=` and `IN`; numbers and dates also `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`. A date is `DATE '2026-12-01'`, `'2026-12-01'` or `TO_DATE('2026-12-01', 'yyyy-mm-dd')`. Oracle's `ROWNUM <= n` works too |
| `ORDER BY`, `OFFSET`, `FETCH FIRST n ROWS ONLY` | As written |
| Parameters (`?`) | `setString`, `setInt`, `setLong`, `setBigDecimal`, `setDate` |

Totals are calculated by Oracle, so only the result is read:

```sql
SELECT periodName, COUNT(*), SUM(accountedDr) AS total
FROM RODS.journalLinesExtract
GROUP BY periodName
ORDER BY total DESC;
```

Anything else in the query — a function, `OR`, `LIKE`, `<>`, a join, `HAVING`, `LIMIT`, `MIN`/`MAX` of text, grouping by a
date with time, a condition on a date-time field — does not go to Oracle: the query runs in DuckDB (section 4), and the conditions Oracle takes still go to Oracle.

- **`*`.** It gives the fields everyone can read. Fields Oracle marks as readable only within their module, and
  translatable fields, are read only when you name them. Fields of types the driver does not read yet (objects,
  lists) are left out; the view's comment lists them.
- **True/false fields.** Oracle breaks off its answer when such a field holds a value other than its two (seen in
  `subledgerEventSourceList`). `SELECT *` is then read again without the true/false fields, and a warning names them; a
  query that names such a field gets an error saying which to leave out.
- **Dates** are compared by whole days: Oracle may keep a time of day in a date field that it does not show.
- **Types.** Numbers keep every digit. A date-time field is text in the form Oracle gives it (`2026-12-07T10:20:30Z`);
  in a query DuckDB runs it is a `TIMESTAMP WITH TIME ZONE`.
- **`ROWNUM` and `ORDER BY`** together are refused: Oracle numbers rows before it sorts them, so the rows would
  differ. Write `ORDER BY … FETCH FIRST n ROWS ONLY`. `ROWNUM` beside a condition that does not go to Oracle is refused
  too, as it would number the rows before that condition: write `LIMIT n`.

### How SQL becomes BQL and JSON

Each read is one HTTP `POST` to Oracle's extraction endpoint `/api/boss/extraction/extract`, with a JSON body that holds
the BQL. For this query:

```sql
SELECT journalHeaderId, journalLineNumber, accountedDr, periodName
FROM RODS.journalLinesExtract
WHERE accountingDate >= DATE '2026-12-01' AND periodName = 'Dec-26'
ORDER BY journalHeaderId, journalLineNumber;
```

the driver sends (as `EXPLAIN RODS WITH VALUES` shows it):

```json
{
  "viewQueries": {
    "rodsView": {
      "module": "oraErpCoreAccountingEntries",
      "businessObject": "JournalLine",
      "view": "journalLinesExtract",
      "fieldAliases": {
        "journalHeaderId": "journalHeaderIdValue",
        "journalLineNumber": "journalLineNumberValue",
        "accountedDr": "accountedDrValue",
        "periodName": "periodNameValue",
        "accountingDate": "accountingDateValue"
      }
    }
  },
  "namedSelects": [{
    "name": "rodsRows",
    "select": "SELECT t.journalHeaderIdValue, t.journalLineNumberValue, t.accountedDrValue, t.periodNameValue, t.accountingDateValue FROM rodsView t"
  }],
  "select": "SELECT u.journalHeaderIdValue AS journalHeaderId, u.journalLineNumberValue AS journalLineNumber, u.accountedDrValue AS accountedDr, u.periodNameValue AS periodName FROM rodsRows u WHERE u.accountingDateValue >= DATE '2026-12-01' AND u.periodNameValue = :s1 ORDER BY u.journalHeaderIdValue, u.journalLineNumberValue FETCH FIRST 5000 ROWS ONLY",
  "return": [
    {"name": "journalHeaderId", "type": "int64"},
    {"name": "journalLineNumber", "type": "int64"},
    {"name": "accountedDr", "type": "big-decimal"},
    {"name": "periodName", "type": "string"}
  ],
  "parameters": {"s1": "Dec-26"}
}
```

Oracle answers with a JSON array, one object per row, keyed by the `return` names:

```json
[
  {"journalHeaderId": 300001, "journalLineNumber": 1, "accountedDr": 125.50, "periodName": "Dec-26"},
  {"journalHeaderId": 300001, "journalLineNumber": 2, "periodName": "Dec-26"}
]
```

How each part maps:

| SQL | BQL / JSON |
|---|---|
| `FROM RODS.view` | `viewQueries`: the view's module, business object and view name, from the catalog |
| Every field the query names (in `SELECT`, `WHERE`, `ORDER BY`) | `fieldAliases`: the field under an alias of its own |
| `SELECT` list | the outer `select` items, and `return`: each column's name and Oracle type |
| `WHERE` | a `namedSelect` over the view, filtered by the outer `select`; conditions joined by `AND` |
| A text or number value, or `?` | a BQL parameter (`:s1` for a value written in the SQL, `:p1` for a `?`), its value in `parameters` — text as a JSON string, a number as a JSON number with every digit. Values never go into the BQL text |
| A date value | written as `DATE 'yyyy-mm-dd'` into the BQL: Oracle takes a date in no parameter form. Only that exact form is written; any other text is refused before sending |
| `ORDER BY` | as written; with none, the driver orders by a key of the view the result has, so pages do not overlap |
| Paging | `FETCH FIRST n ROWS ONLY` for the first page; the next ones start after the last key read, or use `OFFSET n ROWS FETCH NEXT m ROWS ONLY`; `n` is the page size (`rodsPageSize`), at least a page even for a smaller `FETCH` |
| `COUNT(*)` | `COUNT(*) AS rowCount`, type `int64` |
| `ROWNUM <= n` | `FETCH FIRST n ROWS ONLY` |

And back, from JSON to rows:

- A missing key or a JSON `null` is SQL `NULL` (row 2 above has no `accountedDr`); an empty text `''` stays `''`.
- Numbers are read as written, never through a floating-point number, so no digit changes.
- `date` comes as `yyyy-mm-dd`; `date-time` stays text as Oracle gives it (`2026-12-07T10:20:30Z`); `boolean` is
  `true`/`false`.
- A key the request did not ask for is an error: the rows would not match the columns.

What the driver does not translate (`OR`, `LIKE`, functions, joins, `HAVING`, …) stays out of the BQL: that part of the query
runs in DuckDB after the read (section 4). `EXPLAIN RODS` shows the request without sending it, `SHOW LAST BQL` the
last one sent with Oracle's answer status; both mask values as `***` unless `WITH VALUES`.

### See the BQL of your query and use it in Fusion

Write and try the query in DBeaver, then take the request the driver built and use it where you need it — an Oracle
Integration flow, a script, Postman:

```sql
EXPLAIN RODS WITH VALUES
SELECT journalHeaderId, journalLineNumber, accountedDr, periodName
FROM RODS.journalLinesExtract
WHERE accountingDate >= DATE '2026-12-01' AND periodName = 'Dec-26';
```

Nothing is sent to Oracle. The answer has one row:

| Column | What it holds |
|---|---|
| `BQL_SELECT` | the BQL statement alone |
| `BQL_JSON` | the whole request body, indented — copy this cell |
| `PAGE_SIZE`, `ROW_LIMIT`, `PAGINATION` | how the driver would page the read |
| `NOT_READ` | fields of the view left out, with why |

- **`WITH VALUES`** puts your values into `BQL_JSON`; without it they show as `***` (handy for sharing a query
  without its data, but not runnable).
- **After a run**, `SHOW LAST BQL WITH VALUES` gives the request actually sent last, with Oracle's HTTP status and its
  error, if any — the quickest way to see why Oracle refused a query.

**Using the request outside the driver.** `BQL_JSON` is the body of a `POST` to
`https://<your Fusion host>/api/boss/extraction/extract` with `Content-Type: application/json`. The caller needs an
OAuth token for the scope `urn:opc:resource:fusion:<pod>:boss/` (the same `<pod>` as `rodsPod`) and a user whose
roles may read the business object. Before you reuse it:

- **Paging.** The body ends with `FETCH FIRST <page size> ROWS ONLY`. Change it to the rows you want, or page with
  `OFFSET n ROWS FETCH NEXT m ROWS ONLY` and an `ORDER BY` on the view's key, as the driver does.
- **Values.** Text and numbers are in `"parameters"` (`s1`, `s2`, … or `p1`, … for `?`): change them there, the BQL
  stays the same. Dates are written in the BQL as `DATE 'yyyy-mm-dd'`.
- **Names.** `rodsView`, `rodsRows` and the `…Value` aliases are the driver's own names; Oracle takes any. The
  keys of the answer are the `return` names — your SQL column names.

**A query DuckDB runs** (a join, `OR`, functions, …): `EXPLAIN RODS` gives one row per RODS read, `ENGINE` =
`BOSS + DuckDB`. Its `BQL_JSON` holds only what is read from Oracle — the fields used and the conditions BQL takes;
`DUCKDB_SQL` is the part done on your computer, which BQL cannot do. To do it all in Oracle, rewrite the query into
the form of section 3 (one view, `AND`-ed conditions) until `ENGINE` says `BOSS`.

## 4. With other schemas, imports and REFRESH

A RODS view can stand anywhere in a query DuckDB runs — beside `DUCK` tables, Fusion queries, REST resources, in
functions, joins, unions:

```sql
SELECT j.periodName, SUM(CAST(j.accountedDr AS DECIMAL(38, 2))) AS dr
FROM RODS.journalLinesExtract j
JOIN DUCK.my_accounts a ON a.code_combination_id = j.codeCombinationId
WHERE j.accountingDate >= DATE '2026-12-01'
GROUP BY j.periodName;
```

The view is read with only the fields the query uses, and its own conditions (`accountingDate >= …` here) still go to
Oracle; DuckDB then does the rest. Amounts (`big-decimal` fields) are text there — cast them as above.

- **Keep a copy.** `CREATE TABLE DUCK.x AS SELECT … FROM RODS.view …` imports the rows; `REFRESH DUCK.x` reads them
  again in full. `DUCK TABLES` shows where each table came from.
- **As a function.** `SELECT * FROM rods('SELECT … FROM RODS.view WHERE …')` is the same read as a table function,
  with `host := '…'` to read another open environment.
- **Export.** `#d COPY (SELECT * FROM rods('SELECT * FROM RODS.view WHERE …')) TO 'rows.parquet' (FORMAT PARQUET)`.

## 5. Large results and speed

- **Page by page.** Rows come in pages as you read them: the first of `rodsPageSize` rows (5000 by default), the next ones
  of up to 50,000 rows, fewer when many fields are read. A DBeaver export writes
  the file as it goes, with one page held in memory at a time. A larger "Rows per fetch" in DBeaver's export is taken as
  the page size.
- **No silent cut.** A result that may be incomplete is an error, never a short result passed for whole.
  `SHOW LAST QUERY` tells whether the last query read every row it asks for.
- **Speed.** A page from the start of a view comes in about a second. Deep inside a very large view (tens of
  millions of rows) pages of many fields take much longer, and Oracle may give up (HTTP 504). Narrow the query by a
  date, a period or a key range, and read the fields you need rather than `*`.
- **Small `FETCH`.** The driver always asks Oracle for at least a page and keeps the rows you asked for: for a very
  small `FETCH` Oracle chose a far slower plan.
- **Totals** (`COUNT`, `SUM`, `GROUP BY`, …) run in Oracle; on large views they can take half a minute.

## 6. Commands

| Command | What it does |
|---|---|
| `EXPLAIN RODS [WITH VALUES] SELECT …` | The BQL the query sends, nothing sent; values masked unless `WITH VALUES` |
| `SHOW LAST BQL [WITH VALUES]` | The last request sent, Oracle's status and its error |
| `FIND RODS 'word'` | Views whose name, business object, field or Oracle column holds the word |
| `DESCRIBE RODS view` | Fields with types, key position, Oracle column, and the fields not read with why |
| `CHECK SETUP RODS` / `CHECK RODS view` | A read step by step: login, token, catalog, one row |
| `SHOW STATUS` | Each source of the connection, RODS included, with its last request |
| `SELECT * FROM OFJDBC.FIELD_MAPPINGS` | Which Fusion table column a RODS field stands for |

## 7. Settings

| Setting | Default | What it does |
|---|---|---|
| `rods` | `off` | `on`, `only` (section 2) |
| `rodsPod` | — | The pod of the environment ([Finding rodsPod](#finding-rodspod)) |
| `rodsPageSize` | `5000` | Rows the first request asks for (at most 20000); a page over 32 MB is asked again with half |
| `rodsMaxRows` | none | Most rows one query may read; past it the query is an error |
| `ssoTimeout` | `300` | Seconds a login window waits |

As every setting: URL parameter, Driver property, `-Dofjdbc.<name>` or `OFJDBC_<NAME>`
([Configuration](environment-variables.md)).

## 8. The login window

Oracle hands out the token for its extraction service only to a Fusion page with a live login session. So after you
log in, the browser window stays open — minimized — while a RODS connection is open, and the driver reads through it.
It keeps the session in use every 10 minutes. When the session ends anyway (a few hours after the login), the next
query brings that same window back for a login, then minimizes it again. The window closes with the last connection.

## 9. Messages and what to do

| Message | What to do |
|---|---|
| *the token relay gave no BOSS token* | `rodsPod` is wrong: take it from the Primary audience ([Finding rodsPod](#finding-rodspod)) |
| *this user may not read business object …* (HTTP 403) | Ask for a role that grants read on that business object |
| *BOSS refused the query* (HTTP 400) | Oracle's own words follow; usually a field it does not take — remove it or name fewer fields |
| *BOSS did not answer in time* (HTTP 504) | Narrow the query (date, period, key range) or read fewer fields |
| *a part of a result is refused* | Add `ORDER BY` on the view's key with its fields selected, narrow the query, or add `FETCH FIRST n ROWS ONLY` |
| *the browser is logged in as another user* | Log in, in the RODS window, as the connection's user |
| *the answer … breaks off or is damaged … at a true/false field* | Leave the fields it names out of the query |
| *ROWNUM beside a condition BOSS does not evaluate* | Write `LIMIT n` instead of `ROWNUM` |
| *did not finish within … s* | The login window waited `ssoTimeout`; run the query again and log in |
