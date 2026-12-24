# REST Schema Reference

The `REST` schema shows the REST resources of your Oracle Fusion instance (one API family per schema — see
[API families](#1-basics)) as tables you can browse in the navigator,
query with SQL, join with `DUCK` and `FUSION` data, and import into the `DUCK` workspace. This page holds every rule,
limit and message; the [README](../README.md#rest-schema-browse-and-query-fusion-rest-resources) has the short tour.

## Contents

1. [Basics](#1-basics)
2. [Queries](#2-queries)
3. [Child resources](#3-child-resources)
4. [Finders](#4-finders)
5. [Imports into DUCK and REFRESH](#5-imports-into-duck-and-refresh)
6. [Commands](#6-commands)
7. [Settings](#7-settings)
8. [Messages and what to do](#8-messages-and-what-to-do)

## 1. Basics

- **What you see.** Every resource of the REST API (default family `fscmRestApi`) is a table; its attributes are the
  columns, with type, size, mandatory flag and the title as the column comment. The resource's title is the table
  comment. Expanding `REST` → Tables lists all resources — the first time takes a few seconds, then the list is
  remembered on your computer, as is each resource's description once you open it.
- **API families.** Fusion's REST resources come in families: `fscmRestApi` (Financials, Supply Chain, Procurement,
  Projects and most Common Features: lookups, value sets, setup tasks, announcements, …), `hcmRestApi` (HCM: workers,
  absences, …) and `crmRestApi` (Sales and Service); some releases also have `fndSetupApi` (time zones), which you can
  add by name.
  One connection shows `fscmRestApi` by default; the setting `restApi` picks others:

  | `restApi` | Schemas |
  |---|---|
  | `fscmRestApi` (default) | `REST` = Financials and SCM |
  | `hcmRestApi` | `REST` = HCM |
  | `fscmRestApi,hcmRestApi` | `REST` = Financials and SCM, `REST_HCM` = HCM |
  | `all` | `REST` = Financials and SCM, `REST_HCM` = HCM, `REST_CRM` = Sales and Service |

  The first family is the schema `REST`; every family is also `REST_<name>` (`hcmRestApi` → `REST_HCM`,
  `fscmRestApi` → `REST_FSCM`), which names the same family on any connection. Everything on this page works in each
  of them, and one query may read several: `… FROM REST.invoices i JOIN REST_HCM.workers w ON …`. `REST APIS` shows
  which families your instance and user can read. Resources outside these families (SCIM users, `/api/boss/…` v1
  resources, BPM tasks, ESS) have no catalog of this kind and are not shown.

  **In DBeaver:**

  1. Right-click the connection → **Edit Connection** (F4) → **Driver properties**.
  2. Right-click in the property list → **Add new property**; name `restApi`, value `all` (or a list without spaces,
     `fscmRestApi,hcmRestApi`). Click **OK**.
  3. **Disconnect** and **Connect** again, then refresh the connection (F5): `REST_HCM`, `REST_CRM`, … appear next to
     `REST`.
  4. Run `REST APIS;` — the families you connected show `connected`.

  Instead of the property, you can end the JDBC URL on the **Main** tab with `?restApi=all` (`&restApi=all` when it
  already has a parameter); the URL wins over the property.
- **Read-only.** The driver only reads. Nothing is ever created, changed or deleted in Fusion through `REST`.
- **Access.** REST uses the connection's own sign-in (password, browser SSO or OAuth). Which resources and rows a user
  may read is decided by their Fusion roles. A resource can show its description and still refuse its rows — see
  [`403`](#8-messages-and-what-to-do).
- **Not the same as `FUSION`.** `REST.invoices` and `FUSION.AP_INVOICES_ALL` are different interfaces to the same
  application: names of fields, which rows and fields you get, and what your roles let you read can differ.
- **Column types.**

| REST type | Column type |
|---|---|
| string | `VARCHAR` |
| integer | `BIGINT` |
| number | `DECIMAL(38,10)` |
| date | `DATE` |
| datetime | `TIMESTAMP WITH TIME ZONE` |
| boolean | `BOOLEAN` |
| anything else (attachments, …) | shown, but not read |

- **SQL dialect.** A statement reading `REST` runs in the embedded DuckDB engine, so it is written in DuckDB SQL
  (`LIMIT`, `ILIKE`, `::` casts, …), not in Oracle SQL. Quote names that have upper-case letters if you like —
  `REST."ledgerBalances"` — names are matched ignoring case either way.

## 2. Queries

```sql
SELECT InvoiceNumber, InvoiceAmount FROM REST.invoices WHERE InvoiceAmount > 1000 AND InvoiceCurrency = 'EUR' LIMIT 50;
SELECT r.InvoiceNumber, d.tag FROM REST.invoices r JOIN DUCK.tags d ON d.id = r.InvoiceId;
SELECT InvoiceCurrency, count(*), sum(InvoiceAmount) FROM REST.invoices WHERE InvoiceDate >= DATE '2024-01-01' GROUP BY 1;
```

**The whole `WHERE` is always honoured.** Some conditions are also applied by Fusion, so fewer rows travel; whatever
Fusion cannot apply is applied locally, and nothing is silently dropped.

**Conditions that make a read faster** — on attributes the description marks queryable (`DESCRIBE REST x`,
column `QUERYABLE`), joined by `AND`:

| Condition | Applied by Fusion when |
|---|---|
| `=`, `<>`, `<`, `>`, `<=`, `>=` with a number or a date | always |
| `=`, `<>` with text, `IN ('a', 'b')`, `IN (1, 2)` | the text is not empty and has no quote |
| `IS NULL`, `IS NOT NULL` | always (see joins below) |
| `LIKE`, `NOT LIKE` with `%` and `_` | the pattern has no `*` or `\` and no `ESCAPE` |

Text comparisons are case-sensitive, as in DuckDB. `OR`, functions (`lower(…)`), `ILIKE` and conditions between two
columns are applied locally only.

**Only the columns you name are read.** `SELECT *` reads every readable attribute.

**Row limit.** A plain `SELECT … FROM REST.x [WHERE …] [LIMIT n]` reads at most the rows it needs — the `LIMIT`, or the
result size your client asks for (DBeaver's "Result Set" size). The driver stops a read that exceeds `restMaxRows`
(default 50,000), before it starts when Fusion reports the count, otherwise as soon as it is passed; a `LIMIT` above the
setting does not lift it.

**Joins.**

- Conditions of the `SELECT` that concern only the resource still make its read faster; qualify its columns with its
  alias there (`WHERE i.InvoiceStatus = 'Validated'`) — an unqualified column could belong to the other table.
- `IS NULL` on a resource that is the outer side of a `LEFT`/`RIGHT`/`FULL JOIN` is applied locally only: it is also
  true for the rows the join adds.
- Joined to a DUCK table or a parenthesized FUSION subquery on a queryable attribute by an inner join (or a
  `LEFT JOIN` from that table), the resource is read only for the distinct keys the table gives — a FUSION subquery is
  read first; an empty one reads nothing. With more than `restMaxKeys` keys (default 1,000), or keys that do not fit
  the attribute's type, the resource is read without them and a warning says so.

  ```sql
  -- REST reads only the invoices the Fusion subquery returns
  SELECT i.InvoiceNumber, i.Supplier
  FROM REST.invoices i
  JOIN (SELECT invoice_id FROM FUSION.ap_invoices_all WHERE invoice_id = 1) a ON a.invoice_id = i.InvoiceId
  ```
- A `LIMIT` is never applied before a join or a local filter.

**Complete reads.** Pages are read in the order of the resource's key. A row repeated on another page, a page from another place than
asked, or a row without an attribute that was asked for stops the read with an error, so wrong data is never shown. A
resource without a key Fusion can sort by is read with a warning when it takes more than one page (500 rows).

**Next result page.** DBeaver runs a statement again for its next page; the rows already read from REST are reused for
a few minutes (the same time as for Fusion pages), so scrolling does not read REST again.

## 3. Child resources

Child resources — an invoice's lines, a line's distributions, flexfields, attachments — are tables named by their path:
`invoices__invoiceLines`, `invoices__invoiceLines__invoiceDistributions`. Their first columns are the keys of their
parents: `__parent_InvoiceId` for the top resource, `__parent_invoiceLines_LineNumber` for a level in between.

**A child is always read for given parents**, never for all of them. Opening one without a parent filter returns an
explanation. Parents come from:

```sql
-- the WHERE: = or IN on the first parent key
SELECT * FROM REST.invoices__invoiceLines WHERE __parent_InvoiceId IN (300000000200001, 300000000200002);
-- a DUCK table joined on it (LEFT JOIN keeps parents without lines)
SELECT p.InvoiceId, l.LineNumber, l.LineAmount
  FROM DUCK.selected_invoices p LEFT JOIN REST.invoices__invoiceLines l ON l.__parent_InvoiceId = p.InvoiceId;
-- another REST resource of the statement
SELECT i.InvoiceNumber, l.LineAmount
  FROM REST.invoices i JOIN REST.invoices__invoiceLines l ON l.__parent_InvoiceId = i.InvoiceId
 WHERE i.InvoiceDate >= DATE '2024-10-01';
-- a parenthesized FUSION subquery: read first, in Oracle SQL as written
SELECT f.invoice_id, l.LineNumber
  FROM (SELECT invoice_id FROM FUSION.ap_invoices_all WHERE invoice_num LIKE 'INV-10%') f
  JOIN REST.invoices__invoiceLines l ON l.__parent_InvoiceId = f.invoice_id;
```

Other parent sources (a CTE, a subquery reading DUCK, a `FUSION.x` table joined without parentheses) are refused with an
explanation: import the parents into DUCK first. So is a join that would keep children without a listed parent (the child
on the kept side of a `LEFT`, `RIGHT` or `FULL JOIN`, or an `ANTI JOIN`).

- Children are fetched in batches where supported; speed depends on the resource and data volume.
- `restMaxParents` (default 200) caps the parents and `restMaxRequests` (default 2,000) the requests of one statement;
  both are checked before or while reading, and a cancel stops the statement between requests.
- Conditions on the child's own queryable attributes make the read faster, as for a resource.
- A resource whose key has more than one attribute does not offer child tables yet.

**In the navigator** the child tables appear right below their resource once its description has been read (expand
the resource's Columns, or run `DESCRIBE REST invoices`) and the table list is refreshed (F5):

| Where | What you see |
|---|---|
| Comment of a resource | its title and all its child resources |
| Comment of a child table | which resource it belongs to |
| Keys of a child table | the parents' keys plus its own — a line number is unique only within its invoice |
| Foreign Keys of a child table | the link to the table one level up (also in ER diagrams) |

A level without a key of its own in Fusion has no key here either, and its children then have none.

## 4. Finders

A finder is a named search of a resource, as in the Fusion UI. `REST_FIND` reads a resource through one:

```sql
DESCRIBE REST FINDER ledgerBalances AccountGroupBalanceFinder;
SELECT * FROM REST_FIND('ledgerBalances', 'AccountGroupBalanceFinder',
    ledgerName := 'Vision Operations', accountGroupName := 'Cash', accountName := 'Cash',
    accountingPeriod := 'Jan-24', currency := 'USD');
```

- A resource of another schema is named with it: `REST_FIND('REST_HCM.absences', 'findByType', …)`.
- `DESCRIBE REST x` lists a resource's finders; `DESCRIBE REST FINDER x f` lists the parameters with their type, marks
  the required ones `REQUIRED = Y` and ends with a call to copy (replace the sample values, drop the optional ones).
- Some resources (`ledgerBalances`, …) are read **only** through a finder: a plain `SELECT` fails with the finders to
  use and an example call, using the finder that needs the fewest values.
- The call is checked before anything is sent: a missing required parameter, an unknown finder or parameter, and a
  value of the wrong type are reported. Types: a number for integer and number, `'yyyy-mm-dd'` or `DATE 'yyyy-mm-dd'`
  for a date, `true`/`false` for a boolean. Values must be constants; other casts are refused.
- An empty value is refused: Fusion would ignore it and answer every row. An optional parameter you leave out is named
  in a warning, as Fusion does not filter by it either.
- Values containing `,` `;` `=` or `"` cannot be passed yet.
- A finder selects the rows itself: a `WHERE` on top narrows the result locally. The result joins, aggregates and
  imports like any table.

## 5. Imports into DUCK and REFRESH

```sql
CREATE TABLE DUCK.inv AS SELECT * FROM REST.invoices WHERE InvoiceDate >= DATE '2024-01-01';
REFRESH DUCK.inv;
```

- An import from REST is registered like one from Fusion: `DUCK TABLES` shows the host, the source SQL, the time and row
  count, `SOURCE_TYPE` (`REST`, or `MIXED` when it also reads DUCK or FUSION) and `REST_API` (family and version).
- `CREATE OR REPLACE`, `IF NOT EXISTS` and `INSERT INTO DUCK.x SELECT … FROM REST.y` behave as for Fusion imports;
  `IF NOT EXISTS` on an existing table reads nothing. `executeUpdate` returns the row count, `executeQuery` a one-row
  `ROWS_IMPORTED`.
- `REFRESH DUCK.x` reads REST again **in full** and swaps the table in one step; a failed read keeps the old rows.
  `KEY`/`SINCE` (incremental refresh) is not available for REST imports.
- A table imported as a plain projection of one resource that keeps its whole key (`SELECT *` or the key columns under
  their own names, no join, grouping or rename) gets that key as `SUGGESTED_KEY`; `DIFF` uses it when no `KEY` is given.
- `REFRESH` of a REST import reads each schema it names as that schema now stands: `REST_HCM.x` is always HCM, while
  `REST.x` is refused when the connection's first family differs from the one the table was read with (name the
  schema, `REST_FSCM.x`, to be independent of the order). `REST_API` lists the families an import read.
- Replacing or dropping the table by other DDL forgets its origin.

**Views instead of copies.** `CREATE VIEW DUCK.x AS SELECT … FROM REST.y …` keeps no rows: every query of the view
reads the resource again, so it shows current data without `REFRESH`. The view's own conditions on queryable
attributes go to REST; conditions written on the view filter what REST returned, and a `LIMIT` stops reading early.
Child resources cannot be in a view. Details: [DUCK workspace](duck_workspace.md), "Views that read REST".

## 6. Commands

| Command | Result |
|---|---|
| `REST APIS` | `SCHEMA, API, VERSION, RESOURCES, STATUS` — every known family: `connected` (with its schema), `available` (add it to `restApi`) or `not available` and why |
| `REST RESOURCES ['pattern']` | `SCHEMA, RESOURCE, DESCRIBED, TITLE, USAGE, ATTRIBUTES` — resources of every REST schema whose name contains the word, or matches a `%`/`_` pattern; a schema whose list cannot be read is left out with a warning |
| `DESCRIBE REST x` | `ATTRIBUTE, TYPE, SIZE, MANDATORY, QUERYABLE, UPDATABLE, LOV, PK, TITLE`, then rows `child:…` and `finder:…(params)` |
| `DESCRIBE REST FINDER x f` | `PARAMETER, TYPE, REQUIRED`, then an `EXAMPLE` row with a call to copy |
| `REFRESH REST x` | reads the description again: `RESOURCE, ATTRIBUTES, CHANGED` (`Y` when it changed) |
| `REFRESH REST RESOURCES` | reads the lists again: `SCHEMA, RESOURCES, ADDED, REMOVED` |

`x` is a resource of schema `REST` or, with its schema, of another: `DESCRIBE REST REST_HCM.absences`.
A description that Fusion refused (not found, no access) is remembered for an hour, so the navigator does not ask again
on every click; `REFRESH REST x` asks again at once. The list is kept per host and API version, the descriptions also per user.

Some driver commands read Fusion's REST APIs for you and work also with `rest=false`: `ESS LOG`, `AUDIT`,
`APPROVAL TASKS`, `FEATURES`, `BUSINESS EVENTS`, `ENDPOINTS` and `FLEXFIELD DEPLOYMENT` — see the
[Troubleshooting and Configuration Commands Reference](support_commands.md).

## 7. Settings

URL parameter (`?rest=false`), connection property `ofjdbc.<name>`, system property `-Dofjdbc.<name>` or environment
variable `OFJDBC_<NAME>` (`OFJDBC_REST_MAX_ROWS`, …):

| Setting | Default | Meaning |
|---|---|---|
| `rest` | `true` | `false` hides the `REST` schemas |
| `restApi` | `fscmRestApi` | the API families: one, a list (`fscmRestApi,hcmRestApi`) or `all` — see [API families](#1-basics) |
| `restVersion` | `latest` | the API version; `latest` is the newest version Fusion reports |
| `restMaxRows` | `50000` | most rows one statement may read from a resource |
| `restMaxParents` | `200` | most parents a child table is read for in one statement |
| `restMaxRequests` | `2000` | most requests one statement may make for child tables or for the keys of a join |
| `restMaxKeys` | `1000` | most keys of a DUCK table or FUSION subquery a join sends with a resource read; with more it is read without them |

## 8. Messages and what to do

| Message (shortened) | Meaning and what to do |
|---|---|
| `REST GET … failed (403): access denied — the connection's user has no Fusion role …` | The user may read the description but not the rows. Ask your security administrator for a role, or read another resource with the same data. |
| `REST GET … failed (404): not found` | No such resource for this API family and version (`restApi`, `restVersion`). |
| `REST_HCM is not a REST schema of this connection; … Add hcmRestApi to the setting restApi …` | The query names a family the connection does not show. Add it to `restApi` (or use `all`) and reconnect. |
| `REST GET … failed (400): <Fusion's reason>` | Fusion refused the request; its own reason follows. |
| `REST.x can only be read through a finder: …` | Use `REST_FIND` with one of the listed finders — the message has an example ([section 4](#4-finders)). |
| `REST.x has no finder 'f'` / `Finder f of REST.x has no parameter 'p'` | The names listed in the message are the valid ones. |
| `REST_FIND: the value of P is empty` | Give a value, or read `REST.x` without the finder. |
| `You must enter at least 3 characters in one of these fields: …` | The resource (`items`) is a search: add a condition on one of the named attributes, `WHERE ItemNumber LIKE '100%'`. |
| `the request is … characters long` | Too many values in the conditions; shorten the `IN` list. |
| `REST.x: A 1 came twice` | Fusion repeated rows between pages, usually because data changed during the read; run it again. |
| `REST.x: REST left A out of a row` | Name the columns you need without `A`. |
| `REST.x has no unique key REST can sort by` (warning) | Narrow the filter to 500 rows or fewer to be sure the result is complete. |
| `Finder f of REST.x needs P1, P2` | Give the required parameters; `DESCRIBE REST FINDER x f` shows a call. |
| `REST_FIND: p is integer in the describe, 'v' is not` | Pass a value of the parameter's type. |
| `REST.x has N rows matching the filters sent to REST (limit …, setting restMaxRows)` | Add conditions on queryable attributes, a smaller `LIMIT`, or raise `restMaxRows`. |
| `REST.x returned more than N rows (setting restMaxRows)` | As above, found while reading. |
| `REST.x would need more than N requests (setting restMaxRequests)` | Fewer keys or parents, a narrower filter, or a higher `restMaxRequests`. |
| `REST.x is read per parent: add WHERE __parent_… = <id> …` | Give the parents ([section 3](#3-child-resources)). |
| `REST.x would be read for more than N parents (setting restMaxParents)` | Put the parents you need in a smaller DUCK table, or raise `restMaxParents`. |
| `The parents of REST.x would come from …` | Only a DUCK table, a REST resource or a parenthesized FUSION subquery can give parents; import the rest first. |
| `REST.x has no child resource 'y'; its children: …` | Use one of the listed children. |
| `Child resources of REST.x are not supported: its key is not a single attribute` | Not available yet for this resource. |
| `REST.x has no attribute of a readable type` | Its attributes are all of types that are not read (attachments, …). |
| `The statement reads REST, but DuckDB cannot parse it` | Statements reading `REST` are DuckDB SQL; fix the syntax (Oracle-only syntax is not accepted there). |
| `The REST schema is switched off for this connection (rest=false)` | Remove `rest=false`. |
| `DUCK.x was imported from REST; it is refreshed by reading it again in full` | Use `REFRESH DUCK.x` without `KEY`/`SINCE`. |
| Warning `… has more than N keys for REST.x (setting restMaxKeys); the resource is read without them` | The join still gives the right rows, only slower; narrow the DUCK table or subquery, or raise `restMaxKeys`. |
| Warning `the keys in … do not all fit …; the resource is read without them` | The DUCK column holds values of another type than the attribute; the result is still right. |
