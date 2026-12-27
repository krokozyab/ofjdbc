# Search the SQL of BI Publisher reports (schema BIP)

Which custom reports read `GL_JE_LINES`? Which data models use `ATTRIBUTE5`, before you change the flexfield behind it?
Fusion has no search in the SQL of its reports. OFJDBC reads the reports and data models of the BI Publisher catalog into
your local DUCK workspace once, and then answers from there.

```sql
REFRESH BIP;                    -- everything under /Custom
BIP SEARCH 'GL_JE_LINES';       -- the lines of SQL that name it, and the reports using them
```

Nothing is written to Fusion.

> [!IMPORTANT]
> **Schema `BIP` is a copy, and it does not update by itself.** When somebody adds, changes or deletes a report in Fusion, you
> see it here only after the next `REFRESH BIP`. Run it again before you rely on an answer, or let the driver do it when you
> connect: set [`bipRefreshHours`](#keep-the-copy-up-to-date). `SELECT * FROM BIP.LOADS` shows how old the copy is.

## Read the catalog

| Command | What it does |
|---|---|
| `REFRESH BIP` | Reads all reports and data models under `/Custom` |
| `REFRESH BIP '/Custom/Financials'` | Reads one folder and everything below it |
| `REFRESH BIP '/Custom/Financials' FULL` | Reads everything again, also what did not change |

The first run takes some minutes: about 12 for a catalog of 540 folders and 1,400 reports and data models. Later runs walk the
folders again (about 3 minutes there) and read only what was changed since. A cancelled run keeps what it has read; run the command again to go on.

In DBeaver you can also press **Refresh** (F5) on schema `BIP` or one of its views in the navigator. The driver then reads the
folders you have read before, or `/Custom` the first time, in the background. Reports and data models appear as
their folders are walked, with `READ_STATE` `NOT READ` until their SQL is read: press F5 in the data tab to see more of them,
`BIP.LOADS` shows how far it is. Opening the schema reads nothing, and F5 in the data tab only
shows the local copy again. Closing the connection stops a background read; the next one goes on from there.

The copy belongs to one environment and one user, because each user sees only their own folders.

## Keep the copy up to date

**By hand:** run `REFRESH BIP` again. It reads only new and changed reports, and drops the deleted ones. If the reports you
work on are in one folder, `REFRESH BIP '/Custom/Financials'` is much faster than all of `/Custom`.

**When you connect:** set `bipRefreshHours` to the age, in hours, from which the copy is too old. `24` means about once a day:

- in DBeaver: **Edit Connection → Driver properties → `bipRefreshHours`** = `24`
- or in the URL: `…?bipRefreshHours=24`

| | |
|---|---|
| Default | `0`: off, nothing is read when you connect |
| What it reads | Only folders you have read before. **Run `REFRESH BIP` once yourself first** |
| When | In the background, after you connect; you can work at once, though queries may be slower until it ends |
| How to see it | `BIP.LOADS`: `NOT FINISHED` while it reads, then `COMPLETE` |
| If you disconnect | It stops and goes on at the next connection |
| If it fails | The reason is in `BIP.LOADS`; it is tried again after the same number of hours |

It checks the age only when a connection opens. If you leave DBeaver connected for days, reconnect or run `REFRESH BIP`.

## Search

`BIP SEARCH 'text'` finds the text in the SQL of data sets, lists of values, bursting queries and event triggers, in any case.
Each row is one line of SQL:

| Column | Meaning |
|---|---|
| `DATA_MODEL` | Path of the data model |
| `SOURCE_KIND`, `SOURCE_NAME` | `DATA SET`, `LIST OF VALUES`, `BURSTING` or `TRIGGER`, and its name |
| `LINE_NUMBER`, `LINE_TEXT` | The line in that SQL |
| `MATCH` | `WORD`, or `PART` when the text is only a part of a longer name (`ATTRIBUTE1` in `ATTRIBUTE10`); whole words come first |
| `REPORTS`, `REPORT_PATHS` | The reports built on this data model |

A warning says how much was searched, when it was read, and whether anything could not be read.

## Views

| View | Rows |
|---|---|
| `BIP.REPORTS` | Reports with their data model, who changed them and when |
| `BIP.DATA_MODELS` | Data models with the number of their data sets, parameters and reports |
| `BIP.DATA_SETS` | Every query with its full SQL text |
| `BIP.PARAMETERS` | Parameters with type, default value and list of values |
| `BIP.TABLE_USES` | Table, data model, data set, report |
| `BIP.LOADS` | What was read and when; `STATE` is `COMPLETE`, `INCOMPLETE`, `NOT FINISHED` or `FAILED` with the reason |
| `BIP.UNREAD` | Folders, reports and data models that could not be read, with the reason |

```sql
-- reports that read a table
SELECT DISTINCT report_path FROM BIP.TABLE_USES WHERE table_name = 'AP_INVOICES_ALL' AND report_path IS NOT NULL;

-- the tables your reports depend on most
SELECT table_name, count(DISTINCT data_model) AS data_models FROM BIP.TABLE_USES GROUP BY 1 ORDER BY 2 DESC;

-- data models no report uses
SELECT data_model, modified_at, modified_by FROM BIP.DATA_MODELS WHERE reports = 0 ORDER BY modified_at;

-- changed in the last 30 days
SELECT report_path, modified_by, modified_at FROM BIP.REPORTS WHERE modified_at > current_date - 30;
```

These views are read in DuckDB, so use DuckDB's SQL. They join with your `DUCK` tables.

## What it does not tell

- **Whether a report is still used.** `REPORTS = 0` means that no report read by the driver is built on the data model. It does
  not show who runs a report, and a report in a folder you did not read, or may not see, is not counted.
- **Tables of dynamic SQL.** `BIP.TABLE_USES` is read from the SQL text. Tables named in strings, in PL/SQL packages or in
  `&parameters` are not in it. `BIP SEARCH` finds any text; `BIP.DATA_SETS.HAS_LEXICAL` marks SQL with `&parameters`, and
  `TABLES_FOUND = 0` marks SQL in which no table was recognised.
- **Layouts and analyses.** Templates (RTF, Excel) and OTBI analyses are not read.

## Your data

The SQL of the reports is kept in the DUCK workspace file (`~/.ofjdbc/duck.duckdb` by default) on your computer. If report SQL
is confidential in your company, treat that file accordingly.

See also [DUCK workspace](duck_workspace.md) and [support commands](support_commands.md).
