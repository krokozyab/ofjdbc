# Training Project: a Fictional Company to Learn Fusion SQL

The training project is a local [DuckDB](https://duckdb.org) database made for OFJDBC. It is not Oracle Fusion and not an Oracle
database: it is one file on your computer, and your queries never leave it. Its tables and columns have the same names and
structure as those in Oracle Fusion Cloud Applications, so the SQL you practise here is the SQL you will write there.

In it you find a fictional company with linked data, and 177 questions with answers and SQL. You need no Fusion account, no login
and no network. Use it to learn the tables, to try the driver before connecting it to your own Fusion, or to teach others.

All companies, people, numbers and amounts are made up; no real company's data is in it. Standard codes, such as lookups,
currencies and journal sources, have the values you will meet in Fusion. The data ends on 30 November 2026, and `SYSDATE` in the
demo is that day too.

> OFJDBC and this training project are independent work, not affiliated with, endorsed or supported by Oracle. Oracle and Oracle
> Fusion are trademarks of Oracle and/or its affiliates; the names are used here only to say what the project helps you learn.

## Contents

1. [What is inside](#1-what-is-inside)
2. [Set it up in DBeaver](#2-set-it-up-in-dbeaver)
3. [First steps](#3-first-steps)
4. [Learning paths](#4-learning-paths)
5. [Solutions of several statements](#5-solutions-of-several-statements)
6. [A second environment to compare with](#6-a-second-environment-to-compare-with)
7. [What differs from a real Fusion](#7-what-differs-from-a-real-fusion)
8. [Messages and what to do](#8-messages-and-what-to-do)

## 1. What is inside

| Schema | What it holds |
|---|---|
| `FUSION` | About 12,500 tables and views with their columns and descriptions; about 670 of them have rows, from Financials, Procurement, Order Management, Inventory, Manufacturing, Costing, HR and Payroll, with the setups behind the documents, roles and data access |
| `DEMO` | The training material: `STORIES`, `LEARNING_PATHS`, `TABLES_WITH_DATA` (start here to see which tables have rows), `DICTIONARY`, `FOREIGN_KEYS` |
| `DUCK` | Your own local workspace for this demo, apart from the one of your real connections |

The documents belong together: an order leads to its shipment, invoice, receipt, accounting entry and balance, so a question can
be followed from one module to the next. Some things are wrong on purpose — invoices on hold, a voided payment, rejected
import rows, suppliers entered twice, a role left after a transfer — because finding out why is the exercise.

The setups explain the documents, so you can ask not only what happened but why:

- **Finance:** accounting rules, automatic accounts, tax rates, tolerances, direct debits
- **Supply chain:** buyers, approval rules, receiving tolerances, transfer routes, pick waves
- **HR and payroll:** vacation accrual, absence reasons, the accounts pay is costed to
- **Security:** who has which role, how they got it, and which business units, ledgers and warehouses it opens

## 2. Set it up in DBeaver

**Files.** Take two files from the same [release](https://github.com/krokozyab/ofjdbc/releases): the driver jar and
`ofjdbc-demo.db`. Put `ofjdbc-demo.db` into the folder where the jar is, or into `.ofjdbc` in your home folder. If you do not
need the training project, leave this file out: the driver works without it.

**Driver.** Open **Database → Driver Manager**, select your OFJDBC driver (here it is called `fusion`) and press **Edit**, or
**New** when you have none yet; then add the jar on the **Libraries** tab. On the **Settings** tab fill in:

| Field | Value |
|---|---|
| Class Name | `my.jdbc.wsdl_driver.WsdlDriver` |
| URL Template | `jdbc:wsdl://{host}/xmlpserver/services/ExternalReportWSSService?WSDL:{database}` |

> **The URL template is required.** DBeaver builds the JDBC URL from it when you connect by **Host**. Copy it exactly, with
> `{host}` and `{database}` in braces: DBeaver replaces them with what you enter in the connection. The same template serves your
> real Fusion connections.

<img src="../pics/demo_driver.png" alt="DBeaver driver settings with the class name and the URL template" width="600"/>

**Connection.** Create a connection with this driver:

| Field | Value |
|---|---|
| Connect by | **Host** |
| Host | `demo` |
| Port | empty |
| Database/Schema | `/Custom/Financials/RP_ARB.xdo` |
| Username, Password | empty |

<img src="../pics/demo_connection.png" alt="DBeaver connection to the demo: host demo, no user and password" width="700"/>

The **JDBC URL** line must read `jdbc:wsdl://demo/xmlpserver/services/ExternalReportWSSService?WSDL:/Custom/Financials/RP_ARB.xdo`.
Press **Test Connection**, then **OK**. In other tools, or with **Connect by: URL**, the short `jdbc:wsdl://demo` is enough.

## 3. First steps

See which tables have rows:

```sql
SELECT table_name, row_count, description FROM DEMO.TABLES_WITH_DATA ORDER BY table_name;
```

Take the easy questions first. This list does not show the answers:

```sql
SELECT id, module, question, where_to_look
  FROM DEMO.STORIES
 WHERE difficulty = 'BEGINNER'
 ORDER BY id;
```

Story 4 asks: *Invoice INV-13042 is on hold although the goods were ordered. Why?* `WHERE_TO_LOOK` points to the order's
quantities, so:

```sql
SELECT h.segment1 AS po_number, s.quantity, s.quantity_received, s.quantity_billed
  FROM po_headers_all h
  JOIN po_line_locations_all s ON s.po_header_id = h.po_header_id
 WHERE h.segment1 = '700042';
```

100 were ordered and billed, but only 80 received. Compare with the answer and the SQL in the story:

```sql
SELECT answer, solution_sql FROM DEMO.STORIES WHERE id = 4;
```

`DIFFICULTY` is `BEGINNER`, `INTERMEDIATE` or `ADVANCED`; `SQL_TOPICS` names what the solution uses (`JOIN`, `WINDOW FUNCTION`, …)
and `FUSION_TABLES` the tables it reads.

## 4. Learning paths

A path is a list of stories in a good order:

| Path | What you learn | Stories |
|---|---|---:|
| 1 First queries | Read one table, join, add up without counting twice, read dated rows | 12 |
| 2 Procure to pay | Follow a purchase from the requisition to the bank | 15 |
| 3 Order to cash | Follow an order from its hold to the money | 16 |
| 4 Record to report | Follow an amount from the document to General Ledger, and close a month | 15 |
| 5 Hire to retire | Count people right, then follow their pay to General Ledger | 17 |
| 6 Stock and production | Know what is in stock, what goes into a product and what it costs | 16 |
| 7 Production support | Find out why something did not run, load, get approved or match | 21 |
| 8 Integration developer | Read only what changed, keep a copy, compare environments | 12 |

```sql
SELECT step, story_id, question, where_to_look
  FROM DEMO.LEARNING_PATHS
 WHERE path = '1 First queries'
 ORDER BY step;
```

## 5. Solutions of several statements

Some solutions are scripts: several statements that end with `;`. Run them as a script — **Option+X** on macOS, **Alt+X**
elsewhere, with nothing selected — or one by one. Selecting the whole text and pressing Ctrl+Enter sends it as one statement,
which fails.

Scripts write only to your computer. `LOCAL_EFFECTS` of a story says what: `DUCK TABLES` (tables named `DUCK.story_…`) or `FILE`
(files in your home folder).

## 6. A second environment to compare with

Host `demo-test` is the same company as a test environment where some setups differ. Make a second connection with it and keep
both open; each is the other's comparison environment. Stories 45 to 47, 156, 165 and 177 use it, for example:

```sql
SELECT * FROM OFJDBC.DIFF_FEATURES;
```

## 7. What differs from a real Fusion

- The demo is read-only, as Fusion is through this driver. You can create tables in `DUCK`.
- Queries run on DuckDB, not on Oracle; the driver translates the usual Oracle SQL (`NVL`, `DECODE`, `TO_CHAR` of dates, `TRUNC`, `SYSDATE`, `MINUS`,
  `LISTAGG`); `ROWNUM`, the `(+)` join, `CONNECT BY` and PL/SQL packages do not work. Write `FETCH FIRST n ROWS ONLY`, `LEFT JOIN` and a
  recursive `WITH` instead: Fusion takes these too.
- Most tables are empty: only those in `DEMO.TABLES_WITH_DATA` have rows.
- Some driver commands need a real Fusion and say so. `IMPORT ERRORS`, `ESS REQUESTS`, `ORG STRUCTURE`, `USER ACCESS` and `LOOKUP` work.
- There is no access control: you see every row, including HR's. Roles and data access are there to study, they do not limit you.

## 8. Messages and what to do

| Message | What to do |
|---|---|
| `The demo database is a separate file: put ofjdbc-demo.db beside the driver's jar…` | Put the file into one of the folders the message names and connect again |
| `… is not a demo database this driver reads` or `… is damaged or of another release` | Download the jar and `ofjdbc-demo.db` of the same release |
| `Several commands were sent as one statement…` | Run the text as a script, see [section 5](#5-solutions-of-several-statements) |
| `The demo runs on DuckDB, not Oracle…` | Rewrite the part the message names, see [section 7](#7-what-differs-from-a-real-fusion) |
| `This command needs a real Fusion connection…` | Use it on your own Fusion connection |

After replacing the jar or `ofjdbc-demo.db`, restart DBeaver.
