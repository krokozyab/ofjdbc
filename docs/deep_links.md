# Links to Fusion Records — Reference

A query can return, next to a document's number, a link that opens that document in Fusion. The driver builds the link from an id column of the result; Fusion opens the page in your browser session, with your own access rights.

## Contents

1. [A first query](#1-a-first-query)
2. [The records you can link to](#2-the-records-you-can-link-to)
3. [Clickable links in DBeaver](#3-clickable-links-in-dbeaver)
4. [Rules of the deeplink function](#4-rules-of-the-deeplink-function)
5. [Messages and what to do](#5-messages-and-what-to-do)
6. [Limits](#6-limits)

## 1. A first query

```sql
SELECT ai.invoice_id, ai.invoice_num, ai.po_header_id,
       deeplink('AP_INVOICE', ai.invoice_id) AS invoice_url,
       deeplink('PO', ai.po_header_id) AS po_url
FROM ap_invoices_all ai
ORDER BY ai.invoice_id
FETCH FIRST 10 ROWS ONLY
```

INVOICE_URL and PO_URL are text columns holding links such as
`https://<your host>/fscmUI/faces/deeplink?objType=AP_VIEWINVOICE&action=VIEW&objKey=InvoiceId=101`.
An empty id gives an empty link (NULL), also on the empty side of a LEFT JOIN. All other columns, their types and their order stay as written.

`deeplink` does not need the id as a column of its own: `SELECT ai.invoice_num, deeplink('AP_INVOICE', ai.invoice_id) AS invoice_url FROM …` works too.

Shorter forms:

```sql
SELECT ai.invoice_num, s.segment1,
       deeplink(ai.invoice_id),          -- AP_INVOICE_URL: the link from the table and column
       deeplink(s.segment1),             -- SUPPLIER_URL
       deeplink('PO', ai.po_header_id)   -- PO_URL: the name written, the column named after it
FROM ap_invoices_all ai
LEFT JOIN poz_suppliers_v s ON s.vendor_id = ai.vendor_id
```

- Without a name, the driver takes the link whose table and column (SOURCE_COLUMNS of `SHOW DEEPLINKS`) are exactly the column's: `ai` must be a table of the FROM list, or the column bare when the query reads one table. It never guesses from a column's name alone: `ai.po_header_id` of AP_INVOICES_ALL is no catalog column, and PO_HEADERS_ALL.PO_HEADER_ID is the key of both PO and PURCHASE_AGREEMENT — write `deeplink('PO', …)` there.
- Without `AS`, the column is named after the link: AP_INVOICE_URL, SUPPLIER_URL, … Two links of one kind need a name each (`AS name`, or a plain name without AS).

## 2. The records you can link to

`SHOW DEEPLINKS` lists them; `DESCRIBE DEEPLINK name` shows one. Neither asks Fusion anything.

| Name | Record | Give it |
|---|---|---|
| AP_INVOICE | Supplier invoice | AP_INVOICES_ALL.INVOICE_ID |
| AP_PAYMENT | Payment | AP_CHECKS_ALL.CHECK_ID |
| AR_INVOICE | Receivables transaction (invoice, credit memo, …) | RA_CUSTOMER_TRX_ALL.CUSTOMER_TRX_ID |
| EXPENSE_REPORT | Expense report | EXM_EXPENSE_REPORTS.EXPENSE_REPORT_ID |
| PO | Purchase order | PO_HEADERS_ALL.PO_HEADER_ID |
| PURCHASE_AGREEMENT | Purchase agreement | PO_HEADERS_ALL.PO_HEADER_ID of an agreement |
| SALES_ORDER | Sales order | DOO_HEADERS_ALL.HEADER_ID |
| SUPPLIER | Supplier | POZ_SUPPLIERS.SEGMENT1 or POZ_SUPPLIERS_V.SEGMENT1 (the supplier number, leading zeros kept) |
| SUPPLIER_POUSER | Supplier, as the procurement agent's page (Edit Supplier for a user who may edit suppliers) | POZ_SUPPLIERS.SEGMENT1 — by name only |
| GL_JOURNAL | Journal, on Fusion's Edit Journal page (read-only once posted) | GL_JE_HEADERS.JE_BATCH_ID, GL_JE_HEADERS.JE_HEADER_ID — two keys, by name only |
| FA_TRANSACTION | Asset transaction (addition, adjustment, …) in a book | FA_TRANSACTION_HEADERS.TRANSACTION_HEADER_ID, FA_TRANSACTION_HEADERS.BOOK_TYPE_CODE — two keys, by name only |
| FA_DEPRECIATION | Depreciation of an asset in a period | the ledger (FA_BOOK_CONTROLS.SET_OF_BOOKS_ID), FA_DEPRN_SUMMARY.ASSET_ID, PERIOD_COUNTER, BOOK_TYPE_CODE — four keys, by name only |
| AR_RECEIPT | Receipt, on Fusion's **Edit Receipt** page (action EDIT: Fusion has no working view of a receipt); when the number repeats in the business unit, Fusion shows the list of those receipts to pick from | AR_CASH_RECEIPTS_ALL.RECEIPT_NUMBER, FUN_ALL_BUSINESS_UNITS_V.BU_NAME — two keys, by name only |
| CE_BANK_STATEMENT | Bank statement | CE_STATEMENT_HEADERS.STATEMENT_HEADER_ID |
| CE_EXTERNAL_TRANSACTION | External cash transaction | CE_EXTERNAL_TRANSACTIONS.TRANSACTION_ID (not EXTERNAL_TRANSACTION_ID, which opens an empty page) |
| AP_PPR | Payment process request | AP_INV_SELECTION_CRITERIA_ALL.CHECKRUN_ID |
| AP_PAYMENT_FILE | Payment file | IBY_PAY_INSTRUCTIONS_ALL.PAYMENT_INSTRUCTION_ID |
| SLA_JOURNAL | Subledger journal entry (View Journal Entry) | XLA_AE_HEADERS.APPLICATION_ID, XLA_AE_HEADERS.AE_HEADER_ID — two keys, by name only |
| FA_ASSET | Asset in one book | FA_BOOKS.BOOK_TYPE_CODE, FA_BOOKS.ASSET_ID — two keys, by name only |
| COST_ACCOUNTING_DISTRIBUTIONS | The cost transactions of a cost distribution (Review Cost Accounting Distributions) | CST_COST_DISTRIBUTIONS.DISTRIBUTION_ID |
| RECEIPT_ACCTG_DISTRIBUTIONS | A receipt accounting transaction (Review Receipt Accounting Distributions; Fusion shows a message "Definition name 1 of type Attribute is invalid" above it) | CMR_RCV_EVENTS.ACCOUNTING_EVENT_ID |
| WIE_WORK_ORDER | Manufacturing work order | WIE_WORK_ORDERS_B.WORK_ORDER_ID — by name only |

The driver does not check which kind of document an id belongs to: a `PO` link for an agreement's id, or the other way round, opens the wrong page or none.

"By name only": `deeplink(column)` never picks it; write the name. A page that needs a role opens only for users who have it; a link is no permission.

STATUS says how far a link was checked: VERIFIED (the record's page opened on a test environment), KNOWN_ISSUE (the right record, with a message of Fusion's on the page — RECEIPT_ACCTG_DISTRIBUTIONS), ROLE_DEPENDENT (a page of one role — SUPPLIER_POUSER), UNVERIFIED (from Oracle's documentation, not opened record by record: AP_PAYMENT, EXPENSE_REPORT, PO, PURCHASE_AGREEMENT, SALES_ORDER, SUPPLIER).

AR_RECEIPT opens the receipt for editing: the page saves what a user with the right changes there. Every other link is a VIEW.

```sql
SELECT r.receipt_number, r.receipt_date, r.amount, b.bu_name,
       deeplink('AR_RECEIPT', r.receipt_number, b.bu_name) AS receipt_url
FROM ar_cash_receipts_all r
JOIN fun_all_business_units_v b ON b.bu_id = r.org_id
FETCH FIRST 10 ROWS ONLY
```

The columns of both commands: NAME, OBJECT_TYPE, ACTION (VIEW, or EDIT for AR_RECEIPT; set by the driver, never by the query), KEY_NAMES, SOURCE_COLUMNS, URL_PATTERN, STATUS. URL_PATTERN is the link of this connection's host with `${value}` where the id goes, for DBeaver's URL format on an id column (below). For a link of several keys KEY_NAMES and SOURCE_COLUMNS list them in order, separated by `;`, and URL_PATTERN is NULL: a URL format fills one value, so use the `deeplink` column.

### Links of several keys

```sql
SELECT b.asset_id, b.book_type_code,
       deeplink('FA_ASSET', b.book_type_code, b.asset_id) AS asset_url
FROM fa_books b
WHERE b.date_ineffective IS NULL
FETCH FIRST 10 ROWS ONLY

SELECT h.name, deeplink('GL_JOURNAL', h.je_batch_id, h.je_header_id) AS journal_url
FROM gl_je_headers h
FETCH FIRST 10 ROWS ONLY

SELECT h.ae_header_id, h.event_type_code,
       deeplink('SLA_JOURNAL', h.application_id, h.ae_header_id) AS sla_url
FROM xla_ae_headers h
FETCH FIRST 10 ROWS ONLY
```

The columns go in the order of KEY_NAMES, all from the same row (a key shown with `=value` there, such as FA_DEPRECIATION's `pEntityCode=DEPRECIATION`, takes no column). When any of them is NULL, the link is NULL.

```sql
SELECT d.asset_id, d.period_counter,
       deeplink('FA_DEPRECIATION', c.set_of_books_id, d.asset_id, d.period_counter, d.book_type_code) AS deprn_url
FROM fa_deprn_summary d JOIN fa_book_controls c ON c.book_type_code = d.book_type_code
FETCH FIRST 10 ROWS ONLY
```

### Examples by record

Copy one, run it, then set the URL format on the link column (section 3). Columns not needed for the link are only there to see which record it is.

**Payables and payments**

```sql
SELECT ai.invoice_num, ai.invoice_amount, deeplink(ai.invoice_id)
FROM ap_invoices_all ai ORDER BY ai.creation_date DESC FETCH FIRST 10 ROWS ONLY

SELECT c.check_number, c.amount, c.currency_code, deeplink(c.check_id)
FROM ap_checks_all c ORDER BY c.creation_date DESC FETCH FIRST 10 ROWS ONLY

SELECT r.checkrun_name, deeplink(r.checkrun_id)
FROM ap_inv_selection_criteria_all r ORDER BY r.checkrun_id DESC FETCH FIRST 10 ROWS ONLY

SELECT p.payment_instruction_id, deeplink(p.payment_instruction_id)
FROM iby_pay_instructions_all p ORDER BY p.payment_instruction_id DESC FETCH FIRST 10 ROWS ONLY

SELECT r.expense_report_num, r.expense_report_total, deeplink(r.expense_report_id)
FROM exm_expense_reports r ORDER BY r.creation_date DESC FETCH FIRST 10 ROWS ONLY
```

**Receivables**

```sql
SELECT t.trx_number, t.trx_date, deeplink(t.customer_trx_id)
FROM ra_customer_trx_all t ORDER BY t.creation_date DESC FETCH FIRST 10 ROWS ONLY

-- opens the receipt for editing; a number repeated in the business unit opens the list of those receipts
SELECT r.receipt_number, r.amount, b.bu_name,
       deeplink('AR_RECEIPT', r.receipt_number, b.bu_name) AS receipt_url
FROM ar_cash_receipts_all r JOIN fun_all_business_units_v b ON b.bu_id = r.org_id
ORDER BY r.creation_date DESC FETCH FIRST 10 ROWS ONLY
```

**General ledger and subledger accounting**

```sql
SELECT h.name, h.period_name, deeplink('GL_JOURNAL', h.je_batch_id, h.je_header_id) AS journal_url
FROM gl_je_headers h ORDER BY h.creation_date DESC FETCH FIRST 10 ROWS ONLY

SELECT h.ae_header_id, h.event_type_code, deeplink('SLA_JOURNAL', h.application_id, h.ae_header_id) AS sla_url
FROM xla_ae_headers h ORDER BY h.creation_date DESC FETCH FIRST 10 ROWS ONLY
```

**Cash management**

```sql
SELECT h.statement_number, deeplink(h.statement_header_id)
FROM ce_statement_headers h ORDER BY h.creation_date DESC FETCH FIRST 10 ROWS ONLY

SELECT e.transaction_id, e.amount, deeplink(e.transaction_id)
FROM ce_external_transactions e ORDER BY e.creation_date DESC FETCH FIRST 10 ROWS ONLY
```

**Assets**

```sql
SELECT b.asset_id, b.book_type_code, deeplink('FA_ASSET', b.book_type_code, b.asset_id) AS asset_url
FROM fa_books b WHERE b.date_ineffective IS NULL FETCH FIRST 10 ROWS ONLY

SELECT t.transaction_header_id, t.transaction_type_code,
       deeplink('FA_TRANSACTION', t.transaction_header_id, t.book_type_code) AS trx_url
FROM fa_transaction_headers t ORDER BY t.transaction_header_id DESC FETCH FIRST 10 ROWS ONLY

SELECT d.asset_id, d.period_counter,
       deeplink('FA_DEPRECIATION', c.set_of_books_id, d.asset_id, d.period_counter, d.book_type_code) AS deprn_url
FROM fa_deprn_summary d JOIN fa_book_controls c ON c.book_type_code = d.book_type_code
FETCH FIRST 10 ROWS ONLY
```

**Procurement, suppliers and orders**

```sql
-- PO_HEADER_ID is the key of orders and agreements: name the link
SELECT p.segment1, p.type_lookup_code, deeplink('PO', p.po_header_id) AS po_url
FROM po_headers_all p WHERE p.type_lookup_code = 'STANDARD' FETCH FIRST 10 ROWS ONLY

SELECT p.segment1, p.type_lookup_code, deeplink('PURCHASE_AGREEMENT', p.po_header_id) AS agreement_url
FROM po_headers_all p WHERE p.type_lookup_code IN ('BLANKET', 'CONTRACT') FETCH FIRST 10 ROWS ONLY

SELECT s.segment1, s.vendor_name, deeplink(s.segment1)
FROM poz_suppliers_v s FETCH FIRST 10 ROWS ONLY

SELECT s.segment1, deeplink('SUPPLIER_POUSER', s.segment1) AS supplier_url
FROM poz_suppliers s FETCH FIRST 10 ROWS ONLY

SELECT h.order_number, h.status_code, deeplink(h.header_id)
FROM doo_headers_all h WHERE h.submitted_flag = 'Y' ORDER BY h.creation_date DESC FETCH FIRST 10 ROWS ONLY
```

**Manufacturing and costing**

```sql
SELECT w.work_order_number, deeplink('WIE_WORK_ORDER', w.work_order_id) AS wo_url
FROM wie_work_orders_b w ORDER BY w.creation_date DESC FETCH FIRST 10 ROWS ONLY

SELECT d.distribution_id, d.cost_transaction_type, deeplink(d.distribution_id)
FROM cst_cost_distributions d ORDER BY d.distribution_id DESC FETCH FIRST 10 ROWS ONLY

SELECT e.source_doc_number, e.transaction_type_code, deeplink(e.accounting_event_id)
FROM cmr_rcv_events e ORDER BY e.accounting_event_id DESC FETCH FIRST 10 ROWS ONLY
```

## 3. Clickable links in DBeaver

1. Run the query.
2. On the link column (INVOICE_URL): **View/Format → Set INVOICE_URL transform → URL**. If DBeaver asks for a pattern, write `${value}`.
3. Click a link: the page opens in your browser. If Fusion asks you to log in, log in there; the driver never opens a browser for a link.

Instead of a link column you can put the URL format on the id column itself, with the pattern from URL_PATTERN of `DESCRIBE DEEPLINK name`. Use that only for numeric ids that DBeaver shows without thousands separators; for supplier numbers or other text with spaces or signs such as `&`, `#` or `%`, use the `deeplink` column: the driver encodes the value, a pattern does not. Check once that DBeaver does not encode the whole link again.

Other clients show the links as plain text.

## 4. Rules of the deeplink function

`deeplink(['NAME',] [alias.]column [, column …]) [[AS] link_name]`

- The name is one of the names above, in quotes (any case), or left out for a link of one key that is not "by name only" (section 1). Each column is a column, qualified or not; not an expression, a literal or a `?`. A link of several keys takes them all, in order.
- The call is a whole item of the select list, optionally followed by a plain name without quotes (with or without `AS`); else the column is NAME_URL. The result's column names must all be different (in any case).
- Only in one plain SELECT sent to Fusion: joins, LEFT JOIN, WHERE (also with `?` parameters), ORDER BY the source columns, FETCH FIRST and OFFSET are fine.
- Not with `*` or `alias.*` (name the columns), DISTINCT, GROUP BY, HAVING, aggregates, UNION and other set operations, WITH, subqueries, a second statement, ORDER BY the link (its name or position) or a position past the select list: sort by the id column instead.
- Not in WHERE, ORDER BY or an expression, and not in queries that run in DuckDB or read RODS or REST, in imports (`CREATE TABLE DUCK.x AS …`) or views. Such a statement is refused before anything runs.
- `pkg.deeplink(…)`, a column named `"DEEPLINK"`, and the word in comments or text are left alone.
- A numeric key must be digits only, kept exactly however long. A supplier number is used as it is: spaces, case and leading zeros kept.

## 5. Messages and what to do

| SQLState | When | What to do |
|---|---|---|
| 42000 | Unknown name, wrong number of arguments, a `?` for the name or column, a quoted name, two result columns with one name, a column without a name whose link cannot be told (not a catalog column, or the key of two kinds) | Correct the call; write the name: `deeplink('PO', p.po_header_id)`; `SHOW DEEPLINKS` lists the names |
| 0A000 | The call where it is not read (see section 4) | Move it into a plain SELECT item, or read the id and build the link later |
| 22018 | A numeric key column holds something that is not a whole number | Give the column the documents' id; the message names the column, not the value |
| 08001 | The connection's address has no DNS host name, or uses a port other than 443 | Connect by the Fusion host name on the standard HTTPS port |

## 6. Limits

- A link opens the record only for users who may see it; a link in a result is no permission.
- Links hold this connection's host and the record's id. A result you export or keep (HISTORY, a file) holds them too.
- Links are for the connection's own Fusion host, on HTTPS port 443.
- Which records open is checked for the paths Oracle documents; the pages themselves may change with Fusion updates.
