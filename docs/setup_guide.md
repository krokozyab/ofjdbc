# Setup & Configuration Guide

This guide provides detailed instructions for setting up the OFJDBC driver in your SQL client.

## 🛠 Prerequisites

- **Oracle Fusion Access:** Valid credentials with access to Oracle Fusion reporting (via WSDL).
- **JDK/JRE:** Java 11 or later. DBeaver and IntelliJ IDEA bring their own.
- **IDE:** A JDBC-compliant tool like DBeaver, DbVisualizer, or IntelliJ IDEA.

## 📝 Installation

1.  **Download the Driver:**
    Download the latest version (`orfujdbc-1.0-SNAPSHOT.jar`) from the [Releases page](https://github.com/krokozyab/ofjdbc/releases).
    `ofjdbc-demo.db` in the same release is only for the [Training Project](training_demo.md): a fictional company to learn on, without a Fusion account.

2.  **Setup Fusion Reports:**
    Download the four files and upload them into the `/Shared Folders/Custom/Financials` folder of your Fusion instance (Catalog → **Upload**), data models first: [DM_ARB.xdmz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/DM_ARB.xdmz), [DM_ARB2_V3.xdmz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/DM_ARB2_V3.xdmz), [RP_ARB.xdoz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/RP_ARB.xdoz), [RP_ARB2_V3.xdoz](https://github.com/krokozyab/ofjdbc/raw/master/otbireport/RP_ARB2_V3.xdoz).
    The driver uses `DM_ARB2_V3` by itself: wide and large results come back several times faster and queries may be longer than 32 KB; `DM_ARB` covers the few queries the newer model cannot take and older driver versions. `CHECK SETUP` shows what the driver finds.
    *Note: You can use a different folder; then name it in the connection URL (`jdbc:wsdl://<host>/<folder>`), and point each report to the data model in that folder (open the report → **Edit** → data model).*

## ⚙️ Configuration (Step-by-Step)

1.  **Place the Driver File:** Save the downloaded JAR file to a permanent location on your computer.
2.  **Register the Driver:** Open your IDE (DBeaver, DBVisualizer, IntelliJ) and open the Driver Manager to register a new driver.
3.  **Driver Settings:**
    *   **Class Name:** `my.jdbc.wsdl_driver.WsdlDriver`
    *   **Library:** Select the JAR file you saved.
    *   **URL Template (DBeaver, required to connect by Host):** `jdbc:wsdl://{host}/xmlpserver/services/ExternalReportWSSService?WSDL:{database}` — in the connection, **Database** is then the path of the report, `/Custom/Financials/RP_ARB.xdo`.
        The short template `jdbc:wsdl://{host}/{database}` works too; **Database** is then the catalog folder (`/Custom/Financials`), or empty for that folder.

    <img src="../pics/demo_driver.png" alt="driver settings with the class name and the URL template" width="600"/>

    <img src="../pics/setup_1.png" alt="dbeaver setup 1" width="600"/>
    <img src="../pics/setup_2.png" alt="dbeaver setup 2" width="600"/>

4.  **Create Connection:** Create a new database connection using the driver you just registered.

    <img src="../pics/setup_3.png" alt="dbeaver setup 3" width="600"/>

5.  **Connection Details:**
    *   **JDBC URL:** `jdbc:wsdl://<your-server>.oraclecloud.com/Custom/Financials` (or the long form `jdbc:wsdl://<your-server>.oraclecloud.com/xmlpserver/services/ExternalReportWSSService?WSDL:/Custom/Financials/RP_ARB.xdo`)
    *   **Username/Password:** Your Oracle Fusion credentials.

    <img src="../pics/setup_4.png" alt="dbeaver setup 4" width="600"/>
    <img src="../pics/setup_5.png" alt="dbeaver setup 5" width="600"/>
    <img src="../pics/setup_6.png" alt="dbeaver setup 6" width="600"/>

6.  **Windows Users:** Enable view indexes in driver settings if required.

    <img src="../pics/indexes_meta.png" alt="indexes setting" width="600"/>

7.  **Keys and ER diagrams (DBeaver):** in the driver's **Advanced parameters** tab keep **Driver supports constraints** and **Driver supports references** ticked. Without them tables have no Keys, Foreign Keys and References folders, and View Diagram shows a table alone, without its related tables. After changing them, disconnect and connect again.

## 🩺 If Something Does Not Work

1.  **Run `CHECK SETUP`** in the SQL editor of the connection. It answers with one row per step, each OK, WARNING, FAILED or OFF with what to do:
    *   **DRIVER** — the JAR your tool loaded and when it was built: after an update, check that this is the new one.
    *   **SERVER**, **LOGIN** — where the driver connects and as whom.
    *   **REPORT** rows — whether the reports are in the folder of the URL and readable for your user.
    *   **QUERY** — `SELECT 1 FROM DUAL` and how long it took, or the error.
2.  **Report not found** — the error names the folder and files the driver looked for. Check the folder in the URL, that the report files are uploaded to it, and that your role may read them.
3.  **`ORA-00942` / `ORA-00904`** — the error lists the tables of your query and the names it knows that are close to the one you wrote, from the local metadata cache. `FIND FUSION TABLE '%part%'` and `FIND FUSION COLUMN 'NAME'` search further.
4.  **A query stops after 120 seconds** — it is not sent again, and the message says how to make it faster. To wait longer, add `-Dofjdbc.http.readTimeout=600` on a line after `-vmargs` in `dbeaver.ini`, or set `OFJDBC_HTTP_READ_TIMEOUT=600`.
5.  **DBeaver hangs, Cancel does nothing** — tasks in the **Background Tasks** view stay at *Cancel Requested* (a table's data, *Background parsing job*, *Loading … Columns*). This is a lock inside DBeaver itself (seen in 26.3): the SQL editor's query analysis and a data read wait on each other while DBeaver loads a table's columns; the driver is not involved and only a restart of DBeaver ends it. It is most likely right after the metadata cache was cleared, while columns still come from Fusion. To avoid it: **Window → Preferences** (macOS: **DBeaver → Settings**) → **Editors → SQL Editor → Code Editor**, group **Query Analysis**, untick **Read database table/columns for semantic analysis**. The editor then no longer reads columns while you type; if **Code Completion → Completion engine** is *Semantic*, set it to *Legacy* or *Combine proposals* so that tables and columns are still completed.
6.  **`Several commands were sent as one statement`** — run the text as a script: Option+X on macOS, Alt+X elsewhere, with nothing selected.
7.  **`authType '…' is not known`** — a typo in the setting: use `BASIC`, `BEARER`, `BROWSER` or `OAUTH`.
8.  **`HELP`** lists every driver command with an example; `HELP DUCK` or `HELP JOIN KEYS` shows one area or command.

## 💡 Tips for DBeaver Users

1.  **Avoid Root Refresh:** Don’t right-click → Refresh on the “Indexes” folder of your connection root. This triggers a massive schema-wide metadata scan.
2.  **Expand Individually:** Expand the connection, then the **Tables** node, find your target table, and **only then** expand its **Indexes** subnode.
3.  **Scripting:** If you need a full index list, query `ALL_INDEXES` or `ALL_IND_COLUMNS` via SQL instead of using the UI tree.
4.  **Links from query results:** in the result of your own SELECT, select a row and open the **References** panel, or Ctrl/Cmd-click a key value, to go to the related rows. It works for columns read as they are from a table, also under an alias; a key of two columns (an invoice line: `INVOICE_ID`, `LINE_NUMBER`) needs both columns in the result.
5.  **Key settings:** `inferredForeignKeys`, `nameMatchedForeignKeys` and `slaForeignKeys` are listed in **Edit Connection → Driver properties**; set them there instead of in the URL. See [configuration](environment-variables.md).

## 🔄 Cache Management

The driver uses a local DuckDB database to cache metadata.
*   **Location:** `~/.ofjdbc/metadata.db`
*   **Invalidation:** If you update the driver or schema changes significantly, run `CLEAR METADATA CACHE` in a SQL editor and refresh the connection (F5); DUCK tables and history are kept. Deleting `metadata.db` and `metadata.db.wal` with DBeaver closed does the same.
