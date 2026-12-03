"""Qafila margin mart, end to end: your capstone pipeline.

    cd labs
    uv run python capstone/pipeline.py                  # the whole pipeline, November batch fixed
    uv run python capstone/pipeline.py --batch broken   # the contract must block: the mart is not refreshed
    uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month only

Each step below names the lab whose code it reuses. Replace each NotImplementedError with your own code; the
steps you have not built yet are reported, not fatal, so you can run the file at any point. The run writes
labs/artifacts/capstone/run_report.json (row counts, test results and run time per step): commit a copy of it as
evidence. The brief and the rubric are in capstone/README.md.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

LABS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LABS))

import qafila as Q  # noqa: E402
import contract_gate as G  # noqa: E402

OUT = Q.ARTIFACTS / "capstone"
DB = OUT / "qafila.duckdb"
REPORT: dict = {"steps": [], "row_counts": {}, "tests": {}}


def step(fn):
    """Run a step, time it, and record it in the report; a step not built yet is reported, not fatal."""
    def run(*args, **kwargs):
        t = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
            status = "done"
        except NotImplementedError as e:
            result, status = None, f"not built yet ({e})"
        REPORT["steps"].append({"step": fn.__name__, "status": status, "seconds": round(time.perf_counter() - t, 2)})
        print(f"{fn.__name__:22s} {status} in {REPORT['steps'][-1]['seconds']} s")
        return result
    return run


@step
def land_raw():
    """Raw layer: the nightly extracts as they arrived (supplied)."""
    OUT.mkdir(parents=True, exist_ok=True)
    con = Q.warehouse(DB, history=False)
    con.execute("CREATE OR REPLACE VIEW products AS SELECT * FROM raw.products")
    con.close()


@step
def ingest_supplier_api() -> int:
    """Incremental, idempotent load of the supplier price API: a key per version and a stored cursor (Lab 2.1)."""
    import urllib.error
    import urllib.parse
    import urllib.request

    def get(url: str, params: dict, tries: int = 6) -> dict:
        """One page, with retries: 429 waits Retry-After, 503 and network errors back off 0.5, 1, 2 ... s."""
        for attempt in range(tries):
            try:
                with urllib.request.urlopen(f"{url}/prices?{urllib.parse.urlencode(params)}", timeout=10) as r:
                    return json.loads(r.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    time.sleep(float(e.headers.get("Retry-After", "0.5")))
                elif e.code >= 500:
                    time.sleep(0.5 * 2 ** attempt)
                else:
                    raise
            except urllib.error.URLError:
                time.sleep(0.5 * 2 ** attempt)
        raise RuntimeError(f"supplier API still failing after {tries} tries")

    con = Q.connect(DB)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute("""CREATE TABLE IF NOT EXISTS raw.supplier_prices (
        price_id VARCHAR, product_id VARCHAR, supplier_name VARCHAR, cost VARCHAR, currency VARCHAR, unit VARCHAR,
        valid_from DATE, updated_at TIMESTAMPTZ, incoterm VARCHAR, loaded_at TIMESTAMPTZ DEFAULT now(),
        PRIMARY KEY (price_id, updated_at))""")
    con.execute("CREATE TABLE IF NOT EXISTS raw._load_state (source VARCHAR PRIMARY KEY, cursor VARCHAR, updated TIMESTAMPTZ)")
    cols = ["price_id", "product_id", "supplier_name", "cost", "currency", "unit", "valid_from", "updated_at", "incoterm"]

    row = con.execute("SELECT cursor FROM raw._load_state WHERE source = 'supplier_prices'").fetchall()
    since = row[0][0] if row else ""
    api = Q.SupplierAPI(release=2)                    # everything published up to 31 October
    try:
        records, params = [], {"updated_since": since}
        while True:
            page = get(api.url, params)
            records += page["data"]
            if not page["next_cursor"]:
                break
            params = {"cursor": page["next_cursor"]}
    finally:
        api.stop()

    before = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0]
    if records:
        con.executemany(f"INSERT OR IGNORE INTO raw.supplier_prices ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                        [[r.get(c) for c in cols] for r in records])
        con.execute("INSERT OR REPLACE INTO raw._load_state VALUES ('supplier_prices', ?, now())",
                    [max(r["updated_at"] for r in records)])
    new = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0] - before
    con.close()
    REPORT["api_new_rows"] = new
    print(f"  supplier API: {len(records)} records fetched since '{since}', {new} new versions inserted")
    return new


@step
def ingest_supplier_changes() -> int:
    """Apply the change feed by log position and keep supplier history as a type 2 table (Lab 2.3)."""
    S = Q.posix(Q.RAW / "suppliers")
    con = Q.connect(DB)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute(f"""CREATE OR REPLACE TABLE raw.supplier_history AS
    WITH feed AS (                         -- one row per change: duplicates removed, ordered by log position (lsn)
        SELECT op, before, after, source.lsn AS lsn, make_timestamptz(source.ts_ms * 1000) AS changed_at
        FROM read_json('{S}/supplier_changes.jsonl', format = 'newline_delimited')
        QUALIFY row_number() OVER (PARTITION BY source.lsn ORDER BY ts_ms) = 1
    ),
    versions AS (                          -- the 1 August snapshot, then every create, update and delete
        SELECT * EXCLUDE (supplier_id), supplier_id, TIMESTAMPTZ '2026-08-01 00:00:00+03' AS valid_from,
               0 AS lsn, false AS is_delete
        FROM read_csv('{S}/suppliers_2026-08-01.csv', all_varchar = true)
        UNION ALL BY NAME
        SELECT unnest(after), changed_at AS valid_from, lsn, false AS is_delete FROM feed WHERE op IN ('c', 'u')
        UNION ALL BY NAME
        SELECT before.supplier_id AS supplier_id, changed_at AS valid_from, lsn, true AS is_delete FROM feed WHERE op = 'd'
    ),
    ranged AS (                            -- each version ends where the next change of the same supplier starts
        SELECT *, lead(valid_from) OVER (PARTITION BY supplier_id ORDER BY lsn) AS valid_to FROM versions
    )
    SELECT supplier_id, name_en, name_ar, country, currency, CAST(payment_terms_days AS VARCHAR) AS payment_terms_days,
           contact_name, contact_email, iban, contract_ref, valid_from, valid_to
    FROM ranged WHERE NOT is_delete ORDER BY supplier_id, valid_from""")
    n, current, overlaps = con.execute("""SELECT
        (SELECT count(*) FROM raw.supplier_history),
        (SELECT count(*) FROM raw.supplier_history WHERE valid_to IS NULL),
        (SELECT count(*) FROM raw.supplier_history a JOIN raw.supplier_history b USING (supplier_id)
         WHERE a.valid_from < b.valid_from AND coalesce(a.valid_to, TIMESTAMPTZ '9999-12-31 00:00:00+00') > b.valid_from)
        """).fetchall()[0]
    con.close()
    REPORT["supplier_history"] = {"versions": n, "current": current, "overlaps": overlaps}
    print(f"  supplier history: {n} versions, {current} current, {overlaps} overlapping ranges")
    return n


@step
def contract_gate(batch_file: str) -> bool:
    """Land the November batch and run the ODCS contract; True when the refresh may go on (Lab 3.3)."""
    contract = G.load(LABS / "contracts" / "supplier_prices.odcs.yaml")
    path = Q.posix(Q.RAW / "supplier_api" / batch_file)
    con = Q.connect(DB)
    # the batch lands in a quarantine table first; nothing downstream reads it
    con.execute(f"CREATE OR REPLACE TABLE raw.incoming AS SELECT * FROM read_json('{path}', format = 'newline_delimited')")
    results = G.run(con, contract, "raw.incoming")
    failed = [r["id"] for r in results if not r["passed"]]
    REPORT["contract_batch"] = batch_file
    REPORT["contract_checks"] = {r["id"]: r["passed"] for r in results}
    REPORT["contract_failed_checks"] = failed
    if failed:
        con.close()
        print(f"  contract: {len(failed)} of {len(results)} checks failed on {batch_file}: {failed}")
        return False                         # exactly False: main() then skips the refresh
    cols = ["price_id", "product_id", "supplier_name", "cost", "currency", "unit", "valid_from", "updated_at", "incoterm"]
    have = {r[0] for r in con.execute("SELECT column_name FROM (DESCRIBE raw.incoming)").fetchall()}
    select = ", ".join(c if c in have else f"NULL AS {c}" for c in cols)
    before = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0]
    con.execute(f"INSERT OR IGNORE INTO raw.supplier_prices ({', '.join(cols)}) SELECT {select} FROM raw.incoming")
    added = con.execute("SELECT count(*) FROM raw.supplier_prices").fetchall()[0][0] - before
    con.close()
    print(f"  contract: all {len(results)} checks passed on {batch_file}; {added} new price versions landed")
    return True


@step
def build_models() -> dict:
    """Staging, dimensions, the fact at order-line grain and the monthly mart (Labs 3.1 and 3.2)."""
    con = Q.connect(DB)
    # the models in labs/models run in dependency order (Q.MODEL_ORDER): stg -> dims -> fct_order_line -> margin_monthly
    built = Q.build_models(con)
    counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in built}
    con.close()
    print(f"  built {len(built)} models; fct_order_line has {counts['mart.fct_order_line']:,} rows")
    return counts


@step
def backfill(month: str) -> int:
    """After a fix, rebuild one month of the monthly mart and leave the other months as they were (Lab 3.4)."""
    raise NotImplementedError("your code here")


@step
def run_tests() -> dict:
    """Grain, keys, relationships and the reconciliation with finance's five answers (Lab 3.1)."""
    con = Q.connect(DB)
    zero = {   # each query counts the rows that break the rule: 0 means pass
        "fct_grain_one_row_per_order_line":
            "SELECT count(*) - count(DISTINCT (order_id, line_no)) FROM mart.fct_order_line",
        "fct_keys_not_null":
            "SELECT count(*) FROM mart.fct_order_line WHERE order_id IS NULL OR line_no IS NULL OR customer_id IS NULL OR product_id IS NULL",
        "fct_customer_in_dim":
            "SELECT count(*) FROM mart.fct_order_line f ANTI JOIN mart.dim_customer d USING (customer_id)",
        "fct_product_in_dim":
            "SELECT count(*) FROM mart.fct_order_line f ANTI JOIN mart.dim_product d USING (product_id)",
        "fct_supplier_version_found":
            "SELECT count(*) FROM mart.fct_order_line f ANTI JOIN mart.dim_supplier d USING (supplier_key)",
        "fct_every_line_costed":
            "SELECT count(*) FROM mart.fct_order_line WHERE cost IS NULL OR cost <= 0",
        "fct_only_confirmed_orders":
            "SELECT count(*) FROM mart.fct_order_line f JOIN stg.orders o USING (order_id) WHERE o.status <> 'confirmed'",
        "freight_allocated_once":
            "SELECT count(*) FROM (SELECT f.order_id FROM mart.fct_order_line f JOIN stg.shipments s USING (order_id) "
            "GROUP BY f.order_id, s.freight_sar HAVING abs(sum(f.freight) - s.freight_sar) > 0.01)",
        "dim_supplier_no_overlaps":
            "SELECT count(*) FROM mart.dim_supplier a JOIN mart.dim_supplier b USING (supplier_id) "
            "WHERE a.valid_from < b.valid_from AND a.valid_to > b.valid_from",
        "supplier_prices_unique_versions":
            "SELECT count(*) - count(DISTINCT (price_id, updated_at)) FROM raw.supplier_prices",
    }
    tests = {name: con.execute(q).fetchall()[0][0] == 0 for name, q in zero.items()}

    # finance's five questions, each answered from the mart and compared within one riyal
    lines = """(SELECT f.*, strftime(f.order_date, '%Y-%m') AS month, c.city, c.customer_type, p.category,
                       coalesce(s.country, 'Unknown') AS country
                FROM mart.fct_order_line f JOIN mart.dim_customer c USING (customer_id)
                JOIN mart.dim_product p USING (product_id) LEFT JOIN mart.dim_supplier s USING (supplier_key))"""
    questions = {"q1_monthly": ["month"], "q2_type_city": ["customer_type", "city"], "q3_country_at_order": ["country"],
                 "q4_category_month": ["category", "month"], "q5_city_after_freight": ["city"]}
    answers = Q.reference("finance_answers")
    for q, keys in questions.items():
        k = ", ".join(keys)
        mine = {tuple(r[:-4]): r[-4:] for r in con.execute(
            f"SELECT {k}, sum(revenue), sum(cost), sum(revenue) - sum(cost), sum(revenue) - sum(cost) - sum(freight) "
            f"FROM {lines} GROUP BY {k}").fetchall()}
        ok = len(mine) == len(answers[q])
        for a in answers[q]:
            got = mine.get(tuple(a[x] for x in keys))
            if got is None:
                ok = False
                continue
            rev, cost, margin, after = (float(v) for v in got)
            ok &= abs(rev - a["revenue"]) < 1 and abs(cost - a["cost"]) < 1 and abs(margin - a["margin"]) < 1
            if "margin_after_freight" in a:
                ok &= abs(after - a["margin_after_freight"]) < 1
        tests[f"reconcile_{q}"] = ok
    con.close()
    REPORT["tests"].update(tests)
    print(f"  {sum(tests.values())} of {len(tests)} tests passed")
    return tests


@step
def write_iceberg() -> int:
    """The mart as an Iceberg table partitioned by month of the order date (Lab 4.1)."""
    raise NotImplementedError("your code here")


@step
def govern() -> dict:
    """Minimise, mask for the analyst role in its own database, and test access (Lab 4.4)."""
    raise NotImplementedError("your code here")


def report():
    with Q.connect(DB) as con:
        for (schema, table) in con.execute("SELECT table_schema, table_name FROM information_schema.tables "
                                            "WHERE table_schema IN ('raw', 'stg', 'mart') ORDER BY 1, 2").fetchall():
            REPORT["row_counts"][f"{schema}.{table}"] = con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchall()[0][0]
    (OUT / "run_report.json").write_text(json.dumps(REPORT, indent=1, default=str), encoding="utf-8")
    passed = sum(1 for v in REPORT["tests"].values() if v)
    print(f"\n{passed} of {len(REPORT['tests'])} tests passed; report: {(OUT / 'run_report.json').relative_to(LABS).as_posix()}")
    for k, v in REPORT["tests"].items():
        print(("PASS " if v else "FAIL ") + k)
    return REPORT


def main(batch: str = "fixed", backfill_month: str | None = None) -> dict:
    t = time.perf_counter()
    land_raw()
    ingest_supplier_api()
    ingest_supplier_changes()
    ok = contract_gate("batch_2026-11-01.jsonl" if batch == "broken" else "batch_2026-11-01_fixed.jsonl")
    if ok is False:
        print("contract failed:", REPORT.get("contract_failed_checks"), "- the mart is not refreshed")
        REPORT["mart_refreshed"] = False
    else:
        build_models()
        if backfill_month:
            backfill(backfill_month)
        run_tests()
        write_iceberg()
        govern()
        REPORT["mart_refreshed"] = True
    REPORT["total_seconds"] = round(time.perf_counter() - t, 2)
    return report()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--batch", choices=["fixed", "broken"], default="fixed")
    p.add_argument("--backfill", metavar="YYYY-MM", help="after a fix: rebuild this month of the monthly mart only")
    args = p.parse_args()
    main(args.batch, args.backfill)

   

