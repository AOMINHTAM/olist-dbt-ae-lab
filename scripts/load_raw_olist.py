"""Load the 9 raw Olist CSV files into DuckDB schema `raw_data` (Bronze layer).

This simulates the upstream DE ingestion step so you can focus 100% on
Analytics Engineering (dbt modeling, testing, snapshots, contracts).
"""

from pathlib import Path
import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(r"D:\gehihi\aws_data_pipeline\data")
DB_PATH = PROJECT_ROOT / "warehouse.duckdb"

RAW_TABLES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
    "geolocation": "olist_geolocation_dataset.csv",
}


def main() -> None:
    if not DATA_DIR.exists():
        raise FileNotFoundError(f"Source CSV directory not found: {DATA_DIR}")

    con = duckdb.connect(str(DB_PATH))
    con.execute("CREATE SCHEMA IF NOT EXISTS raw_data;")

    for table_name, filename in RAW_TABLES.items():
        csv_path = DATA_DIR / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing CSV file: {csv_path}")

        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw_data.{table_name} AS
            SELECT * FROM read_csv_auto(?, header=true);
            """,
            [str(csv_path)],
        )
        row_count = con.execute(
            f"SELECT COUNT(*) FROM raw_data.{table_name};"
        ).fetchone()[0]
        print(f"Loaded raw_data.{table_name:<35} -> {row_count:>9,} rows")

    con.close()
    print(f"\nDone! Bronze warehouse ready at: {DB_PATH}")


if __name__ == "__main__":
    main()
