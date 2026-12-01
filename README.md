# 🧪 Olist AE Practice Lab (`dbt-duckdb` Local)

> **Quy tắc tự luyện:** Tự vẽ ERD & Grain trước khi gõ SQL. **Không copy code từ repo cũ, không nhờ AI viết hộ models.** Tự chạy, tự debug bằng [DBT_TROUBLESHOOTING_PLAYBOOK.md](file:///d:/gehihi/AE/docs/DBT_TROUBLESHOOTING_PLAYBOOK.md) và gửi review từng ticket.

## Cấu trúc project & Lộ trình thực hành
* **[TICKETS.md](file:///d:/gehihi/AE/AE_project/TICKETS.md)** — Danh sách chi tiết 5 Tickets từ số 0 → chuẩn Junior AE (thiết kế, files cần tạo, lệnh nghiệm thu, gợi ý).
* `scripts/load_raw_olist.py` — Nạp 9 bảng CSV Olist vào schema `raw_data` trong `warehouse.duckdb` (Bronze).
* `dbt/models/staging/` — Bạn tự tạo `sources.yml`, `stg_*.sql`, `schema.yml`.
* `dbt/models/intermediate/` — Bạn tự tạo `int_*.sql` (gom `1-N` → `1-1`).
* `dbt/models/marts/` — Bạn tự tạo `fct_orders.sql`, `fct_order_items.sql`, `dim_customers.sql`, `dim_products.sql`, `schema.yml`, `exposures.yml`.
* `dbt/snapshots/` — Bạn tự tạo SCD Type 2 snapshot.
* `dbt/tests/` — Bạn tự tạo generic + singular reconciliation tests.

## Lệnh chạy nhanh (từ `D:\gehihi\AE\AE_project`)
```powershell
# Kích hoạt venv
.\.venv\Scripts\Activate.ps1

# Nạp lại dữ liệu thô Bronze (chạy 1 lần đầu)
python scripts/load_raw_olist.py

# Kiểm tra kết nối dbt
dbt debug --project-dir dbt --profiles-dir dbt

# Build & test
dbt build --project-dir dbt --profiles-dir dbt

# Lint SQL
sqlfluff lint dbt/models/ dbt/tests/
```

## Khám phá dữ liệu & Lưu ý DuckDB File Lock
`warehouse.duckdb` là **embedded database** chứa sẵn schema `raw_data` (sau khi chạy `scripts/load_raw_olist.py`). Khi cần soi schema hoặc viết SQL khám phá dữ liệu, bạn kết nối trực tiếp tới file `warehouse.duckdb` (không cần import `load_raw_olist.py`):

* **Bằng Python:** Kết nối với `read_only=True` và đóng kết nối ngay sau khi query (dùng `with duckdb.connect(str(DB_PATH), read_only=True) as con:`).
* **Bằng DBeaver:** *New Database Connection* → chọn **DuckDB** → trỏ **Path** tới `D:\gehihi\AE\AE_project\warehouse.duckdb` (DBeaver sẽ tự tải DuckDB JDBC driver ở lần đầu).

> **⚠️ Lưu ý về DuckDB File Lock:**
> Vì DuckDB chạy trực tiếp trên file local, **`dbt` sẽ không thể lấy lock ghi vào `warehouse.duckdb` nếu DBeaver hoặc một tiến trình Python khác đang giữ kết nối mở** (kể cả kết nối read-only).
> * Trước khi chạy `dbt run` / `dbt build`: **Disconnect** connection trong DBeaver và đảm bảo các script Python đã đóng kết nối.
> * Sau khi `dbt` chạy xong: **Reconnect / Refresh** lại DBeaver để kiểm tra các schema/view mới build (ví dụ `main_staging`).
