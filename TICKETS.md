# 🎫 Bảng Ticket Thực Hành Analytics Engineer (`olist_ae_practice`)

> **Luật chơi AE Lab:**
> 1. **Không copy-paste từ repo cũ (`aws_data_pipeline`)** và **không nhờ AI viết hộ SQL/YAML**.
> 2. Trước mỗi Ticket, phải trả lời xong phần **Thiết kế trước khi code** (Grain, PK/FK, quan hệ `1-N`).
> 3. Khi gặp lỗi, tự debug theo [DBT_TROUBLESHOOTING_PLAYBOOK.md](file:///d:/gehihi/AE/docs/DBT_TROUBLESHOOTING_PLAYBOOK.md) trước khi xin gợi ý.
> 4. Chỉ chuyển sang Ticket tiếp theo khi lệnh nghiệm thu (`dbt` + `sqlfluff`) chạy xanh sạch.

---

## 📊 Tiến độ tổng thể

| Ticket | Chủ đề trọng tâm AE | Trạng thái |
| :---: | :--- | :---: |
| **#1** | Khám phá `raw_data` + `sources.yml` + `stg_orders` & `stg_customers` | ✅ Hoàn thành |
| **#2** | 5 Staging còn lại + tầng `intermediate/` (`1-N → 1-1`) + Custom Generic Tests | ✅ Hoàn thành |
| **#3** | Kimball Star Schema (`2 Facts + 2 Dims`) + Reconciliation Singular Tests | ✅ Hoàn thành |
| **#4** | `incremental` (`delete+insert` / `merge`) + SCD Type 2 (`dbt snapshot`) | ✅ Hoàn thành |
| **#5** | Model Contracts + dbt Unit Tests + `exposures.yml` + `dbt docs` + `SQLFluff` | ⏳ Đang làm |

---

## 🎫 TICKET #1: Khám phá dữ liệu nguồn & Staging đầu tay

### Mục tiêu
Hiểu cấu trúc 9 bảng thô trong `warehouse.duckdb` (`raw_data.*`), khai báo `sources.yml` và tự viết 2 staging view đầu tiên đúng quy tắc **1-1 với nguồn (không `JOIN`, không `GROUP BY`)**.

### Thiết kế trước khi code (Bắt buộc tự trả lời)
1. Trong `raw_data.orders`, cột nào là **PK**, cột nào là **FK** nối sang `raw_data.customers`?
2. So sánh `COUNT(DISTINCT customer_id)` vs `COUNT(DISTINCT customer_unique_id)` trong `raw_data.customers` — tại sao 2 con số này lệch nhau?
3. Giữa `orders` với `order_items`, `order_payments`, `order_reviews` là quan hệ `1-1` hay `1-N`?

### Files cần tự tạo (`dbt/models/staging/`)
- [x] `sources.yml`: Khai báo source `raw_data` (`schema: raw_data`, không cần ghi `database:` hoặc ghi `warehouse`) cho đủ 9 bảng nguồn.
- [x] `stg_orders.sql`: Đọc từ `{{ source('raw_data', 'orders') }}`, giữ tên sạch `snake_case`, ép kiểu tường minh các cột mốc thời gian (`CAST(... AS TIMESTAMP)`).
- [x] `stg_customers.sql`: Đọc từ `{{ source('raw_data', 'customers') }}`, chuẩn hóa tên cột (`customer_city` → `city`, `customer_state` → `state`, `customer_zip_code_prefix` → `zip_code`).

### Nghiệm thu (Acceptance Criteria)
```powershell
.\.venv\Scripts\dbt.exe run --project-dir dbt --profiles-dir dbt
.\.venv\Scripts\sqlfluff.exe lint dbt/models/
```
* Cả 2 view `stg_orders` và `stg_customers` build thành công trong `warehouse.duckdb` (`main_staging`).
* `sqlfluff lint` không báo lỗi.

### Gợi ý nhanh nếu bí
* Xem schema nhanh bằng Python + DuckDB:
  ```powershell
  .\.venv\Scripts\python.exe -c "import duckdb; con=duckdb.connect('warehouse.duckdb'); print(con.sql('DESCRIBE raw_data.orders'))"
  ```

---

## 🎫 TICKET #2: Hoàn thiện Silver (`staging/` + `intermediate/`) & Custom Generic Tests

### Mục tiêu
Hoàn thiện toàn bộ lớp `staging/` cho các bảng còn lại, tách đúng tầng `intermediate/` để gom dữ liệu `1-N` xuống `1-1` theo `order_id` (triệt tiêu nguy cơ fan-out), và viết Custom Generic Tests.

### Thiết kế trước khi code (Bắt buộc tự trả lời)
1. Kiểm tra bằng `DESCRIBE raw_data.products` — có lỗi chính tả nào trong tên cột gốc cần sửa ở `stg_products.sql` không?
2. Trong `raw_data.order_reviews`, `review_id` có phải là PK duy nhất không, hay phải dùng composite key `(review_id, order_id)`? (Hãy chạy query kiểm tra trên DuckDB!).
3. Một đơn hàng có thể có nhiều lượt thanh toán (`credit_card` + `voucher`). Nếu muốn chọn **1 phương thức thanh toán chính (`primary_payment_type`)**, bạn dùng `GROUP BY` + `ROW_NUMBER()` thế nào để không chọn bừa theo thứ tự bảng chữ cái?

### Files cần tự tạo
- [x] `dbt/models/staging/`:
  * `stg_order_items.sql` (thêm cột dẫn xuất đơn giản `price + freight_value as total_item_value`)
  * `stg_payments.sql`
  * `stg_reviews.sql`
  * `stg_products.sql` (sửa typo tên cột gốc nếu có)
  * `stg_category_translation.sql`
  * `schema.yml`: Khai báo mô tả + tests (`unique`, `not_null`, `relationships`, `accepted_values`, `composite_unique`, `non_negative`) cho tầng staging.
- [x] `dbt/models/intermediate/`:
  * `int_order_items_agg.sql` (grain: `1 order_id` — tổng số món, tổng `price`, tổng `freight_value`, tổng `total_item_value`)
  * `int_order_payments_agg.sql` (grain: `1 order_id` — tổng `payment_value`, `max_installments`, `primary_payment_type`)
  * `int_order_reviews_agg.sql` (grain: `1 order_id` — `avg(review_score)`, mốc review gần nhất)
- [x] `dbt/tests/generic/`:
  * `test_composite_unique.sql`
  * `test_non_negative.sql`

### Nghiệm thu
```powershell
.\.venv\Scripts\dbt.exe build --project-dir dbt --profiles-dir dbt
.\.venv\Scripts\sqlfluff.exe lint dbt/models/ dbt/tests/
```
* Lưu ý: Ở `stg_products.product_category_name` → `stg_category_translation`, kiểm tra xem Olist có danh mục chưa dịch không; nếu có, cấu hình `severity: warn` hợp lý.

---

## 🎫 TICKET #3: Kimball Star Schema (`marts/`) & Đối soát kế toán (Reconciliation)

### Mục tiêu
Tự tay lắp ráp hoàn chỉnh **2 Facts + 2 Dimensions** ở tầng `marts/` dựa trên tầng `intermediate/` đã làm ở Ticket #2, đảm bảo **không có Dimension mồ côi** và **không nhân đôi LTV**.

### Thiết kế trước khi code (Bắt buộc tự trả lời)
1. Bảng nào nối được với `dim_products`? Tại sao `fct_orders` không nối trực tiếp được với `dim_products`?
2. `dim_customers` nên lấy PK là `customer_id` hay `customer_unique_id`? Nếu một `customer_unique_id` mua 2 đơn ở 2 thành phố khác nhau, bạn chọn địa chỉ nào để giữ đúng `1 dòng = 1 customer_unique_id`?
3. Trong `fct_orders`, nếu `order_delivered_customer_date` cùng ngày nhưng trễ hơn `order_estimated_delivery_date` vài tiếng (ví dụ `02:03` vs `00:00`), `DATEDIFF('day', ...)` ra `0` thì cờ `is_delayed` và `delivery_status` nên xử lý thế nào?

### Files cần tự tạo
- [x] `dbt/models/marts/`:
  * `fct_orders.sql` (grain: `order_id`, giữ `customer_unique_id` nối `dim_customers`, `LEFT JOIN` các bảng `int_*`, tính các chỉ số SLA giao hàng)
  * `fct_order_items.sql` (grain: `order_id + order_item_id`, tạo `order_item_key`, nối đủ `fct_orders`, `dim_customers`, `dim_products`)
  * `dim_customers.sql` (grain: `customer_unique_id`, dùng `ROW_NUMBER()` lấy địa chỉ mới nhất, tính `first_order_date`, `most_recent_order_date`, `total_orders`, `lifetime_spend`, `customer_segment`)
  * `dim_products.sql` (grain: `product_id`, `LEFT JOIN` bảng dịch danh mục)
  * `schema.yml` (đầy đủ PK, FK `relationships` khép kín giữa 2 Facts và 2 Dims, `non_negative`, `accepted_values`)
- [x] `dbt/tests/` (Singular Reconciliation Tests):
  * `assert_marts_revenue_matches_staging.sql`: `SUM(fct_orders.total_order_cost)` == `SUM(stg_order_items.total_item_value)` (`<= 0.01`)
  * `assert_dim_customers_ltv_matches_fct_orders.sql`: `SUM(dim_customers.lifetime_spend)` == `SUM(fct_orders.total_payment_value)` (`<= 0.01`)
  * `assert_fct_order_items_reconciles_with_fct_orders.sql`: `COUNT(*)` và `SUM(total_item_value)` của `fct_order_items` khớp `fct_orders`
  * `assert_fct_orders_delivery_flag_consistency.sql`: Kiểm tra nhất quán `delivery_status` ↔ `is_delayed` ↔ `delay_days`

### Nghiệm thu
```powershell
.\.venv\Scripts\dbt.exe build --project-dir dbt --profiles-dir dbt
.\.venv\Scripts\sqlfluff.exe lint dbt/models/ dbt/tests/
```
* Tất cả tests đối soát kế toán phải `PASS` (`0` sai lệch).

---

## 🎫 TICKET #4: Incremental Modeling & SCD Type 2 (`dbt snapshot`)

### Mục tiêu
Chuyển các bảng Fact lớn sang chiến lược `incremental` idempotent (không trùng dòng khi chạy lại, không lỗi ở lần chạy đầu) và xây dựng bảng lịch sử SCD Type 2.

### Thiết kế trước khi code (Bắt buộc tự trả lời)
1. Tại sao toàn bộ câu truy vấn tới `{{ this }}` phải bọc bên trong `{% if is_incremental() %}`?
2. Nếu bảng nguồn nhận một thanh toán trễ (`late-arriving payment`) cho đơn hàng từ 2 tháng trước, điều gì xảy ra nếu `is_incremental()` chỉ lọc `order_purchase_timestamp >= max - 3 days`?
3. Khi làm `dbt snapshot` (`strategy='check'`) cho khách hàng, tại sao **không** đưa cột `total_orders` hay `lifetime_spend` vào `check_cols`?

### Công việc cần làm
- [x] Nâng cấp `fct_orders.sql` và `fct_order_items.sql` sang `materialized='incremental'`, `incremental_strategy='delete+insert'` (hoặc `'merge'`), `on_schema_change='sync_all_columns'`.
- [x] Xử lý an toàn giá trị `NULL` khi so sánh thay đổi bằng `COALESCE(...)` (hoặc `IS DISTINCT FROM` trong DuckDB).
- [x] Tạo `dbt/snapshots/snap_customers.sql`: track các thuộc tính chậm đổi (`city`, `state`, `zip_code`, `customer_segment`) với `unique_key='customer_unique_id'`, `strategy='check'`.

### Nghiệm thu (Bắt buộc test cả 2 lượt chạy!)
```powershell
# Lượt 1: Full refresh (kiểm tra cold-start không lỗi {{ this }})
.\.venv\Scripts\dbt.exe build --full-refresh --project-dir dbt --profiles-dir dbt

# Lượt 2: Incremental run (kiểm tra idempotency, không nổ unique & không lệch đối soát)
.\.venv\Scripts\dbt.exe build --project-dir dbt --profiles-dir dbt
```

---

## 🎫 TICKET #5: SWE Best Practices (`Contracts`, `dbt Unit Tests`, `Exposures`, `Docs`)

### Mục tiêu
Hoàn thiện bộ tiêu chuẩn kỹ thuật của Analytics Engineer cấp Junior/Production theo đúng Phase 3–4 của tài liệu roadmap Bank AE.

### Công việc cần làm
- [ ] **Model Contracts:** Bật `config: { contract: { enforced: true } }` cho `fct_orders` và `dim_customers` trong `marts/schema.yml`; khai báo rõ `data_type` cho mọi cột và ép kiểu khớp trong SQL (`CAST`).
- [ ] **dbt Unit Tests (`dbt/models/marts/_unit_tests.yml`):** Tự viết ít nhất **3 unit tests** (mock input nhỏ, chạy không phụ thuộc `warehouse.duckdb`):
  1. `fct_orders`: Đơn hàng chưa giao (`order_delivered_customer_date = null`) → `delivery_status = 'Pending Delivery'` và `is_delayed = null`.
  2. `int_order_payments_agg` (hoặc `fct_orders`): 1 đơn trả qua 2 phương thức (`credit_card` 200k, `voucher` 50k) → `primary_payment_type = 'credit_card'`, `total_payment_value = 250k`.
  3. `dim_customers`: 1 `customer_unique_id` có 2 đơn hàng ở 2 thành phố khác nhau → chỉ ra **1 dòng**, `total_orders = 2`, `customer_segment = 'Returning Customer'`, lấy địa chỉ của đơn mới hơn.
- [ ] **`dbt/models/marts/exposures.yml`:** Khai báo dashboard tiêu thụ các bảng Marts (ví dụ Power BI Executive Dashboard).
- [ ] **Docs & Clean Lint:** Viết `description` đầy đủ cho models/columns, sinh `dbt docs generate` và kiểm tra toàn bộ repo bằng `sqlfluff`.

### Nghiệm thu cuối cùng
```powershell
.\.venv\Scripts\sqlfluff.exe lint dbt/models/ dbt/tests/
.\.venv\Scripts\dbt.exe test --select test_type:unit --project-dir dbt --profiles-dir dbt
.\.venv\Scripts\dbt.exe build --project-dir dbt --profiles-dir dbt
.\.venv\Scripts\dbt.exe docs generate --project-dir dbt --profiles-dir dbt
```
* Toàn bộ **Unit tests + Schema tests + Singular Reconciliation tests + SQLFluff** phải `PASS` 100%, sẵn sàng gửi link repo cho Senior AE Mentor review.
