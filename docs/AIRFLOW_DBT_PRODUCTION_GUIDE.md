# 🚀 Airflow + dbt Production Guide: Kiến Trúc, Cơ Chế Bên Trong & Triển Khai Cho `olist_ae_practice`

> **Mục tiêu tài liệu:** Hiểu sâu cách **Apache Airflow** hoạt động dưới góc độ hệ thống (Scheduler, Metadata DB, Executor, Triggerer, Pool, Concurrency), hiểu rõ ranh giới **Orchestrator vs Transformation**, và nắm cách tích hợp `dbt` (`olist_ae_practice`) lên Airflow chuẩn Production — từ chạy cục bộ với DuckDB đến triển khai Enterprise (Redshift/Snowflake/BigQuery + `astronomer-cosmos`).

---

## 1. Kiến trúc tổng thể: Ranh giới giữa Airflow, dbt và Warehouse

Một sai lầm phổ biến khi mới dựng pipeline là để Airflow làm SQL hoặc để dbt tự lo lịch trình/ingestion. Trong hệ thống chuẩn, mỗi công cụ giữ một vai trò độc lập:

| Lớp | Công cụ | Trách nhiệm cốt lõi | Tuyệt đối KHÔNG làm |
| :--- | :--- | :--- | :--- |
| **Extract & Load (EL)** | Python script (`load_raw_olist.py`), Airbyte, Fivetran, Spark | Đưa dữ liệu thô từ nguồn ngoài (CSV, API, OLTP DB) vào tầng Bronze (`raw_data.*`) | Không tính KPI, không join business logic phức tạp |
| **Transformation (T)** | **dbt Core** (`staging` → `intermediate` → `marts` + `snapshots` + `tests`) | Compile SQL, quản lý DAG giữa các bảng, chạy data tests, contracts, docs | Không tự đặt lịch cron, không poll file/API bên ngoài |
| **Orchestration** | **Apache Airflow** | Lập lịch, theo dõi điều kiện đầu vào (Sensors/Assets), điều phối thứ tự EL → T → BI, retry, backfill, cảnh báo lỗi | Không xử lý dữ liệu lớn bằng Pandas trong worker Airflow; không viết SQL transform trực tiếp trong Python |
| **Storage & Compute** | **DuckDB** (local lab) / **Redshift, Snowflake, BigQuery** (prod) | Lưu trữ và thực thi câu lệnh SQL/DDL/DML | — |

### Luồng phụ thuộc chuẩn cho `olist_ae_practice`

```mermaid
flowchart LR
    CSV["9 File CSV Olist\n(Data Lake / Local)"] -->|"1. Sensor kiểm tra đủ file"| EL["Task: load_raw_olist\n(PythonOperator / @task)"]
    EL -->|"2. Ghi vào Bronze"| RAW["raw_data.*\n(warehouse.duckdb)"]
    RAW -->|"3. dbt build"| DBT["Staging -> Intermediate -> Marts\n+ Schema/Unit/Singular Tests"]
    DBT -->|"4. Sau khi dim_customers cập nhật"| SNAP["Task: dbt snapshot\n(snap_customers SCD Type 2)"]
    SNAP -->|"5. Cập nhật catalog"| DOCS["Task: dbt docs generate"]
    DOCS -->|"6. Emit Asset / Callback"| BI["Refresh BI / Alert Slack"]
```

> **Lưu ý cực quan trọng đúng theo code hiện tại của `olist_ae_practice`:**
> Trong `dbt/snapshots/snap_customers.sql`, bảng snapshot đang đọc `FROM {{ ref('dim_customers') }}` (tầng Marts) chứ không đọc thẳng `raw_data.customers`.
> Vì vậy thứ tự bắt buộc trong DAG phải là: **`load_raw` → `dbt build` (tạo/cập nhật `dim_customers`) → `dbt snapshot`** (hoặc gộp snapshot vào `dbt build` nếu muốn dbt tự sắp xếp theo DAG). Nếu chạy `dbt snapshot` *trước* `dbt build`, snapshot sẽ đọc dữ liệu cũ của ngày hôm qua hoặc lỗi ở lần chạy đầu!

---

## 2. Cơ chế bên trong Airflow: Hiểu để không "đoán mò" khi debug

Khi dựng Airflow (thường qua Docker Compose), bạn không chạy 1 tiến trình đơn lẻ mà là một cụm gồm **5 thành phần phối hợp qua Metadata Database**:

```mermaid
flowchart TB
    DAG_FILES["Thư mục dags/\n(*.py)"] -->|"Parse mỗi 30s"| SCHED["Scheduler\n(Lập lịch + Quét DAG)"]
    DAG_FILES -->|"Đọc hiển thị đồ thị"| WEB["Webserver / API Server\n(UI & REST API)"]
    SCHED <-->|"Đọc/Ghi trạng thái\ndag_run, task_instance"| META[("Metadata DB\nPostgreSQL")]
    WEB <-->|"Query lịch sử & logs"| META
    SCHED -->|"Đẩy task vào hàng đợi"| EXEC["Executor\n(Local / Celery / K8s)"]
    EXEC -->|"Spawn worker thực thi"| WORKER["Worker Process / Container\n(Chạy Python, dbt CLI...)"]
    SCHED <-->|"Nhận async sensors"| TRIG["Triggerer\n(Asyncio Event Loop)"]
    WORKER -->|"Cập nhật state + XCom"| META
```

### 2.1. Vai trò từng thành phần
1. **Metadata DB (PostgreSQL):** "Bộ não ghi nhớ" của Airflow. Lưu mọi thứ: danh sách DAG, lịch sử `dag_run`, trạng thái `task_instance`, `Connections`, `Variables`, `Pools`, và `XCom` (dữ liệu nhỏ truyền giữa các task). **Không bao giờ dùng SQLite ngoài môi trường thử nghiệm nhanh** vì SQLite không hỗ trợ chạy song song.
2. **Scheduler:** Tiến trình quan trọng nhất. Làm 2 việc liên tục:
   * **DAG File Processing Loop:** Quét toàn bộ file `.py` trong `dags/` (mặc định mỗi ~30 giây) để cập nhật cấu trúc DAG vào Metadata DB.
   * **Scheduling Loop:** Kiểm tra DAG nào đến giờ chạy (`logical_date`), task nào đã đủ điều kiện `upstream` thành công, còn slot trong `Pool` không, rồi gửi cho Executor.
3. **Executor & Worker:**
   * `SequentialExecutor`: Chạy tuần tự 1 task tại một thời điểm (chỉ dùng với SQLite).
   * `LocalExecutor`: Scheduler chạy trên 1 máy nhưng spawn nhiều process con song song (rất hợp cho máy local/VM vừa phải).
   * `CeleryExecutor`: Tách Worker ra nhiều máy khác nhau qua Redis/RabbitMQ broker.
   * `KubernetesExecutor`: Mỗi task Airflow chạy xong thì bật đúng 1 Pod K8s rồi tự hủy (cách ly môi trường hoàn hảo cho Production).
4. **Triggerer:** Chạy các *Deferrable Operators* (ví dụ `FileSensor(..., deferrable=True)` hoặc `S3KeySensor`) bằng `asyncio`. Thay vì chiếm 1 Worker slot suốt 3 tiếng để `sleep` chờ file tới, task được "nhường" cho Triggerer theo dõi bằng 1 vòng lặp bất đồng bộ tốn cực ít RAM.
5. **Webserver / API Server:** Giao diện UI để theo dõi Gantt chart, log từng task, trigger chạy tay, hoặc Clear task để chạy lại.

### 2.2. Vòng đời của 1 Task Instance
`none` → `scheduled` (đủ điều kiện phụ thuộc) → `queued` (đã gửi sang Executor, chờ Worker/Pool trống) → `running` → `success` | `up_for_retry` → `failed`.

### 2.3. Khái niệm `logical_date` (và `ds`) — Linh hồn của Backfill
Trong Airflow, một DAG chạy lúc `02:00` ngày `2026-11-30` để xử lý dữ liệu ngày `2026-11-29` có:
* `data_interval_start` / `ds` = `2026-11-29` (mốc dữ liệu cần xử lý).
* `data_interval_end` = `2026-11-30` (thời điểm thực tế DAG được kích hoạt sau khi kết thúc ngày 29).

Nếu pipeline hôm qua chết và hôm nay bạn chạy lại DAG của ngày `2026-11-29`, Airflow truyền đúng `ds = '2026-11-29'` — **tuyệt đối không phụ thuộc vào `CURRENT_DATE()` của hệ thống** nếu muốn hệ thống có khả năng **Backfill (chạy bù lịch sử)** chính xác.

---

## 3. Ba mô hình tích hợp Airflow + dbt (Từ đơn giản đến Enterprise)

### Pattern 1: Monolithic `BashOperator` / `DockerOperator`
Một task Airflow chạy trọn gói lệnh `dbt build`:

```python
dbt_build = BashOperator(
    task_id="dbt_build",
    bash_command="dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt",
)
```

* **Ưu điểm:** Cực đơn giản, chỉ 10 dòng code; **an toàn tuyệt đối với DuckDB** vì chỉ có 1 tiến trình mở file `.duckdb` tại một thời điểm.
* **Nhược điểm:** Trên Airflow UI chỉ hiện 1 cục xanh/đỏ (`dbt_build`). Nếu model thứ 18/20 bị lỗi, bạn phải nhìn vào log dài ngoằng mới biết lỗi ở đâu; và nếu retry, dbt chạy lại từ đầu (trừ khi dùng `--select result:error+` với state).

### Pattern 2: Parse `manifest.json` tự bung DAG (Custom Python)
Ở bước CI/CD, chạy `dbt parse` sinh ra `target/manifest.json`. Trong file DAG Python, đọc `manifest.json` để tự tạo `BashOperator` cho từng node (`model`, `snapshot`, `test`) và nối `>>` theo `depends_on.nodes`.
* **Ưu điểm:** Không cần cài thêm thư viện ngoài.
* **Nhược điểm:** Tự bảo trì code parse manifest rất cực (xử lý `TaskGroup`, `test_indirect_selection`, profile injection, virtualenvs).

### Pattern 3: `astronomer-cosmos` — Chuẩn Production hiện đại
`astronomer-cosmos` làm sẵn Pattern 2 ở mức công nghiệp: biến mỗi model dbt thành một Task (và gom nhóm theo thư mục/tầng thành `DbtTaskGroup`), tự gắn `dbt test` ngay phía sau mỗi model (`TestBehavior.AFTER_EACH`), hỗ trợ Docker/K8s/Virtualenv.

| Tiêu chí so sánh | Pattern 1 (`BashOperator`) | Pattern 3 (`astronomer-cosmos`) |
| :--- | :--- | :--- |
| **Độ phức tạp cài đặt** | Thấp | Trung bình (cần cài `astronomer-cosmos` + tách virtualenv hoặc `manifest.json`) |
| **Hiển thị trên Airflow UI** | 1–3 task gộp (`staging`, `marts`, `test`) | Từng model (`stg_orders`, `int_*`, `fct_orders`, `dim_customers`, `test`) |
| **Retry cục bộ từng model lỗi** | Khó (chạy lại cả cụm) | Rất dễ (Clear đúng 1 model lỗi → Airflow chạy tiếp downstream) |
| **Tương thích DuckDB Local** | **Tốt nhất** (không xung đột lock) | Cần khóa `Pool(slots=1)` hoặc `max_active_tasks=1` |
| **Tương thích Redshift / BigQuery / Snowflake** | Tốt | **Xuất sắc** (bung song song 4–8 nhánh staging/marts cùng lúc) |

> **Khuyến nghị thực tế:**
> * Nếu chạy trên **DuckDB (`warehouse.duckdb`)**: Dùng Pattern 1 tách theo tầng (`stg` → `int` → `marts` → `snap` → `test`) bằng `BashOperator` là gọn và ổn định nhất; hoặc dùng **Cosmos kèm `Pool(slots=1)`** nếu muốn học sâu giao diện DAG từng model.
> * Nếu chạy trên **Cloud DWH (Redshift/BigQuery/Snowflake)**: Dùng **Cosmos (`LoadMode.DBT_MANIFEST`)** ngay từ đầu.

---

## 4. Thiết kế & Dựng Airflow cho `olist_ae_practice` (Chi tiết từng bước)

### 4.1. Cấu trúc thư mục đề xuất
Thêm thư mục `airflow/` ngang hàng với `dbt/` và `scripts/`:

```text
AE_project/
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml          # Sửa để hỗ trợ env_var cho cả Windows & Docker Linux
│   ├── models/
│   ├── snapshots/
│   └── tests/
├── scripts/
│   └── load_raw_olist.py
├── warehouse.duckdb
└── airflow/
    ├── Dockerfile            # Cài dbt-duckdb, duckdb, astronomer-cosmos
    ├── docker-compose.yml    # Postgres + Airflow Init + Webserver + Scheduler (+ Triggerer)
    ├── requirements.txt
    └── dags/
        ├── olist_elt_bash_dag.py     # Pattern 1: Tách tầng, an toàn tuyệt đối với DuckDB
        └── olist_elt_cosmos_dag.py   # Pattern 3: Cosmos TaskGroup + Pool 1 slot cho DuckDB
```

### 4.2. Bước 1 — Sửa `dbt/profiles.yml` để chạy được cả trên Windows lẫn Docker Linux
Hiện tại [profiles.yml](file:///d:/gehihi/AE/AE_project/dbt/profiles.yml) đang hardcode đường dẫn Windows `D:/gehihi/AE/AE_project/warehouse.duckdb`. Khi mount vào container Linux (`/opt/airflow/warehouse.duckdb`), đường dẫn Windows sẽ lỗi ngay.

Giải pháp chuẩn AE là dùng `env_var` trong `profiles.yml`:

```yaml
olist_ae_practice:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: "{{ env_var('OLIST_DUCKDB_PATH', 'D:/gehihi/AE/AE_project/warehouse.duckdb') }}"
      threads: 4
    docker:
      type: duckdb
      path: "{{ env_var('OLIST_DUCKDB_PATH', '/opt/airflow/warehouse.duckdb') }}"
      threads: 1
```

* Khi chạy tay trên Windows (`cmd`/`PowerShell`): vẫn dùng target `dev` bình thường.
* Khi chạy trong Docker Airflow: truyền biến môi trường `OLIST_DUCKDB_PATH=/opt/airflow/warehouse.duckdb` và `DBT_TARGET=docker` (`threads: 1` giúp tránh tranh chấp file lock trong DuckDB).

### 4.3. Bước 2 — `airflow/Dockerfile` và `airflow/requirements.txt`
**Tại sao cần build custom Dockerfile thay vì dùng image Airflow gốc?**
Vì image chuẩn `apache/airflow` không có sẵn `dbt-core`, `dbt-duckdb`, `astronomer-cosmos`. Và **nên tách môi trường nếu có xung đột dependency** (ví dụ Airflow cần Pydantic/Protobuf phiên bản khác dbt — trong Production người ta thường cài dbt vào một virtualenv riêng `/opt/airflow/dbt_venv` rồi trỏ `ExecutionMode.VIRTUALENV` của Cosmos vào đó!).

Ví dụ `airflow/Dockerfile` tách hẳn virtualenv cho dbt (Best Practice):

```dockerfile
FROM apache/airflow:2.10.3-python3.12

USER root
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*

USER airflow
# 1. Cài astronomer-cosmos vào Python chính của Airflow
RUN pip install --no-cache-dir astronomer-cosmos==1.7.1

# 2. Tạo virtualenv riêng cho dbt để tránh xung đột thư viện với Airflow
RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
    dbt-core==1.12.7 \
    dbt-duckdb==1.11.1 \
    duckdb
```

### 4.4. Bước 3 — `airflow/docker-compose.yml` (Mount đúng volume)
Những điểm mấu chốt cần mount vào các service (`airflow-webserver`, `airflow-scheduler`, `airflow-triggerer`):
1. `./dags:/opt/airflow/dags` → code DAG.
2. `../dbt:/opt/airflow/dbt` → toàn bộ project dbt của bạn.
3. `../scripts:/opt/airflow/scripts` → script `load_raw_olist.py`.
4. `../warehouse.duckdb:/opt/airflow/warehouse.duckdb` → **chú ý**: nếu mount cả file lẻ từ Windows sang Docker, khi DuckDB tạo file `.wal` hoặc `.tmp` bên cạnh sẽ **lỗi hoặc mất lock** nếu không mount thư mục cha!
   * **Mẹo hệ thống (rất hay vấp):** Thay vì mount file đơn lẻ `warehouse.duckdb`, hãy đặt `warehouse.duckdb` trong một thư mục (hoặc mount `..:/opt/airflow/project` và đặt `OLIST_DUCKDB_PATH=/opt/airflow/project/warehouse.duckdb`). Khi đó DuckDB có quyền tạo và xóa file `.wal` nằm cùng thư mục!
5. `D:/gehihi/aws_data_pipeline/data:/opt/airflow/raw_csv:ro` → mount thư mục 9 file CSV ở chế độ **read-only (`:ro`)** để `load_raw_olist.py` (sửa `DATA_DIR` đọc qua `os.getenv("OLIST_RAW_DATA_DIR", ...)`) nạp được từ trong container.

---

## 5. Code DAG mẫu chuẩn Production (2 Pattern để đối chiếu)

### 5.1. Pattern 1: DAG dùng `TaskFlow API` + `BashOperator` theo tầng (Ổn định nhất cho DuckDB)

```python
from datetime import datetime, timedelta
from pathlib import Path
import os
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor

DBT_DIR = "/opt/airflow/project/dbt"
DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"
RAW_DIR = os.getenv("OLIST_RAW_DATA_DIR", "/opt/airflow/raw_csv")

def notify_failure(context):
    ti = context["task_instance"]
    print(f"[ALERT] Task FAILED: dag={ti.dag_id}, task={ti.task_id}, run={context['run_id']}")
    # Production: gọi SlackWebhookOperator / requests.post(SLACK_WEBHOOK_URL, ...)

default_args = {
    "owner": "analytics_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_failure,
}

@dag(
    dag_id="olist_ae_elt_pipeline",
    description="End-to-end Olist ELT: Raw CSV -> DuckDB Bronze -> dbt Silver/Gold -> SCD2 Snapshot -> Docs",
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",      # 02:00 sáng hàng ngày
    catchup=False,             # Không tự chạy bù toàn bộ quá khứ khi vừa bật DAG
    max_active_runs=1,         # Không cho 2 DAG Run chạy chồng chéo (tránh lock DB & race condition)
    default_args=default_args,
    tags=["olist", "dbt", "duckdb", "ae"],
)
def olist_elt_pipeline():

    wait_for_orders_csv = FileSensor(
        task_id="wait_for_orders_csv",
        filepath=f"{RAW_DIR}/olist_orders_dataset.csv",
        poke_interval=30,
        timeout=600,
        mode="reschedule",     # Nhả worker slot khi đang chờ (hoặc deferrable=True nếu bật Triggerer)
    )

    @task
    def load_raw_bronze():
        import subprocess
        subprocess.run(
            ["/opt/airflow/dbt_venv/bin/python", "/opt/airflow/project/scripts/load_raw_olist.py"],
            check=True,
        )

    # Tách theo tầng giúp nhìn rõ tiến độ trên UI & retry đúng tầng lỗi
    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=(
            f"{DBT_BIN} build --select staging "
            f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target docker"
        ),
    )

    dbt_intermediate = BashOperator(
        task_id="dbt_build_intermediate",
        bash_command=(
            f"{DBT_BIN} build --select intermediate "
            f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target docker"
        ),
    )

    dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=(
            f"{DBT_BIN} build --select marts "
            f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target docker "
            f"--vars '{{\"run_date\": \"{{{{ ds }}}}\"}}'"
        ),
    )

    # BẮT BUỘC chạy sau dbt_build_marts vì snap_customers ref('dim_customers')
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot_customers",
        bash_command=(
            f"{DBT_BIN} snapshot "
            f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target docker"
        ),
    )

    dbt_docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=(
            f"{DBT_BIN} docs generate "
            f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target docker"
        ),
    )

    wait_for_orders_csv >> load_raw_bronze() >> dbt_staging >> dbt_intermediate >> dbt_marts >> dbt_snapshot >> dbt_docs

olist_elt_pipeline()
```

### 5.2. Pattern 3: `astronomer-cosmos` (`DbtTaskGroup`) — Bung từng model thành Task riêng

Để dùng Cosmos mà không làm chết Scheduler và không dính DuckDB lock:
1. Tạo 1 **Airflow Pool** tên `duckdb_single_writer` với `slots = 1` (trên Airflow UI: *Admin → Pools* hoặc CLI `airflow pools set duckdb_single_writer 1 "Serialize DuckDB writes"`). *(Khi chuyển sang Redshift/BigQuery, chỉ cần tăng `slots = 8` là toàn bộ các nhánh không phụ thuộc sẽ tự chạy song song!)*
2. Ở bước build image (hoặc CI/CD), chạy `dbt parse` để tạo sẵn `target/manifest.json` và dùng `LoadMode.DBT_MANIFEST` (tốc độ parse DAG nhanh gấp 10–20 lần `DBT_LS`).

```python
from datetime import datetime
from airflow.decorators import dag
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

DBT_PROJECT_PATH = "/opt/airflow/project/dbt"

profile_config = ProfileConfig(
    profile_name="olist_ae_practice",
    target_name="docker",
    profiles_yml_filepath=f"{DBT_PROJECT_PATH}/profiles.yml",
)

execution_config = ExecutionConfig(
    execution_mode=ExecutionMode.VIRTUALENV,
    virtualenv_dir="/opt/airflow/dbt_venv",
)

@dag(
    dag_id="olist_ae_cosmos_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["olist", "cosmos", "dbt"],
)
def olist_cosmos_pipeline():
    dbt_tg = DbtTaskGroup(
        group_id="olist_dbt_pipeline",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH,
            manifest_path=f"{DBT_PROJECT_PATH}/target/manifest.json",
        ),
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_EACH,  # Mỗi model chạy xong là test ngay trước khi qua model sau
        ),
        operator_args={
            "pool": "duckdb_single_writer",         # Khóa 1 writer cho DuckDB; sang Redshift thì bỏ hoặc tăng slots
            "install_deps": False,
        },
    )

olist_cosmos_pipeline()
```

---

## 6. 6 "Bẫy Hệ Thống" Khi Đưa Airflow + dbt Lên Production

1. **Bẫy Top-Level Code (Giết chết Scheduler):**
   Mọi code nằm **ngoài** hàm `@task` hoặc `execute()` sẽ chạy lại mỗi ~30 giây khi Scheduler parse file DAG.
   * **Cấm kỵ:** Gọi `duckdb.connect()`, gọi API lấy secret, hay chạy `dbt ls` ở ngoài hàm task. Luôn dùng `LoadMode.DBT_MANIFEST` hoặc đặt logic nặng bên trong `@task`.
2. **Bẫy File Lock của DuckDB trên Local/Docker:**
   * DuckDB cho phép **nhiều reader hoặc đúng 1 writer**. Nếu dùng `LocalExecutor` mà 2 task `stg_orders` và `stg_customers` cùng chạy song song để `CREATE OR REPLACE VIEW` vào `warehouse.duckdb`, một trong hai sẽ văng `IOException: Could not set lock on file`.
   * **Cách trị:** Đặt `pool` 1 slot khi dùng DuckDB, và nhớ đóng DBeaver trên Windows trước khi để Docker Airflow ghi vào cùng file `warehouse.duckdb`.
3. **Bẫy `latest_only` / `CURRENT_DATE` khi Backfill:**
   * Nếu SQL incremental của bạn lọc `>= current_date - interval '3 days'`, thì khi Airflow chạy lại DAG của 2 tháng trước (`ds = 2026-09-15`), `current_date` vẫn là hôm nay → chạy bù sai hoàn toàn!
   * Luôn truyền `{{ ds }}` từ Airflow qua `--vars` vào dbt và dùng `var('run_date', none)` với fallback về ngày hiện tại khi chạy tay ở local.
4. **Bẫy `dbt run` rồi `dbt test` (Thay vì `dbt build`):**
   * Nếu chạy `dbt run` xong hết mới chạy `dbt test`, thì khi `stg_orders` bị lỗi dữ liệu (trùng PK `order_id`), `fct_orders` và `dim_customers` **vẫn chạy tiếp và nhân đôi doanh thu vào bảng Gold** trước khi test kịp báo đỏ!
   * Dùng `dbt build` (hoặc `TestBehavior.AFTER_EACH` của Cosmos): vừa chạy xong `stg_orders` là test ngay; nếu `stg_orders` đỏ → Airflow **chặn không cho chạy tiếp `int_*` và `fct_orders`**, bảo vệ dữ liệu Gold sạch tuyệt đối!
5. **Bẫy `max_active_runs` & Race Condition khi pipeline chạy chậm:**
   * Nếu job 02:00 sáng hôm nay bị kẹt mất 25 tiếng, tới 02:00 sáng mai Airflow bật thêm một `dag_run` nữa → hai `dag_run` cùng ghi `delete+insert` vào `fct_orders` → hỏng dữ liệu. Luôn đặt **`max_active_runs=1`**.
6. **Bẫy `target/` và `logs/` làm phình Docker / Git:**
   * Không commit `dbt/target/`, `dbt/logs/`, `airflow/logs/` lên Git. Trong Production, `manifest.json` được build trong bước Docker CI/CD (`RUN dbt parse ...`), còn logs Airflow đẩy ra S3/CloudWatch/GCS chứ không giữ mãi trên đĩa container.

---

## 7. Lộ trình thực hành đề xuất (Sau khi hoàn tất Ticket #5)

Nếu bạn muốn tự tay dựng và hiểu thấu hệ thống sau khi xong **Ticket #5** (`Contracts`, `Unit Tests`, `Exposures`, `Docs`):

1. **Bước 1 — Hoàn thiện Ticket #5 trước:** Đảm bảo `dbt test --select test_type:unit`, `dbt build`, `dbt docs generate` và `sqlfluff` đều xanh 100%.
2. **Bước 2 — Đóng gói Docker Airflow + DuckDB (Pattern 1):**
   * Sửa `profiles.yml` hỗ trợ `env_var` + `target: docker`.
   * Sửa `scripts/load_raw_olist.py` đọc `DATA_DIR` từ biến môi trường (vẫn giữ default Windows để chạy tay bình thường).
   * Dựng `airflow/docker-compose.yml` với Postgres + LocalExecutor, bật UI ở `localhost:8080`, chạy thông luồng `FileSensor → load_raw → staging → intermediate → marts → snapshot → docs`.
3. **Bước 3 — Nâng cấp lên `astronomer-cosmos` (Pattern 3):**
   * Chuyển từ `BashOperator` sang `DbtTaskGroup` + `LoadMode.DBT_MANIFEST` + `TestBehavior.AFTER_EACH`.
   * Thử cố tình làm hỏng 1 dòng trong CSV (ví dụ trùng `order_id` hoặc giá âm) để quan sát trực tiếp cách Cosmos **chặn downstream** ngay tại staging test và cách **Clear** task để chạy nối tiếp sau khi sửa dữ liệu!
