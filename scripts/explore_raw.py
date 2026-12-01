from pathlib import Path
import duckdb

DB_PATH = Path(__file__).resolve().parent.parent / "warehouse.duckdb"

with duckdb.connect(str(DB_PATH), read_only=True) as con:
    # Xem danh sách bảng trong schema raw_data
    print(con.sql("SHOW TABLES FROM raw_data;"))

    # Tự viết các câu SQL khám phá schema, PK/FK, quan hệ 1-N ở đây...
    # Ví dụ:
    # print(con.sql("DESCRIBEdatustoma.orders;"))
    
    print(con.sql("DESCRIBE raw_data.orders;"))
    # ORDER_ID IS PRIMARY KEY - CUSTOMER_ID IS FOREIGN KEY
    print(con.sql("DESCRIBE raw_data.customers;"))
    
