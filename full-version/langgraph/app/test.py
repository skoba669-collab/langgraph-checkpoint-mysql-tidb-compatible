import pymysql
from pymysql.cursors import DictCursor

DB_URI = "mysql://root:@localhost:4000/agent_checkpoints?autocommit=True"
# 解析 DB_URI 获取连接参数（mysql://user:pass@host:port/db）
import urllib.parse
parsed = urllib.parse.urlparse(DB_URI)
conn = pymysql.connect(
    host=parsed.hostname,
    port=parsed.port or 4000,
    user=parsed.username or 'root',
    password=parsed.password or '',
    db=parsed.path.lstrip('/'),
    autocommit=True,
    cursorclass=DictCursor
)
# 测试读写
try:
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        print("TiDB connection success:", cur.fetchone())
        # 测试创建临时表（验证语法兼容性）
        cur.execute("CREATE TABLE IF NOT EXISTS test (id INT)")
        print("Temporary table created success")
except Exception as e:
    print("TiDB test failed:", str(e))
finally:
    conn.close()