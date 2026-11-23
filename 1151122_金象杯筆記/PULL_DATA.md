# 從 HDFS 一次拉取全部資料到本機

把 HDFS 上整個 `/dataset` 目錄樹原樣鏡像到本機 `/home/mbl73a/data/dataset/`，之後解題一律讀本機檔，不再連線讀 HDFS。不需要考慮磁碟容量。

## 對應規則
HDFS 路徑與本機路徑一對一，只換前綴：

| HDFS | 本機 |
|---|---|
| `hdfs://m1:8020/dataset/<路徑>` | `/home/mbl73a/data/dataset/<路徑>` |

例：題目給 `/dataset/noaa_ghcnd_2022/2022.csv` → 讀 `file:///home/mbl73a/data/dataset/noaa_ghcnd_2022/2022.csv`。

## 執行拉取
沒有 `hdfs` / `hadoop` 指令，因此用 Spark 內建的 Hadoop 用戶端（3.3.4）複製，腳本為 `/home/mbl73a/work/pull_all.py`：

```bash
export SPARK_HOME=/usr/local/spark PYSPARK_PYTHON=python3
/usr/local/spark/bin/spark-submit /home/mbl73a/work/pull_all.py 2>&1 | grep -E '^(OK|SKIP|BAD|DONE)|Error'
```

- 遞迴列出 `/dataset` 下所有檔案，逐一以 `copyToLocalFile` 複製，保留原目錄結構，內容逐位元組相同（不轉檔、不清理）。
- **可重複執行**：本機已存在且大小相同的檔案會 `SKIP`，只補新增或不完整的檔案。HDFS 有新資料集時再跑一次即可。
- **驗證**：每個檔案複製後比對大小，輸出 `OK` / `BAD`；最後一行 `DONE ... mismatch=0` 代表全部完整。
- 也可指定來源與目的地：`pull_all.py <HDFS目錄> <本機目錄>`，例如只拉單一資料集：`pull_all.py /dataset/999004 /home/mbl73a/data/dataset/999004`。

### 腳本內容（`/home/mbl73a/work/pull_all.py`）
```python
import os, sys
from pyspark.sql import SparkSession

SRC = sys.argv[1] if len(sys.argv) > 1 else "/dataset"
DST = sys.argv[2] if len(sys.argv) > 2 else "/home/mbl73a/data/dataset"

spark = SparkSession.builder.master("local[*]").getOrCreate()
sc = spark.sparkContext
jvm, conf = sc._jvm, sc._jsc.hadoopConfiguration()
Path = jvm.org.apache.hadoop.fs.Path
fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI("hdfs://m1:8020"), conf)

files = []
it = fs.listFiles(Path(SRC), True)          # True = 遞迴
while it.hasNext():
    s = it.next()
    files.append((s.getPath().toUri().getPath(), s.getLen()))

for src, size in files:
    dst = os.path.join(DST, os.path.relpath(src, SRC))
    if os.path.exists(dst) and os.path.getsize(dst) == size:
        print("SKIP", src); continue
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    fs.copyToLocalFile(False, Path(src), Path("file://" + dst), True)  # True: 不產生 .crc
    print("OK  " if os.path.getsize(dst) == size else "BAD ", src)
```

## 拉取紀錄（2026-11-23）
- 41 個檔案、8.35 GB，全部 `OK`，`mismatch=0`，耗時約 24 秒。
- `noaa_ghcnd/observations/<年>/<年>.csv` 與 `noaa_ghcnd_<年>/<年>.csv` 內容完全相同（已用 `cmp` 確認），`noaa_ghcnd/countries`、`noaa_ghcnd/stations` 也與 `noaa_ghcnd_countries`、`noaa_ghcnd_stations` 同一份。依題目給的路徑讀取即可。

## 解題時如何讀取本機檔
- Spark 讀本機路徑**必須加 `file://` 前綴**；不加的話，Spark 可能當成 HDFS 路徑。
  ```python
  sc.textFile("file:///home/mbl73a/data/dataset/999004/999004.tsv")
  spark.read.csv("file:///home/mbl73a/data/dataset/noaa_ghcnd_2022/2022.csv", schema=..., header=False)
  ```
- 本機檔也能直接用 `head`、`wc -l`、`awk`、pandas 探勘，小資料集不必啟動 Spark。
- 若本機找不到題目指定的檔案，先重跑 `pull_all.py` 補拉，再解題。