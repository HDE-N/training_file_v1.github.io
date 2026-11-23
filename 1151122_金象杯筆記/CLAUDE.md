# 資料集題目解答流程

當使用者給一個題目與資料集路徑（例如 `/dataset/999004/999004.tsv`），請直接實作、執行並回覆答案，不需先詢問。題目規則若有模糊處，採最貼近字面的解讀並在回覆中註明，不要停下來問。

## 環境
- 資料集原始位置在 HDFS `hdfs://m1:8020/dataset/...`，**已全部鏡像到本機** `/home/mbl73a/data/dataset/`（方法見 `/home/mbl73a/work/PULL_DATA.md`）。題目給的路徑 `/dataset/<路徑>` 一律改讀 `file:///home/mbl73a/data/dataset/<路徑>`（Spark 必須加 `file://`）。可能是 `.tsv` 或 `.csv`，也可能一題多個檔案。
- 若本機找不到題目指定的檔案，先執行 `/home/mbl73a/work/pull_all.py` 補拉，再解題。
- 沒有 `hdfs`/`hadoop` 指令，也沒有 pip 版 pyspark；一律用 Spark 讀取：
  ```bash
  export SPARK_HOME=/usr/local/spark PYSPARK_PYTHON=python3
  /usr/local/spark/bin/spark-submit --driver-memory 16g <script.py> 2>&1 | grep -v -E 'WARN|INFO|^\s+at '
  ```
- 腳本內：`SparkSession.builder.master("local[*]").getOrCreate()`。小資料集探勘也可直接用 `head`、`wc -l`、`awk` 讀本機檔。
  - 小資料：`sc.textFile(...)` 再依分隔符（`\t` 或 `,`）切欄。
  - 大資料（數千萬列以上）：改用 `spark.read.csv(paths, schema=全字串欄位, header=False, sep=...)`，以 DataFrame/SQL 運算式清理與聚合，避免 Python RDD 與 `.cache()` 造成 OOM。
- 機器：16 核、31 GB RAM，`--driver-memory 16g` 為安全值。
- 探勘用的臨時腳本放 scratchpad；正式腳本放 `/home/mbl73a/work/`。

## 步驟
1. 探勘資料：印出前幾行、總行數、每列欄數分布，判斷是否有標題列、各欄位意義。
2. 檢查題目相關欄位的 distinct 值（空值、大小寫、前後空白、異常值、旗標分布），決定如何清理。
3. 逐條對照題目說明實作每一項規則（有效值定義、單位換算、鍵值/重鍵處理、缺值不補、配對、分組、門檻、公式、排序）。題目要求「重鍵時停止」等檢查時，須實際檢查並印出結果。
4. 撰寫 PySpark 腳本，存成 `/home/mbl73a/work/<dataset_id或題號>_<簡短題名>.py`。
5. 執行並驗證（例如各組加總是否等於總數、有效列數、門檻後筆數）。
6. 排序涉及平均、比值等除法時，用 `fractions.Fraction` 精確計算後再排序，避免浮點誤差影響名次與同分判斷；檢查名次邊界附近是否有同分。

## 答案檔（必做）
- 由你自行建立答案檔：`/home/mbl73a/work/<dataset_id或題號>_<簡短題名>.txt`（與腳本同名，副檔名改 `.txt`）。若使用者指定檔名，以使用者指定為準。
- 內容**嚴格依照題目的【排序與輸出】欄位順序與【答題範例】格式**：
  - 只放答案資料列，不加標題列、名次、說明文字或空行（除非題目範例有）。
  - 分隔符號、全形/半形、小數位數、日期格式、大小寫與範例完全一致（例如範例用全形逗號 `，`、4 位小數，就照做）。
  - 列數依題目要求（例如「取前五」就剛好 5 列）。
- 寫入後用 `cat` 印出檔案內容確認。

## 回覆格式（繁體中文）
- 第一句直接給答案。
- 用表格列出結果。
- 以程式碼區塊附上與答案檔內容完全相同的答題格式，並給出答案檔路徑。
- 簡述資料欄位、清理方式、對題目模糊處的解讀與驗證結果。
- 附上腳本路徑與重新執行的指令。
