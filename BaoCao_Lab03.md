# BÁO CÁO LAB 03 – APACHE SPARK: CÀI ĐẶT, ĐẾM "HCMUS" TRÊN WIKIPEDIA, CLUSTER CỤC BỘ VÀ AMAZON EMR

**Môn:** Dịch vụ Đám mây (DVĐM) · **Ngày thực hiện:** 30/12/2026

**Môi trường:** Windows 11 · CPU 12 luồng · RAM 16 GB · JDK 21.0.1 · Python 3.11 (conda env `spark-lab03`) · **Apache Spark 4.0.5** (Hadoop 3.4.1, Scala 2.13)

---

## Mục lục
1. [Cài đặt Spark (Chapter 1) và thực hành Chapter 2](#1-cài-đặt-spark-và-thực-hành-chapter-2)
2. [Chương trình đếm "HCMUS" trên bộ dữ liệu Wikipedia](#2-chương-trình-đếm-hcmus-trên-wikipedia)
3. [Kiến trúc cluster và demo trên standalone cluster cục bộ](#3-kiến-trúc-cluster-và-demo-trên-standalone-cluster-cục-bộ)
4. [Demo trên nền tảng đám mây – Amazon EMR](#4-demo-trên-amazon-emr)
5. [Kết luận](#5-kết-luận)

Cấu trúc thư mục bài nộp:

```
Lab03/
├── BaoCao_Lab03.md            ← báo cáo này
├── datasets/                  ← Simple English Wikipedia (train/validation/test.parquet)
├── ch02/chapter2_gentle_intro.py, ch02/data/flight-data/csv/2015-summary.csv
├── src/hcmus_count.py         ← chương trình chính (chạy được ở local / standalone / EMR)
├── tests/make_sample.py, tests/sample.parquet   ← dữ liệu kiểm thử có đáp án biết trước
├── cluster/                   ← env.ps1, start-cluster.ps1, submit-cluster.ps1, stop-cluster.ps1, spark-defaults.conf
├── aws/run_emr.sh, aws/cleanup_emr.sh           ← tự động hoá phần Amazon EMR
├── outputs/                   ← log và kết quả của mọi lần chạy, event log Spark
└── report/diagrams.py, report/images/           ← sơ đồ kiến trúc + ảnh chụp Web UI
```

---

## 1. Cài đặt Spark và thực hành Chapter 2

### 1.1. Cài đặt (theo Chapter 1 – "Downloading Spark Locally")

Sách hướng dẫn tải bản Spark *pre-built for Hadoop* từ trang chủ, giải nén và chạy các shell trong `bin/`. Trên Windows cần thêm `winutils.exe`/`hadoop.dll` để Hadoop thao tác được với hệ thống file cục bộ.

| Bước | Thực hiện |
|---|---|
| Java | Đã có JDK 21 (Spark 4.0 hỗ trợ Java 17/21) |
| Tải Spark | `spark-4.0.5-bin-hadoop3.tgz` từ `dlcdn.apache.org`, **kiểm tra SHA-512 khớp** với file `.sha512` chính thức |
| Giải nén | `D:\spark` (đường dẫn ASCII, không khoảng trắng) |
| Hadoop trên Windows | `D:\hadoop\bin\winutils.exe`, `hadoop.dll` (bản Hadoop 3.3.6) |
| Python | conda env `spark-lab03` (Python 3.11) + pandas, pyarrow, matplotlib |
| Biến môi trường (User) | `SPARK_HOME=D:\spark`, `HADOOP_HOME=D:\hadoop`, `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON`, thêm `D:\spark\bin;D:\hadoop\bin` vào `Path` |
| Log | `conf/log4j2.properties` với `rootLogger.level = warn` để log gọn |

> **Lưu ý thực tế:** thư mục dự án `D:\Cao học\First Year\DVĐM\Lab03` có ký tự tiếng Việt và khoảng trắng – nguồn gây lỗi quen thuộc của Spark/Hadoop trên Windows. Tôi tạo junction `D:\lab03 → thư mục dự án` (`mklink /J`) và chạy mọi lệnh Spark qua đường dẫn ASCII này.

Kiểm tra ba shell được giới thiệu trong Chapter 1 (ví dụ `myRange.where("number % 2 = 0").count()`):

| Shell | Kết quả |
|---|---|
| `pyspark` (Python) | `SparkSession available as 'spark'` → `PYSPARK_OK 4.0.5 500` |
| `spark-shell` (Scala) | `version 4.0.5` → `SCALA_OK 500` |
| `spark-sql` | `SQL_OK 500` |

### 1.2. Thực hành Chapter 2 – "A Gentle Introduction to Spark"

File [ch02/chapter2_gentle_intro.py](ch02/chapter2_gentle_intro.py) chạy lại lần lượt các ví dụ Python trong chương; dữ liệu `2015-summary.csv` lấy từ repo chính thức của sách. Toàn bộ output ở [outputs/chapter2_output.log](outputs/chapter2_output.log).

| Khái niệm trong sách | Ví dụ đã chạy | Kết quả / nhận xét |
|---|---|---|
| SparkSession | `spark` | Điểm vào duy nhất của ứng dụng, điều khiển các executor |
| DataFrame | `spark.range(1000).toDF("number")` | Bảng phân tán, 1 cột `number` |
| Partition | `myRange.rdd.getNumPartitions()` | **12** = số luồng CPU khi chạy `local[*]` |
| Transformation (lazy, narrow) | `myRange.where("number % 2 = 0")` | Không job nào được chạy cho đến khi có action |
| Action | `divisBy2.count()` | **500** |
| Đọc CSV + `inferSchema` | `spark.read...csv(".../2015-summary.csv")` | Schema `DEST_COUNTRY_NAME: string, ORIGIN_COUNTRY_NAME: string, count: int` |
| Wide transformation | `sort("count").explain()` | Plan có `Exchange rangepartitioning(... 200)` = shuffle |
| Cấu hình shuffle | `spark.sql.shuffle.partitions = 5` | Plan đổi thành `hashpartitioning(..., 5)` |
| DataFrame ⇔ SQL | `sqlWay.explain()` vs `dataFrameWay.explain()` | **Hai physical plan giống hệt nhau**: `FileScan → HashAggregate(partial_count) → Exchange → HashAggregate(count)` |
| Hàm tổng hợp | `max("count")` | `370002` (cả SQL và DataFrame) |
| Top 5 điểm đến | SQL và DataFrame API | United States 411352 · Canada 8399 · Mexico 7140 · United Kingdom 2025 · Japan 1548 – **trùng với kết quả in trong sách** |

Điểm khác so với sách (Spark 2.2): Spark 4 hiển thị `AdaptiveSparkPlan isFinalPlan=false` – cơ chế **Adaptive Query Execution** bật sẵn từ Spark 3.2, cho phép tối ưu lại plan khi đang chạy dựa trên thống kê thực tế của shuffle.

---

## 2. Chương trình đếm "HCMUS" trên Wikipedia

### 2.1. Bộ dữ liệu

Bộ dữ liệu trong `datasets/` là **Simple English Wikipedia, dump 01/09/2023** (theo `datasets/README.md`), định dạng Parquet với 4 cột `id, url, title, text`:

| File | Kích thước | Số bài viết |
|---|---|---|
| train.parquet | 146 MB | 226.242 |
| validation.parquet | 4,0 MB | 5.954 |
| test.parquet | 3,8 MB | 5.954 |
| **Tổng** | **~154 MB nén** (~290 MB khi nạp vào bộ nhớ) | **238.150** |

Bản Simple Wikipedia vừa với máy cá nhân 16 GB RAM nhưng vẫn đủ lớn để Spark chia nhiều partition. Bản English Wikipedia đầy đủ (~20 GB nén) cũng chạy được với chương trình này trên EMR mà không cần sửa code.

### 2.2. Thiết kế chương trình – [src/hcmus_count.py](src/hcmus_count.py)

**Định nghĩa:** số lần cụm từ xuất hiện như chuỗi con, không chồng lấn, trong cột `text`, mặc định *phân biệt hoa/thường*. Các tuỳ chọn: `--ignore-case`, `--whole-word` (khớp nguyên từ `\bHCMUS\b`), `--include-title` (tính cả tiêu đề bài).

```
spark.read.option("pathGlobFilter","*.parquet").parquet(input)    # bỏ qua README.md, *.png
   └─ select(id, title, content).cache()                         # dùng lại cho cả 2 cách tính
        ├─ (1) DataFrame API: regexp_count(content, regex) cho mỗi cụm từ → sum, count(c>0)
        │       → Catalyst/Tungsten thực thi hoàn toàn trong JVM
        └─ (2) RDD MapReduce: flatMap(doc → (phrase, n)) → reduceByKey(+) → collect
                → đúng mô hình MapReduce trong bài báo Spark (Zaharia et al., 2010)
```

- Hai cách tính chạy song song để **đối chiếu chéo**; chương trình in `[KHỚP]`/`[LỆCH]` cho từng cụm từ.
- Cụm từ được `re.escape` nên không bị hiểu nhầm thành regex. Có thể đếm nhiều cụm từ trong một lần đọc dữ liệu; cụm đầu tiên là cụm chính (mặc định `HCMUS`). Ngoài cụm chính, chương trình đếm thêm 4 cụm liên quan để đối chứng: *Ho Chi Minh City University, University of Science, Ho Chi Minh City, Vietnam*.
- Kết quả được ghi ra `--output` (CSV + JSON) bằng chính Spark, nên đường dẫn có thể là thư mục cục bộ, `hdfs://` hay `s3://`.
- Không có tham số nào gắn với môi trường cụ thể. Cùng một file chạy được ở `local[*]`, `spark://...` và YARN trên EMR.

### 2.3. Kiểm thử tính đúng đắn

Bộ dữ liệu thật không chứa "HCMUS" (xem 2.4), nên tôi tạo [tests/sample.parquet](tests/make_sample.py) (5 bài, cùng schema) có đáp án biết trước, gồm cả các trường hợp biên `HCMUSX`, `hcmus`, `Hcmus`:

| Chế độ | Đáp án mong đợi | Spark | |
|---|---|---|---|
| Mặc định | 5 lần / 3 bài | 5 / 3 (RDD cũng 5) | ✅ |
| `--ignore-case` | 7 lần / 4 bài | 7 / 4 | ✅ |
| `--whole-word` | 4 lần / 3 bài | 4 / 3 | ✅ |

Ngoài ra, tôi tính độc lập bằng **pandas** (`str.count`) trên toàn bộ dữ liệu làm baseline. Cả 5 cụm từ đều trùng với Spark.

### 2.4. Kết quả trên toàn bộ dữ liệu (local mode `local[*]`)

```
Số bài viết       : 238,150      Số partition : 12
[1] Kết quả DataFrame API (thời gian 3.39s)
    Cụm từ                            Số lần xuất hiện   Số bài viết
    HCMUS                                            0             0
    Ho Chi Minh City University                      4             3
    University of Science                           51            42
    Ho Chi Minh City                                77            54
    Vietnam                                      4,143         1,721
[2] Đối chiếu bằng RDD flatMap/reduceByKey (thời gian 27.21s)   → cả 5 cụm: [KHỚP]
KẾT LUẬN: cụm từ "HCMUS" xuất hiện 0 lần trong 0 / 238,150 bài viết.
```

Log đầy đủ: [outputs/run_local_mode.log](outputs/run_local_mode.log). Chạy thêm với `--ignore-case --include-title` ([log](outputs/run_local_ignorecase.log)) vẫn được **0**.

**Diễn giải kết quả.** "HCMUS" thật sự **không xuất hiện** trong Simple English Wikipedia bản 09/2023, kể cả khi không phân biệt hoa/thường và tính cả tiêu đề. Kết quả này hợp lý: Simple Wikipedia có ~240 nghìn bài, ít hơn nhiều so với ~6,8 triệu bài của English Wikipedia, và không có bài về Trường ĐH Khoa học Tự nhiên – ĐHQG TP.HCM. Các cụm liên quan vẫn đếm ra kết quả khác 0 (ví dụ "Ho Chi Minh City" 77 lần trong 54 bài). Kết hợp với bộ kiểm thử ở 2.3, điều này cho thấy chương trình hoạt động đúng; con số 0 là tính chất của dữ liệu.

**So sánh hai cách cài đặt:** DataFrame API (~3,4 s) nhanh hơn RDD Python (~27 s) khoảng **8 lần**. `regexp_count` chạy trong JVM trên dữ liệu cột. Bản RDD phải tuần tự hoá từng dòng từ JVM sang tiến trình Python worker rồi chạy regex bằng Python. Vì vậy với PySpark nên ưu tiên hàm có sẵn của DataFrame/SQL và tránh UDF/RDD khi có thể.

---

## 3. Kiến trúc cluster và demo trên standalone cluster cục bộ

### 3.1. Sơ đồ kiến trúc: 1 Master + 2 Worker (mỗi Worker 1 Executor) + Driver

![Kiến trúc standalone cluster](report/images/arch_standalone.png)

### 3.2. Giải thích các thành phần

| Thành phần | Trong cluster của tôi | Vai trò |
|---|---|---|
| **Driver** | Tiến trình `spark-submit` + Python trên localhost (*client deploy mode*), Spark UI `:4040` | Chạy hàm `main()`, tạo `SparkSession`. **DAGScheduler** chia mỗi action thành các *stage* tại ranh giới shuffle. **TaskScheduler** biến stage thành *task* (1 task/partition) và gửi tới executor. Driver nhận kết quả `collect()` |
| **Master** (Cluster Manager) | `spark://127.0.0.1:7077`, UI `:8080` | Quản lý danh sách Worker (heartbeat), nhận đăng ký ứng dụng và quyết định cấp bao nhiêu core/RAM trên Worker nào. Master **không chạy task** và không nằm trên đường đi của dữ liệu |
| **Worker 1, 2** | Mỗi Worker khai báo 4 core, 3 GB (UI `:8081`, `:8082`) | Tiến trình nền trên mỗi "máy", nhận lệnh của Master để khởi chạy/giám sát tiến trình Executor |
| **Executor 0, 1** | Mỗi Executor 4 core, 2 GB heap → 4 *task slot* | JVM thực thi task, giữ partition đã `cache()`, sinh Python worker cho phần RDD, trao đổi trực tiếp với Driver |

**Luồng thực thi** (đánh số theo sơ đồ):

1. `spark-submit` khởi tạo Driver; `SparkContext` **đăng ký ứng dụng** với Master và xin `spark.cores.max = 8` core.
2. Master chọn Worker còn tài nguyên và **ra lệnh khởi chạy executor** (`spark.executor.cores = 4`, `spark.executor.memory = 2g`): mỗi Worker chạy đúng 1 Executor.
3. Executor **đăng ký ngược với Driver**. Từ đây Driver làm việc trực tiếp với executor, không qua Master.
4. Khi gặp action (`count`, `collect`...), Driver lập DAG và **gửi task** (closure + mô tả partition) tới các slot rảnh.
5. Mỗi task **đọc một split** của file parquet (16 partition), tính `regexp_count` cho từng bài, rồi tổng hợp cục bộ (partial aggregate).
6. Kết quả từng phần (hoặc dữ liệu shuffle cho `reduceByKey`) được **gửi về Driver** để ra con số cuối cùng.

Cấu hình áp dụng ([cluster/spark-defaults.conf](cluster/spark-defaults.conf), tham khảo trang *Spark Configuration*):

| Thuộc tính | Giá trị | Ý nghĩa |
|---|---|---|
| `spark.executor.cores` / `spark.executor.memory` | 4 / 2g | Kích thước 1 executor vừa 1 Worker (4 core, 3 GB) |
| `spark.cores.max` | 8 | Tổng core tối đa của ứng dụng trên standalone cluster |
| `spark.default.parallelism`, `spark.sql.shuffle.partitions` | 16 | = 2 × tổng số core, đủ để cân bằng tải |
| `spark.serializer` | KryoSerializer | Tuần tự hoá nhanh và gọn hơn Java serializer |
| `spark.eventLog.enabled/dir` | true, `outputs/spark-events` | Xem lại ứng dụng qua History Server sau khi chạy xong |
| `spark.local.dir` | `D:/lab03/cluster/tmp` | Thư mục shuffle/block tạm, đặt ngoài `C:\Windows\Temp` |

### 3.3. Dựng cluster trên Windows

Các script `sbin/start-master.sh`, `start-worker.sh` không chạy được trên Windows. Theo hướng dẫn của bài Medium tham khảo, tôi gọi trực tiếp các lớp Master/Worker qua `spark-class` ([cluster/start-cluster.ps1](cluster/start-cluster.ps1)):

```powershell
spark-class org.apache.spark.deploy.master.Master --host 127.0.0.1 --port 7077 --webui-port 8080
spark-class org.apache.spark.deploy.worker.Worker spark://127.0.0.1:7077 --cores 4 --memory 3g --webui-port 8081 --work-dir cluster/work/worker1
spark-class org.apache.spark.deploy.worker.Worker spark://127.0.0.1:7077 --cores 4 --memory 3g --webui-port 8082 --work-dir cluster/work/worker2
```

Các bước demo:

```powershell
.\cluster\start-cluster.ps1      # → Master status=ALIVE aliveworkers=2 cores=8 memory=6144MB
.\cluster\submit-cluster.ps1     # spark-submit --master spark://127.0.0.1:7077 --deploy-mode client ...
.\cluster\stop-cluster.ps1
```

### 3.4. Kết quả demo trên cluster

Output ([outputs/run_standalone_cluster.log](outputs/run_standalone_cluster.log)):

```
Spark version     : 4.0.5
Master            : spark://127.0.0.1:7077
Application ID    : app-20261230084859-0000
Default parallel. : 16
Số bài viết       : 238,150      Số partition : 16
[1] DataFrame API (5.19s): HCMUS 0 | Ho Chi Minh City University 4 | University of Science 51 | Ho Chi Minh City 77 | Vietnam 4,143
[2] RDD (26.22s): cả 5 cụm [KHỚP]
KẾT LUẬN: cụm từ "HCMUS" xuất hiện 0 lần trong 0 / 238,150 bài viết.   Tổng thời gian: 49.88s
```

**Master UI** khi ứng dụng đang chạy: 2 Worker ALIVE, 8/8 core đang dùng, ứng dụng `Lab03-HCMUS-Count` RUNNING với 2 GB/executor:

![Master UI](report/images/02_master_ui_running.png)

**Executors** (qua History Server): ngoài driver có **Executor 0 và 1, mỗi executor 4 core**, tổng 133 task, **0 task lỗi**:

![Executors](report/images/03_app_executors.png)

**Jobs**: mỗi action là một job; stage đọc dữ liệu chạy 16/16 task song song trên 8 slot:

![Jobs](report/images/04_app_jobs.png)

Ảnh khác trong `report/images/`: Master UI lúc rảnh (`01`), UI của Worker 1/2 (`05`, `06`), Stages (`07`), danh sách đầy đủ 12 job đã hoàn thành (`08`).

**Nhận xét:**
- Kết quả trên cluster **trùng tuyệt đối** với local mode và baseline pandas.
- Executor 0 chạy 92 task, Executor 1 chạy 41 task. Scheduler giao task cho slot nào rảnh trước (và ưu tiên data locality), nên số task không chia đều nhưng tổng thời gian vẫn tối ưu.
- Ảnh `08` cho thấy hai job cuối (ghi `counts_csv` và `summary_json`, mỗi file chỉ vài dòng) mất ~20 s mỗi job. Thời gian này không nằm trong con số 49,88 s mà chương trình in ra (được đo trước bước ghi). Đây là chi phí commit file qua lớp Hadoop FileSystem trên Windows/standalone, chưa xác định chính xác nguyên nhân; nó không ảnh hưởng tới kết quả đếm.
- Thời gian trên cluster (~50 s) không nhanh hơn `local[*]` (~43 s). Cả hai chạy trên **cùng một máy**, và `local[*]` dùng 12 luồng trong 1 JVM, còn cluster chỉ được cấp 8 core và phải tốn thêm chi phí khởi chạy executor, truyền task qua mạng loopback và tuần tự hoá. Lợi ích của cluster chỉ thể hiện khi các Worker nằm trên **nhiều máy thật** (phần 4).

**Sự cố gặp phải và cách xử lý (Windows):**

| Sự cố | Nguyên nhân | Cách xử lý |
|---|---|---|
| `FAILED_READ_FILE... README.md is not a Parquet file` | Thư mục `datasets` chứa cả README/PNG | `option("pathGlobFilter", "*.parquet")` |
| `Failed to delete original file ... broadcast_8_python` (lần chạy `app-...084716-0000`) | Trên Windows, nhiều task trong cùng executor cùng mở file broadcast Python nên file bị khoá | Bỏ `sc.broadcast`, gửi danh sách regex (rất nhỏ) kèm closure; chuyển `spark.local.dir` khỏi `C:\Windows\Temp` |
| `NameError: spark` khi pipe lệnh vào `pyspark` | stdin không phải TTY nên Python không chạy file khởi tạo shell | Chạy interactive bình thường, hoặc `PYSPARK_DRIVER_PYTHON_OPTS=-i` |
| `Connection reset` lúc kết thúc | Executor bị đóng khi Driver dừng | Cảnh báo vô hại |

---

## 4. Demo trên Amazon EMR

### 4.1. Kiến trúc

![Kiến trúc EMR](report/images/arch_emr.png)

| Standalone cục bộ | Amazon EMR | Ghi chú |
|---|---|---|
| Master (Spark standalone) | **YARN ResourceManager** trên *Primary node* | EMR dùng YARN làm cluster manager |
| Worker | **YARN NodeManager** trên mỗi *Core node* | Core node chứa cả HDFS DataNode |
| Executor (JVM) | **YARN container** chạy executor | Số executor do *dynamic allocation* điều chỉnh (EMR bật sẵn) |
| Driver trên laptop | Driver trên Primary node (step, `--deploy-mode client`) | `--deploy-mode cluster` thì driver chạy trong YARN ApplicationMaster |
| File cục bộ `datasets/` | **Amazon S3** (`s3://bucket/datasets/`) | Tách lưu trữ khỏi tính toán: cluster có thể tắt sau khi chạy xong |

Cấu hình đề xuất: **1 Primary + 2 Core node `m5.xlarge`** (4 vCPU, 16 GB). Đây là bản thật trên nhiều máy của sơ đồ "1 Master + 2 Worker" ở phần 3.

### 4.2. Tự động hoá bằng [aws/run_emr.sh](aws/run_emr.sh)

Script làm trọn quy trình bằng AWS CLI. Chạy được trong **AWS CloudShell** (không cần cài gì) hoặc Git Bash sau khi `aws configure`:

```bash
BUCKET=lab03-spark-<mssv> REGION=ap-southeast-1 bash aws/run_emr.sh
```

1. Kiểm tra danh tính (`sts get-caller-identity`) và chọn bản EMR 7.x mới nhất (`list-release-labels`; có thể ép bằng `RELEASE_LABEL=...`).
2. Tạo bucket S3 (chặn public access) và upload `src/hcmus_count.py`, `datasets/*.parquet`, `tests/sample.parquet`.
3. Tạo IAM role mặc định nếu chưa có (`aws emr create-default-roles`).
4. `aws emr create-cluster` với `--applications Name=Spark`, 1 MASTER + 2 CORE, `--log-uri s3://.../logs/`, **2 Spark step** và `--auto-terminate`:
   - Step `1-sample-test`: chạy trên `tests/sample.parquet`, phải ra **HCMUS = 5 lần / 3 bài**, để chứng minh chương trình đếm đúng trên cloud.
   - Step `2-hcmus-wikipedia`: chạy trên toàn bộ `s3://.../datasets/`, kết quả ghi ra `s3://.../output/<run-id>/`.
5. Theo dõi trạng thái cluster/step 30 s một lần (STARTING → BOOTSTRAPPING → RUNNING → TERMINATING → TERMINATED).
6. Tải `stdout` của từng step, `describe-cluster`, danh sách instance và kết quả về `outputs/emr/<run-id>/`.

Dọn tài nguyên: `BUCKET=... DELETE_BUCKET=1 bash aws/cleanup_emr.sh`.

**Chi phí ước tính:** m5.xlarge ≈ 0,19 USD/giờ EC2 + 0,048 USD/giờ phí EMR. 3 node × ~15–20 phút ≈ **0,2–0,4 USD/lần chạy**; S3 không đáng kể. Cluster tự tắt sau khi các step xong (`--auto-terminate`), nên không phát sinh chi phí treo.

### 4.3. Cách làm tương đương trên AWS Console (để chụp ảnh demo)

1. **S3** → *Create bucket* → upload `hcmus_count.py` vào `code/`, các file parquet vào `datasets/`.
2. **EMR** → *Create cluster* → Release *emr-7.x* (Spark 3.5) hoặc *emr-spark-8.x* (Spark 4.x), Application bundle: *Spark*. Instance groups: Primary 1 × m5.xlarge, Core 2 × m5.xlarge, không dùng Task node. *Cluster termination*: tự động tắt sau khi chạy xong step. Log: `s3://<bucket>/logs/`. Service role / EC2 instance profile: `EMR_DefaultRole` / `EMR_EC2_DefaultRole`.
3. Thêm **Step** → loại *Spark application* → *Deploy mode*: Client. Application: `s3://<bucket>/code/hcmus_count.py`. Arguments: `--input s3://<bucket>/datasets/ --output s3://<bucket>/output/console-run`.
4. Theo dõi tab *Steps* (Pending → Running → Completed), mở *Spark History Server* ở tab *Applications*, xem *stdout* của step.
5. Ảnh nên chụp cho báo cáo: trang tổng quan cluster (2 core node), tab Steps *Completed*, stdout có dòng `KẾT LUẬN`, Spark History Server (Executors), thư mục `output/` trên S3.

### 4.4. Kết quả trên EMR

> ⚠️ **Phần này chưa chạy.** Máy thực hiện lab không có AWS CLI và thông tin đăng nhập AWS, nên chưa tạo được cluster thật. Sau khi chạy `aws/run_emr.sh`, dán vào đây nội dung `outputs/emr/<run-id>/2-hcmus-wikipedia_stdout` và các ảnh chụp ở mục 4.3.
>
> **Kết quả mong đợi** (cùng dữ liệu, cùng thuật toán): step 1 ra `HCMUS = 5 lần / 3 bài`. Step 2 ra `HCMUS = 0`, `Ho Chi Minh City University = 4`, `University of Science = 51`, `Ho Chi Minh City = 77`, `Vietnam = 4.143` trên 238.150 bài. Dòng `Master` sẽ là `yarn`.

---

## 5. Kết luận

- Đã cài đặt Spark 4.0.5 trên Windows và chạy lại toàn bộ ví dụ Chapter 2: kết quả trùng với sách, đồng thời quan sát được lazy evaluation, narrow/wide transformation, shuffle partitions và việc SQL và DataFrame biên dịch ra cùng một physical plan.
- Chương trình [src/hcmus_count.py](src/hcmus_count.py) đếm cụm từ bằng hai cách (DataFrame `regexp_count` và RDD MapReduce). Kết quả khớp nhau, khớp baseline pandas và đúng đáp án trên bộ kiểm thử có trường hợp biên.
- **"HCMUS" xuất hiện 0 lần trong 238.150 bài của Simple English Wikipedia (09/2023)**, kể cả khi không phân biệt hoa/thường và tính cả tiêu đề. Các cụm liên quan như "Ho Chi Minh City" (77 lần) và "University of Science" (51 lần) vẫn được tìm thấy.
- Đã dựng và chạy demo trên standalone cluster 1 Master + 2 Worker/Executor. Kết quả được xác nhận qua Master UI, Spark UI và History Server, kèm sơ đồ và giải thích luồng Driver → Master → Worker → Executor.
- Đã chuẩn bị đầy đủ kiến trúc, script tự động hoá và hướng dẫn cho Amazon EMR. Phần chạy thật trên AWS còn chờ thông tin đăng nhập của sinh viên.

## Tài liệu tham khảo
1. B. Chambers, M. Zaharia (2018). *Spark: The Definitive Guide*. O'Reilly Media – Chapter 1, 2.
2. M. Zaharia et al. (2010). *Spark: Cluster Computing with Working Sets*. HotCloud.
3. Apache Spark – Spark Standalone Mode: https://spark.apache.org/docs/latest/spark-standalone.html
4. Apache Spark – Configuration: https://spark.apache.org/docs/latest/configuration.html
5. *Creating Apache Spark Standalone Cluster on Windows* (Analytics Vidhya, Medium).
6. Amazon EMR Release Guide – Apache Spark: https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark.html
