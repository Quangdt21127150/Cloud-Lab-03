# LAB 03 – APACHE SPARK: HƯỚNG DẪN THỰC HIỆN & QUAY VIDEO DEMO

Tài liệu này dành cho **thành viên đại diện nhóm** trình bày và demo Lab 03 trong video họp nhóm (Google Meet/Zoom). Đọc lần lượt từ trên xuống:

| Phần | Nội dung | Thời gian chuẩn bị |
|---|---|---|
| [A](#a-tổng-quan-bài-lab) | Bài lab gồm những gì, kết quả chính | 10 phút đọc |
| [B](#b-cài-đặt-môi-trường-trên-máy-của-bạn) | Cài Spark trên máy của bạn (Windows) | 30–45 phút |
| [C](#c-chạy-lại-từng-phần-của-bài-lab) | Chạy lại từng phần, kiểm tra kết quả | 20 phút |
| [D](#d-kịch-bản-quay-video) | Kịch bản quay video, phân vai, câu hỏi gợi ý | 20 phút tập dượt |
| [E](#e-xử-lý-sự-cố-thường-gặp) | Xử lý sự cố | khi cần |
| [F](#f-checklist-trước-khi-nộp) | Checklist trước khi nộp | 5 phút |

> 💡 **Nên làm Phần B và C xong ít nhất 1 ngày trước buổi quay.** Lần chạy đầu thường gặp lỗi môi trường, không nên để lúc đang ghi hình mới sửa.

---

## A. Tổng quan bài lab

### A.1. Yêu cầu đề bài và kết quả nhóm đã làm

| # | Yêu cầu | Đã làm | Trạng thái |
|---|---|---|---|
| 1 | Cài Spark (Chapter 1), thực hành Chapter 2 sách *Spark – The Definitive Guide* | Spark 4.0.5 trên Windows, script [ch02/chapter2_gentle_intro.py](ch02/chapter2_gentle_intro.py) | ✅ |
| 2 | Đếm số lần xuất hiện "HCMUS" trong bộ dữ liệu Wikipedia | [src/hcmus_count.py](src/hcmus_count.py) trên Simple English Wikipedia (238.150 bài) | ✅ |
| 3 | Vẽ, giải thích kiến trúc cluster, demo trên cluster cục bộ | 1 Master + 2 Worker/Executor, script trong [cluster/](cluster/) | ✅ |
| 4 | Demo trên nền tảng đám mây (Amazon EMR) | Script [aws/run_emr.sh](aws/run_emr.sh) + hướng dẫn Console | ⚠️ **Chưa chạy thật**, cần tài khoản AWS |

Báo cáo chi tiết (lý thuyết, số liệu, ảnh chụp): **[BaoCao_Lab03.md](BaoCao_Lab03.md)**. Đây là tài liệu chính để bạn ôn trước khi thuyết trình.

### A.2. Những con số cần nhớ

- **"HCMUS" xuất hiện 0 lần** trong 238.150 bài viết, kể cả khi không phân biệt hoa/thường và tính cả tiêu đề.
  - Lý do: Simple Wikipedia chỉ có khoảng 240 nghìn bài và **không có bài nào về trường ĐH KHTN**. Kết quả này đúng, chương trình không lỗi.
  - Bằng chứng chương trình chạy đúng:
    - Các cụm liên quan vẫn đếm ra kết quả: *Ho Chi Minh City* 77 lần, *University of Science* 51 lần, *Vietnam* 4.143 lần.
    - Bộ dữ liệu kiểm thử `tests/sample.parquet` có đáp án biết trước, chương trình đếm đúng **5 lần / 3 bài**.
    - Hai cách tính (DataFrame và RDD) cho kết quả trùng nhau, và trùng với cách đếm độc lập bằng pandas.
- DataFrame API mất khoảng **3,4 s**, RDD (Python) mất khoảng **27 s**, tức DataFrame nhanh hơn khoảng 8 lần.
- Cluster cục bộ: 2 Worker × 4 core × 3 GB, mỗi Worker chạy 1 Executor (4 core, 2 GB), tổng **8 core**. Tổng cộng 133 task, 0 task lỗi.

### A.3. Cấu trúc thư mục

```
Lab03/
├── README.md                  ← file này
├── BaoCao_Lab03.md            ← báo cáo đầy đủ
├── datasets/                  ← Simple Wikipedia: train/validation/test.parquet (~154 MB, KHÔNG có trên GitHub, xem B.0)
├── ch02/                      ← Phần 1: script Chapter 2 + dữ liệu flight-data
├── src/hcmus_count.py         ← Phần 2: chương trình đếm cụm từ
├── tests/                     ← dữ liệu kiểm thử có đáp án biết trước
├── cluster/                   ← Phần 3: env.ps1, start/stop/submit cluster, spark-defaults.conf
├── aws/                       ← Phần 4: run_emr.sh, cleanup_emr.sh
├── outputs/                   ← log + kết quả các lần chạy trước (để đối chiếu)
└── report/                    ← sơ đồ kiến trúc (arch_*.png) + ảnh chụp Web UI
```

> Khi chạy, Spark sẽ tự sinh thêm các thư mục/file tạm `cluster/logs/`, `cluster/work/`, `cluster/tmp/`, `metastore_db/`, `derby.log` (hai cái sau do `spark-sql`). Chúng không cần nộp, xoá được bất cứ lúc nào.

---

## B. Cài đặt môi trường trên máy của bạn

Hướng dẫn cho **Windows 10/11, RAM ≥ 8 GB** (khuyến nghị 16 GB). Dùng **PowerShell** cho mọi lệnh.

### B.0. Lấy bộ dữ liệu ⚠️ Repo GitHub không chứa dữ liệu

File `train.parquet` (~146 MB) vượt giới hạn 100 MB/file của GitHub, nên các file `datasets/*.parquet` đã được loại khỏi repo qua `.gitignore`. Hãy xin bộ dữ liệu từ người bàn giao (qua Google Drive/Zalo...), rồi chép đủ 3 file vào thư mục `datasets/`:

| File | Kích thước | Số bài viết |
|---|---|---|
| `train.parquet` | 153.034.938 byte | 226.242 |
| `validation.parquet` | 4.162.985 byte | 5.954 |
| `test.parquet` | 4.003.096 byte | 5.954 |

Nguồn dữ liệu: Simple English Wikipedia, dump 01/09/2023, trên Hugging Face. Xem [datasets/README.md](datasets/README.md). Nếu kích thước file khác bảng trên, kết quả đếm có thể khác với số liệu trong tài liệu này.

### B.1. Cài phần mềm

| Phần mềm | Phiên bản | Cách cài / kiểm tra |
|---|---|---|
| Java JDK | **17 hoặc 21** | Tải từ Oracle/Adoptium. Kiểm tra: `java -version` |
| Python | 3.10–3.12 (khuyến nghị dùng Miniconda) | `conda create -y -n spark-lab03 python=3.11` |
| Thư viện Python | pandas, pyarrow, matplotlib | `conda activate spark-lab03` rồi `pip install pandas pyarrow matplotlib` |
| Trình duyệt | Edge/Chrome | để mở Spark Web UI |

### B.2. Cài Spark (đúng như Chapter 1 của sách)

```powershell
# 1) Tải Spark 4.0.5 (pre-built for Hadoop 3) và giải nén vào D:\spark
New-Item -ItemType Directory -Force D:\spark-dl | Out-Null
Invoke-WebRequest https://dlcdn.apache.org/spark/spark-4.0.5/spark-4.0.5-bin-hadoop3.tgz -OutFile D:\spark-dl\spark.tgz
tar -xzf D:\spark-dl\spark.tgz -C D:\
Rename-Item D:\spark-4.0.5-bin-hadoop3 D:\spark

# 2) winutils cho Hadoop trên Windows
New-Item -ItemType Directory -Force D:\hadoop\bin | Out-Null
foreach ($f in 'winutils.exe','hadoop.dll') {
  Invoke-WebRequest "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/$f" -OutFile "D:\hadoop\bin\$f"
}

# 3) Giảm log cho gọn (chỉ hiện WARN trở lên)
(Get-Content D:\spark\conf\log4j2.properties.template) -replace '^rootLogger.level = info','rootLogger.level = warn' |
  Set-Content -Encoding ascii D:\spark\conf\log4j2.properties
```

> Nếu link `dlcdn.apache.org` báo 404 (do Apache đã chuyển bản cũ sang kho lưu trữ), dùng
> `https://archive.apache.org/dist/spark/spark-4.0.5/spark-4.0.5-bin-hadoop3.tgz`.

### B.3. Tạo đường dẫn không dấu cho thư mục lab ⚠️ Bắt buộc

Spark/Hadoop trên Windows **lỗi khi đường dẫn có tiếng Việt hoặc khoảng trắng** (ví dụ `D:\Cao học\...\DVĐM\Lab03`). Tạo junction `D:\lab03` trỏ vào thư mục lab, và **từ đây trở đi chỉ dùng `D:\lab03`**:

```powershell
cmd /c mklink /J D:\lab03 "<ĐƯỜNG DẪN THẬT TỚI THƯ MỤC Lab03>"
```

### B.4. Sửa 2 file cấu hình cho đúng máy của bạn

Hai file này đang ghi đường dẫn trên máy người bàn giao. Bạn cần đổi lại:

**[cluster/env.ps1](cluster/env.ps1):**

```powershell
$env:JAVA_HOME      = "C:\Program Files\Java\jdk-21"                       # ← thư mục JDK của bạn
$env:PYSPARK_PYTHON = "C:\Users\<TÊN_BẠN>\miniconda3\envs\spark-lab03\python.exe"   # ← python của env
```

Đường dẫn python của env lấy bằng lệnh `conda activate spark-lab03; python -c "import sys; print(sys.executable)"`.

**[cluster/spark-defaults.conf](cluster/spark-defaults.conf)**: sửa dòng `spark.pyspark.python` cho giống bên trên, nhưng dùng dấu `/`. Nếu bạn giữ đúng tên junction `D:\lab03` như B.3 thì không cần sửa `spark.eventLog.dir` và `spark.local.dir`.

### B.5. Kiểm tra cài đặt

Mỗi cửa sổ PowerShell mới đều phải **nạp biến môi trường trước**:

```powershell
. D:\lab03\cluster\env.ps1      # có dấu chấm + khoảng trắng ở đầu
cd D:\lab03
spark-submit --version          # phải in "version 4.0.5"
pyspark                         # gõ: spark.range(1000).where("id % 2 = 0").count()  → 500 ; thoát: exit()
```

---

## C. Chạy lại từng phần của bài lab

Luôn bắt đầu bằng `. D:\lab03\cluster\env.ps1; cd D:\lab03`. Log mẫu của nhóm nằm trong `outputs/` để bạn đối chiếu.

### C.1. Phần 1 – Chapter 2

```powershell
spark-submit --master "local[*]" ch02\chapter2_gentle_intro.py ch02\data
```

Kết quả đúng: `divisBy2.count()` → 500. Top 5: United States 411352, Canada 8399, Mexico 7140, United Kingdom 2025, Japan 1548. Log mẫu: [outputs/chapter2_output.log](outputs/chapter2_output.log).

### C.2. Phần 2 – Đếm "HCMUS"

```powershell
# (a) Kiểm thử tính đúng đắn trên dữ liệu có đáp án: 5 lần / 3 bài
spark-submit --master "local[*]" src\hcmus_count.py --input tests\sample.parquet --phrases HCMUS
#     thêm --ignore-case  → 7 lần / 4 bài ;  --whole-word → 4 lần / 3 bài

# (b) Chạy trên toàn bộ Wikipedia (~45 giây)
spark-submit --master "local[*]" --driver-memory 4g src\hcmus_count.py --input datasets --output outputs\local_result
```

Các tham số của chương trình:

| Tham số | Ý nghĩa |
|---|---|
| `--input` | file/thư mục parquet (đường dẫn cục bộ, `hdfs://` hoặc `s3://`) |
| `--output` | nơi ghi kết quả CSV + JSON (không bắt buộc) |
| `--phrases A B ...` | danh sách cụm từ; cụm **đầu tiên** là cụm chính (mặc định `HCMUS` + 4 cụm đối chứng) |
| `--ignore-case` / `--whole-word` / `--include-title` | không phân biệt hoa/thường / chỉ khớp nguyên từ / tính cả tiêu đề |
| `--skip-rdd` | bỏ phần đối chiếu bằng RDD (chạy nhanh hơn) |

### C.3. Phần 3 – Cluster cục bộ 1 Master + 2 Worker

```powershell
.\cluster\start-cluster.ps1     # → "Master status=ALIVE aliveworkers=2 cores=8 memory=6144MB"
```

Mở trình duyệt:
- Master UI: http://127.0.0.1:8080
- Worker 1: http://127.0.0.1:8081
- Worker 2: http://127.0.0.1:8082

```powershell
.\cluster\submit-cluster.ps1    # chạy chương trình lên cluster (~50 giây + ~40 giây ghi kết quả)
```

**Trong lúc chương trình đang chạy**, mở http://127.0.0.1:4040 (Spark UI của ứng dụng) và xem lần lượt:
- tab **Jobs**: các job và thanh tiến độ task;
- tab **Executors**: phải thấy `driver`, `0`, `1`, mỗi executor 4 core;
- quay lại Master UI: *Running Applications* có `Lab03-HCMUS-Count`, 8 core đang dùng.

> Spark UI ở cổng 4040 **tự tắt khi chương trình chạy xong**. Muốn xem lại sau khi chạy, mở History Server:
> ```powershell
> $env:SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:///D:/lab03/outputs/spark-events"
> spark-class org.apache.spark.deploy.history.HistoryServer     # mở http://127.0.0.1:18080, Ctrl+C để dừng
> ```

Dừng cluster sau khi demo: `.\cluster\stop-cluster.ps1`

### C.4. Phần 4 – Amazon EMR (nếu nhóm có tài khoản AWS)

⚠️ Phần này **tốn tiền thật**, khoảng 0,2–0,4 USD mỗi lần chạy. Cluster được cấu hình tự tắt sau khi chạy xong, nhưng hãy luôn kiểm tra lại.

Cách đơn giản nhất là dùng **AWS CloudShell** (biểu tượng `>_` trên thanh trên cùng của AWS Console), vì CloudShell đã có sẵn AWS CLI:

1. Nén thư mục lab gồm `src/`, `tests/`, `aws/`, `datasets/` (chỉ các file `.parquet`) thành `lab03.zip`. Trong CloudShell chọn *Actions → Upload file*, rồi chạy `unzip lab03.zip -d lab03 && cd lab03`.
   - Nếu file quá lớn, upload `datasets/*.parquet` lên S3 bằng giao diện web trước, rồi chạy script với `SKIP_UPLOAD=1`.
2. Chạy (tên bucket phải là duy nhất trên toàn AWS, chỉ dùng chữ thường, số và `-`):
   ```bash
   BUCKET=lab03-spark-<mssv> REGION=ap-southeast-1 bash aws/run_emr.sh
   ```
3. Script tự làm toàn bộ: tạo bucket → upload → tạo cluster 1 Primary + 2 Core `m5.xlarge` → chạy 2 bước (kiểm thử, rồi Wikipedia) → in kết quả → cluster tự tắt. Toàn bộ mất khoảng 15–20 phút.
4. Kết quả mong đợi:
   - bước `1-sample-test`: `HCMUS` 5 lần / 3 bài;
   - bước `2-hcmus-wikipedia`: HCMUS 0, Ho Chi Minh City University 4, University of Science 51, Ho Chi Minh City 77, Vietnam 4.143; dòng `Master : yarn`.
5. Chụp ảnh trong AWS Console → EMR → cluster vừa tạo: tab *Summary* (2 core node), tab *Steps* (Completed), *stdout* của bước 2, *Spark History Server*.
6. Dọn dẹp: `BUCKET=lab03-spark-<mssv> REGION=ap-southeast-1 DELETE_BUCKET=1 bash aws/cleanup_emr.sh`
7. Dán kết quả và ảnh vào **mục 4.4 của [BaoCao_Lab03.md](BaoCao_Lab03.md)**.

Nếu nhóm **không có tài khoản AWS**: trong video, hãy trình bày sơ đồ [report/images/arch_emr.png](report/images/arch_emr.png), đọc qua script `aws/run_emr.sh`, và **nói rõ là phần này chưa chạy thật**. Không trình bày như thể đã chạy.

---

## D. Kịch bản quay video

### D.1. Yêu cầu bắt buộc của đề

- [ ] Quay qua **Google Meet hoặc Zoom**, có **ghi hình** (Meet: *Hoạt động → Ghi*, Zoom: *Record*).
- [ ] **Mọi thành viên bật camera, mặt xuất hiện rõ** trong video. Nên bật chế độ hiển thị dạng lưới (gallery/tile) khi thảo luận.
- [ ] **Mỗi thành viên đặt ít nhất 1 câu hỏi** cho người thuyết trình, và người thuyết trình trả lời ngay trong video.
- [ ] Có phần **thảo luận** giữa các thành viên, không chỉ một người nói.

### D.2. Chuẩn bị trước khi bấm ghi

1. Chạy trước Phần C một lần để mọi thứ sẵn sàng. Mở PowerShell và **chạy sẵn** `. D:\lab03\cluster\env.ps1; cd D:\lab03`.
2. Mở sẵn trên trình duyệt: [BaoCao_Lab03.md](BaoCao_Lab03.md) (xem bằng VS Code, nhấn `Ctrl+Shift+V` để preview), 2 ảnh sơ đồ trong `report/images/`, và file `src/hcmus_count.py`.
3. Tăng cỡ chữ PowerShell và VS Code (`Ctrl` + `+`) để người xem đọc được khi chia sẻ màn hình.
4. Tắt thông báo (Focus assist), đóng các tab không liên quan.
5. Mỗi thành viên chọn sẵn câu hỏi của mình (xem D.4), tránh hai người hỏi trùng.

### D.3. Dàn ý (~25–30 phút)

| Phút | Nội dung | Thao tác trên màn hình |
|---|---|---|
| 0–2 | Chào, giới thiệu nhóm và từng thành viên (mọi người bật camera), mục tiêu Lab 03 | Bảng A.1 |
| 2–6 | **Phần 1** – Spark là gì (engine tính toán hợp nhất, xử lý song song trong bộ nhớ). Cách cài trên Windows (Spark, winutils, biến môi trường, junction `D:\lab03`) | `spark-submit --version`, mở `pyspark` gõ `spark.range(1000).where("id % 2 = 0").count()` |
| 6–10 | **Chapter 2** – SparkSession, DataFrame, partition, transformation (lazy) và action, narrow/wide (shuffle), SQL và DataFrame cho cùng một plan | Chạy `ch02\chapter2_gentle_intro.py`, chỉ vào `explain()` và bảng Top 5 |
| 10–15 | **Phần 2** – Bộ dữ liệu, thiết kế chương trình (DataFrame `regexp_count` và RDD `flatMap`/`reduceByKey`), chạy kiểm thử (5/3), chạy trên Wikipedia | Mở `src/hcmus_count.py`, chạy lệnh C.2 (a) rồi (b) |
| 15–16 | Giải thích vì sao **0 lần** và vì sao kết quả vẫn đáng tin | Chỉ vào các cụm đối chứng và dòng `[KHỚP]` |
| 16–22 | **Phần 3** – Sơ đồ kiến trúc, giải thích Driver / Master / Worker / Executor và 6 bước luồng chạy. Demo cluster | Mở `arch_standalone.png` → `start-cluster.ps1` → Master UI → `submit-cluster.ps1` → tab Jobs, Executors trên :4040 |
| 22–25 | **Phần 4** – Kiến trúc EMR (YARN, S3), so sánh với standalone, script tự động hoá, chi phí. Demo nếu đã chạy được | `arch_emr.png`, `aws/run_emr.sh` (hoặc ảnh/stdout EMR) |
| 25–30 | **Hỏi đáp và thảo luận**: lần lượt từng thành viên hỏi, người trình bày trả lời, các thành viên khác bổ sung | Chế độ lưới, tất cả bật camera |
| 30 | Tổng kết, cảm ơn | Mục 5 của báo cáo |

> Mẹo: nếu sợ chờ lâu, có thể bấm `submit-cluster.ps1` rồi vừa chờ vừa giải thích sơ đồ kiến trúc. Hoặc các thành viên có thể đặt câu hỏi xen kẽ ngay sau mỗi phần thay vì dồn hết về cuối; cách này giúp video tự nhiên hơn.

### D.4. Câu hỏi gợi ý cho thành viên, kèm ý trả lời cho người thuyết trình

Mỗi thành viên chọn một câu khác nhau. Có thể tự diễn đạt lại theo cách của mình.

| # | Câu hỏi | Ý chính để trả lời |
|---|---|---|
| 1 | Tại sao kết quả "HCMUS" là 0? Có phải chương trình sai không? | Dữ liệu là Simple Wikipedia (~240 nghìn bài), không có bài về ĐH KHTN. Bằng chứng chương trình đúng: bộ kiểm thử 5/3, các cụm đối chứng khác 0, DataFrame = RDD = pandas |
| 2 | Transformation và action khác nhau thế nào? Lazy evaluation có lợi gì? | Transformation chỉ ghi vào kế hoạch; action mới kích hoạt job. Nhờ lazy, Spark thấy toàn bộ kế hoạch nên tối ưu được (gộp bước, chỉ đọc cột cần thiết...) |
| 3 | Narrow và wide transformation khác nhau ra sao? | Narrow: mỗi partition đầu ra chỉ phụ thuộc 1 partition đầu vào (`where`, `select`). Wide: cần shuffle dữ liệu qua mạng (`sort`, `groupBy`), thể hiện bằng `Exchange` trong `explain()` |
| 4 | Vai trò của Master và Driver khác nhau thế nào? | Master chỉ quản lý tài nguyên (cấp core/RAM, theo dõi Worker), không chạy task. Driver chạy `main()`, lập DAG, chia stage/task, gửi task cho executor và gom kết quả |
| 5 | Worker và Executor có phải là một không? | Không. Worker là tiến trình quản lý tài nguyên của một máy. Executor là JVM do Worker khởi chạy cho **từng ứng dụng** để thực thi task. Một Worker có thể chứa nhiều executor |
| 6 | Vì sao chạy trên cluster cục bộ lại không nhanh hơn `local[*]`? | Cả hai chạy trên cùng một máy. `local[*]` dùng 12 luồng trong 1 JVM, cluster chỉ được cấp 8 core và tốn thêm chi phí khởi chạy executor, truyền task, tuần tự hoá. Cluster chỉ có lợi khi có nhiều máy thật |
| 7 | Tại sao bản DataFrame nhanh hơn RDD khoảng 8 lần? | DataFrame dùng hàm có sẵn `regexp_count`, chạy trong JVM và được Catalyst tối ưu. RDD Python phải chuyển từng dòng từ JVM sang tiến trình Python rồi chạy regex bằng Python |
| 8 | Số partition là bao nhiêu và quyết định bởi gì? | Local mode: 12 (= số luồng CPU). Cluster: 16, do cấu hình `spark.default.parallelism` / `spark.sql.shuffle.partitions = 16` (khoảng 2 × 8 core) và kích thước file |
| 9 | Nhóm gặp khó khăn gì khi chạy Spark trên Windows? | Đường dẫn có tiếng Việt (giải quyết bằng junction `D:\lab03`), cần winutils, thư mục dữ liệu có README (dùng `pathGlobFilter`), lỗi khoá file broadcast (bỏ `sc.broadcast`, đổi `spark.local.dir`). Xem bảng sự cố ở mục 3.4 của báo cáo |
| 10 | Chạy trên EMR khác gì chạy standalone cục bộ? | EMR dùng YARN làm cluster manager (ResourceManager thay cho Master, NodeManager thay cho Worker). Dữ liệu để trên S3 thay vì ổ đĩa cục bộ. Nhiều máy thật nên song song thật. Tính tiền theo giờ, có auto-terminate |
| 11 | Nếu dùng English Wikipedia đầy đủ (~20 GB) thì cần thay đổi gì? | Không cần sửa code, chỉ đổi `--input`. Nên chạy trên EMR với nhiều core node hơn, hoặc tăng RAM cho executor |
| 12 | `cache()` trong chương trình dùng để làm gì? | Dữ liệu được dùng lại nhiều lần (đếm số bài, tính DataFrame, tính RDD, lấy top bài). Cache giữ dữ liệu trong RAM của executor nên không phải đọc lại parquet mỗi lần |
| 13 | Client mode và cluster mode khác nhau thế nào? | Client: Driver chạy trên máy gọi `spark-submit` (nhóm dùng cách này để thấy output ngay). Cluster: Driver chạy bên trong cluster, phù hợp cho job chạy dài hoặc tự động |
| 14 | Định nghĩa "số lần xuất hiện" của nhóm là gì? `HCMUSX` có được tính không? | Chuỗi con không chồng lấn, phân biệt hoa/thường, nên `HCMUSX` **có** được tính. Thêm `--whole-word` thì không tính; `--ignore-case` thì tính cả `hcmus` |

### D.5. Sau khi quay

- Kiểm tra video: nghe rõ tiếng, đọc được chữ trên màn hình, **thấy mặt đủ các thành viên**, đủ câu hỏi của từng người.
- Đặt tên file theo quy định của môn, ví dụ `Nhom<X>_Lab03_Video.mp4`. Nếu nộp link Drive/YouTube, nhớ mở quyền xem.

---

## E. Xử lý sự cố thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| `... cannot be loaded because running scripts is disabled` khi chạy `.ps1` | Chạy một lần `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`. Nếu code được giải nén từ file zip tải về, chạy thêm `Get-ChildItem D:\lab03 -Recurse -Filter *.ps1 \| Unblock-File` |
| `spark-submit` không được nhận diện | Chưa nạp env: chạy `. D:\lab03\cluster\env.ps1` |
| `Python was not found` / `Cannot run program "python"` | Sai `PYSPARK_PYTHON` trong `env.ps1` hoặc `spark.pyspark.python` trong `spark-defaults.conf` |
| Lỗi liên quan đường dẫn, ký tự lạ, `URISyntaxException` | Đang chạy từ đường dẫn có tiếng Việt. Phải `cd D:\lab03` (junction) |
| `HADOOP_HOME and hadoop.home.dir are unset` / lỗi `winutils` | Kiểm tra có `D:\hadoop\bin\winutils.exe` và `hadoop.dll` |
| `README.md is not a Parquet file` | Đang dùng bản code cũ. Bản hiện tại đã có `pathGlobFilter` |
| `aliveworkers=0` khi chạy `start-cluster.ps1` | Xem `cluster\logs\worker1.log`. Thường do cổng 7077/8080 đang bị chiếm: chạy `.\cluster\stop-cluster.ps1` rồi khởi động lại |
| Cổng 4040 không mở được | Ứng dụng đã chạy xong (UI tự tắt), xem lại bằng History Server (mục C.3) |
| Thiếu RAM, máy chậm | Trong `start-cluster.ps1` giảm `-Cores 2 -Memory 2g`; trong `spark-defaults.conf` đặt `spark.executor.cores 2`, `spark.executor.memory 1g`, `spark.cores.max 4` |
| Tiếng Việt in ra bị lỗi font trong PowerShell | Chỉ là lỗi hiển thị. Chạy `chcp 65001` trước, hoặc xem file log bằng VS Code |
| Cảnh báo `Connection reset` lúc kết thúc | Vô hại: Driver đóng kết nối khi tắt executor |
| EMR: `create-cluster` báo lỗi về role | Chạy `aws emr create-default-roles` (script đã tự làm). Tài khoản cần quyền IAM/EMR/S3 |
| EMR: không tạo được bucket | Tên bucket đã có người dùng. Đổi `BUCKET=` sang tên khác |

---

## F. Checklist trước khi nộp

- [ ] Chạy lại được Phần 1, 2, 3 trên máy người thuyết trình, kết quả khớp mục A.2
- [ ] (Nếu có AWS) Đã chạy EMR, dán kết quả và ảnh vào mục 4.4 của báo cáo, **đã dọn tài nguyên** (`cleanup_emr.sh`, kiểm tra EMR Console không còn cluster đang chạy)
- [ ] Video: đủ mặt mọi thành viên, mỗi người ≥ 1 câu hỏi, có thảo luận, nghe/nhìn rõ
- [ ] Nộp kèm: link repo GitHub (không chứa `datasets/*.parquet`, nguồn dữ liệu ghi ở mục B.0), video/link video
