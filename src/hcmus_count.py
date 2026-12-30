"""
Lab 03 - Đếm số lần xuất hiện cụm từ "HCMUS" trong bộ dữ liệu Wikipedia bằng Apache Spark.

Bộ dữ liệu: Simple English Wikipedia (dump 2023-09-01), định dạng Parquet với các cột
id, url, title, text (train/validation/test).

Chương trình chạy được ở cả 3 môi trường mà không cần sửa code:
  * local mode         : spark-submit --master local[*] hcmus_count.py --input datasets
  * standalone cluster : spark-submit --master spark://<host>:7077 hcmus_count.py ...
  * AWS EMR (YARN)     : spark-submit --deploy-mode cluster s3://.../hcmus_count.py --input s3://.../datasets

Định nghĩa "số lần xuất hiện": số lần cụm từ xuất hiện (không chồng lấn) như một chuỗi con
trong cột `text` (và tuỳ chọn cả `title`), mặc định PHÂN BIỆT hoa/thường. Có thể bật
--ignore-case (không phân biệt hoa/thường) và --whole-word (chỉ khớp nguyên từ, ví dụ
"HCMUS" khớp trong "HCMUS," nhưng không khớp trong "HCMUSX").

Hai cách cài đặt được chạy song song để đối chiếu:
  1. DataFrame API  : regexp_count trên từng văn bản rồi sum (Catalyst tối ưu, chạy trong JVM).
  2. RDD MapReduce  : flatMap -> (phrase, count) -> reduceByKey, đúng mô hình MapReduce
                      trong bài báo gốc của Spark (Zaharia et al., 2010).
"""

import argparse
import json
import re
import socket
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DEFAULT_PHRASES = [
    "HCMUS",                         # cụm từ đề bài yêu cầu
    "Ho Chi Minh City University",   # các cụm liên quan, dùng để đối chứng
    "University of Science",
    "Ho Chi Minh City",
    "Vietnam",
]


def parse_args():
    p = argparse.ArgumentParser(description="Count phrase occurrences in Wikipedia with Spark")
    p.add_argument("--input", required=True,
                   help="Thư mục hoặc file parquet (local path, file:///, hdfs:// hoặc s3://)")
    p.add_argument("--output", default=None,
                   help="Thư mục ghi kết quả (CSV + JSON). Bỏ trống thì chỉ in ra màn hình")
    p.add_argument("--phrases", nargs="+", default=DEFAULT_PHRASES,
                   help="Danh sách cụm từ cần đếm. Phần tử đầu tiên là cụm từ chính (mặc định HCMUS)")
    p.add_argument("--ignore-case", action="store_true", help="Không phân biệt hoa/thường")
    p.add_argument("--whole-word", action="store_true", help="Chỉ khớp nguyên từ (\\b...\\b)")
    p.add_argument("--include-title", action="store_true", help="Đếm cả trong cột title")
    p.add_argument("--top", type=int, default=10, help="Số bài viết chứa cụm từ nhiều nhất cần in")
    p.add_argument("--skip-rdd", action="store_true", help="Bỏ qua phần đối chiếu bằng RDD")
    return p.parse_args()


def build_regex(phrase, ignore_case, whole_word):
    """Biểu thức Java/Python regex tương đương cho một cụm từ (đã escape ký tự đặc biệt)."""
    body = re.escape(phrase)
    if whole_word:
        body = r"\b" + body + r"\b"
    if ignore_case:
        body = "(?i)" + body
    return body


def main():
    args = parse_args()
    t0 = time.time()

    spark = SparkSession.builder.appName("Lab03-HCMUS-Count").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print("=" * 72)
    print(f"Spark version     : {spark.version}")
    print(f"Master            : {sc.master}")
    print(f"Application ID    : {sc.applicationId}")
    print(f"Driver host       : {socket.gethostname()}")
    print(f"Default parallel. : {sc.defaultParallelism}")
    print(f"Input             : {args.input}")
    print(f"Phrases           : {args.phrases}")
    print(f"ignore_case={args.ignore_case} whole_word={args.whole_word} include_title={args.include_title}")
    print("=" * 72)

    # ------------------------------------------------------------------ đọc dữ liệu
    # pathGlobFilter: bỏ qua README.md, *.png... nằm chung thư mục với các file parquet
    df = spark.read.option("pathGlobFilter", "*.parquet").parquet(args.input)
    if args.include_title:
        df = df.withColumn("content", F.concat_ws("\n", "title", "text"))
    else:
        df = df.withColumn("content", F.col("text"))
    df = df.select("id", "title", "content").cache()

    n_docs = df.count()
    n_partitions = df.rdd.getNumPartitions()
    print(f"Số bài viết       : {n_docs:,}")
    print(f"Số partition      : {n_partitions}")

    # ------------------------------------------------------------------ 1) DataFrame API
    t1 = time.time()
    regexes = {p: build_regex(p, args.ignore_case, args.whole_word) for p in args.phrases}
    count_cols = []
    for i, (phrase, rx) in enumerate(regexes.items()):
        # regexp_count(str, regexp) có từ Spark 3.5 (Java regex, khớp không chồng lấn)
        count_cols.append(F.regexp_count(F.col("content"), F.lit(rx)).alias(f"c{i}"))
    per_doc = df.select("id", "title", *count_cols).cache()

    agg_exprs = []
    for i in range(len(args.phrases)):
        agg_exprs.append(F.sum(f"c{i}").alias(f"occ{i}"))
        agg_exprs.append(F.sum(F.when(F.col(f"c{i}") > 0, 1).otherwise(0)).alias(f"docs{i}"))
    agg = per_doc.agg(*agg_exprs).collect()[0]
    t_df = time.time() - t1

    results = []
    for i, phrase in enumerate(args.phrases):
        results.append({
            "phrase": phrase,
            "regex": regexes[phrase],
            "occurrences": int(agg[f"occ{i}"] or 0),
            "documents": int(agg[f"docs{i}"] or 0),
        })

    print("\n[1] Kết quả DataFrame API (thời gian %.2fs)" % t_df)
    print(f"    {'Cụm từ':<32}{'Số lần xuất hiện':>18}{'Số bài viết':>14}")
    for r in results:
        print(f"    {r['phrase']:<32}{r['occurrences']:>18,}{r['documents']:>14,}")

    # ------------------------------------------------------------------ 2) RDD MapReduce
    rdd_counts = None
    t_rdd = None
    if not args.skip_rdd:
        t2 = time.time()
        flags = re.IGNORECASE if args.ignore_case else 0
        py_patterns = [(p, re.compile(regexes[p].replace("(?i)", ""), flags)) for p in args.phrases]
        # Danh sách mẫu rất nhỏ nên gửi kèm closure (được serialize cùng task) thay vì
        # sc.broadcast: trên Windows, Python broadcast ở standalone cluster dễ lỗi khoá file
        # tạm ("Failed to delete original file ... broadcast") khi nhiều task chạy song song.

        def map_doc(row):
            text = row.content or ""
            for phrase, pat in py_patterns:
                n = len(pat.findall(text))
                if n:
                    yield phrase, n

        rdd_counts = dict(
            df.select("content").rdd
            .flatMap(map_doc)            # Map: (phrase, số lần trong 1 bài)
            .reduceByKey(lambda a, b: a + b)  # Reduce: cộng dồn theo cụm từ
            .collect()
        )
        t_rdd = time.time() - t2
        print("\n[2] Đối chiếu bằng RDD flatMap/reduceByKey (thời gian %.2fs)" % t_rdd)
        for r in results:
            v = rdd_counts.get(r["phrase"], 0)
            status = "KHỚP" if v == r["occurrences"] else "LỆCH"
            r["occurrences_rdd"] = v
            print(f"    {r['phrase']:<32}{v:>18,}   [{status}]")

    # ------------------------------------------------------------------ top bài viết
    main_phrase = args.phrases[0]
    print(f"\n[3] Top {args.top} bài viết chứa \"{main_phrase}\" nhiều nhất:")
    top_main = per_doc.where("c0 > 0").orderBy(F.desc("c0")).limit(args.top).collect()
    if not top_main:
        print(f"    (không có bài viết nào chứa \"{main_phrase}\")")
    for row in top_main:
        print(f"    {row['c0']:>6}  {row['title']}")

    # Để demo vẫn có nội dung, in thêm top cho cụm từ đầu tiên có kết quả > 0
    demo = next((i for i, r in enumerate(results) if r["occurrences"] > 0 and i > 0), None)
    top_demo = []
    if not top_main and demo is not None:
        print(f"\n    Top {args.top} bài viết cho cụm đối chứng \"{args.phrases[demo]}\":")
        top_demo = per_doc.where(f"c{demo} > 0").orderBy(F.desc(f"c{demo}")).limit(args.top).collect()
        for row in top_demo:
            print(f"    {row[f'c{demo}']:>6}  {row['title']}")

    elapsed = time.time() - t0
    summary = {
        "spark_version": spark.version,
        "master": sc.master,
        "application_id": sc.applicationId,
        "input": args.input,
        "documents_scanned": n_docs,
        "partitions": n_partitions,
        "ignore_case": args.ignore_case,
        "whole_word": args.whole_word,
        "include_title": args.include_title,
        "results": results,
        "top_documents_main_phrase": [{"title": r["title"], "count": int(r["c0"])} for r in top_main],
        "seconds_dataframe": round(t_df, 3),
        "seconds_rdd": round(t_rdd, 3) if t_rdd is not None else None,
        "seconds_total": round(elapsed, 3),
    }

    print("\n" + "=" * 72)
    print(f"KẾT LUẬN: cụm từ \"{main_phrase}\" xuất hiện {results[0]['occurrences']:,} lần "
          f"trong {results[0]['documents']:,} / {n_docs:,} bài viết.")
    print(f"Tổng thời gian: {elapsed:.2f}s")
    print("=" * 72)

    # ------------------------------------------------------------------ ghi kết quả
    if args.output:
        out = args.output.rstrip("/")
        spark.createDataFrame(
            [(r["phrase"], r["occurrences"], r["documents"]) for r in results],
            "phrase string, occurrences long, documents long",
        ).coalesce(1).write.mode("overwrite").option("header", True).csv(out + "/counts_csv")
        spark.createDataFrame([(json.dumps(summary, ensure_ascii=False),)], "summary string") \
            .coalesce(1).write.mode("overwrite").text(out + "/summary_json")
        print(f"Đã ghi kết quả vào: {out}/counts_csv và {out}/summary_json")

    print("SUMMARY_JSON " + json.dumps(summary, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
