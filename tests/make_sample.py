"""Tạo bộ dữ liệu kiểm thử nhỏ (cùng schema với Wikipedia parquet) có đáp án biết trước.

Đáp án mong đợi với cụm "HCMUS":
  - mặc định (phân biệt hoa/thường) : 5 lần, 3 bài viết
  - --ignore-case                   : 7 lần (thêm "hcmus", "Hcmus"), 4 bài viết
  - --whole-word                    : 4 lần ("HCMUSX" bị loại), 3 bài viết
"""
import sys
import pandas as pd

rows = [
    ("1", "u1", "VNU-HCM", "HCMUS is the University of Science. HCMUS was founded in 1941."),  # 2
    ("2", "u2", "Students", "Many students of HCMUS study computer science, data science."),      # 1
    ("3", "u3", "Edge case", "Alumni of HCMUS. Not a match for whole-word: HCMUSX."),               # 2 (1 nguyên từ)
    ("4", "u4", "Lowercase", "hcmus and Hcmus are written in lower case."),                         # 0 (2 nếu ignore-case)
    ("5", "u5", "Unrelated", "Apache Spark is a unified analytics engine."),                         # 0
]

out = sys.argv[1] if len(sys.argv) > 1 else "tests/sample.parquet"
pd.DataFrame(rows, columns=["id", "url", "title", "text"]).to_parquet(out, index=False)
print("wrote", out)
