"""Vẽ sơ đồ kiến trúc cluster cho báo cáo Lab 03 (xuất PNG vào report/images)."""
import os
import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT = sys.argv[1] if len(sys.argv) > 1 else "report/images"
os.makedirs(OUT, exist_ok=True)
plt.rcParams["font.family"] = "Segoe UI"

INK, MUTED = "#1f2937", "#6b7280"
C_DRIVER, C_MASTER, C_WORKER, C_EXEC, C_STORE = "#dbeafe", "#fde68a", "#e5e7eb", "#bbf7d0", "#fce7f3"


def box(ax, x, y, w, h, color, title, lines=(), edge=INK, fs=11, lw=1.4, title_dy=0.32):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
                                fc=color, ec=edge, lw=lw))
    ax.text(x + w / 2, y + h - title_dy, title, ha="center", va="top", fontsize=fs, weight="bold", color=INK)
    for i, t in enumerate(lines):
        ax.text(x + w / 2, y + h - title_dy - 0.36 - i * 0.30, t, ha="center", va="top", fontsize=fs - 2.5, color=INK)


def arrow(ax, p, q, label="", color=INK, rad=0.0, ls="-", lx=0, ly=0, fs=8.5):
    ax.add_patch(FancyArrowPatch(p, q, arrowstyle="-|>", mutation_scale=13, lw=1.3, color=color,
                                 connectionstyle=f"arc3,rad={rad}", linestyle=ls))
    if label:
        ax.text((p[0] + q[0]) / 2 + lx, (p[1] + q[1]) / 2 + ly, label, fontsize=fs, color=color,
                ha="center", va="center", bbox=dict(fc="white", ec="none", pad=1.2))


# ===================================================================== 1) standalone
fig, ax = plt.subplots(figsize=(14, 8.4))
ax.set_xlim(0, 14); ax.set_ylim(0, 8.4); ax.axis("off")
ax.text(7, 8.15, "Kiến trúc Spark Standalone cluster cục bộ (1 Master + 2 Worker) - Windows, 12 luồng CPU, 16 GB RAM",
        ha="center", fontsize=13.5, weight="bold", color=INK)
ax.add_patch(FancyBboxPatch((0.2, 0.15), 13.6, 7.65, boxstyle="round,pad=0.02,rounding_size=0.2",
                            fc="none", ec=MUTED, lw=1.2, ls="--"))
ax.text(0.4, 7.55, "Máy localhost (127.0.0.1) - mỗi thành phần là một tiến trình JVM riêng",
        fontsize=9.5, color=MUTED, style="italic")

box(ax, 0.5, 2.2, 3.7, 4.9, C_DRIVER, "DRIVER",
    ["(client deploy mode)", "", "Tiến trình spark-submit + Python", "SparkSession / SparkContext",
     "DAGScheduler: job -> stage", "TaskScheduler: stage -> task",
     "Gom kết quả collect()", "Spark UI :4040"], title_dy=0.35)
box(ax, 5.3, 6.15, 8.2, 1.2, C_MASTER, "MASTER (Cluster Manager)  -  spark://127.0.0.1:7077  -  Web UI :8080",
    ["Theo dõi worker (heartbeat), cấp core/RAM cho ứng dụng; không chạy task"], fs=10.5, title_dy=0.3)

for i, x in enumerate([5.3, 9.5]):
    ax.add_patch(FancyBboxPatch((x, 1.55), 4.0, 3.75, boxstyle="round,pad=0.02,rounding_size=0.15",
                                fc=C_WORKER, ec=INK, lw=1.4))
    ax.text(x + 2.0, 5.05, f"WORKER {i + 1}", ha="center", fontsize=11.5, weight="bold", color=INK)
    ax.text(x + 2.0, 4.72, f"4 core, 3 GB RAM  |  Web UI :{8081 + i}", ha="center", fontsize=8.8, color=INK)
    ax.add_patch(FancyBboxPatch((x + 0.2, 1.75), 3.6, 2.7, boxstyle="round,pad=0.02,rounding_size=0.12",
                                fc=C_EXEC, ec=INK, lw=1.3))
    ax.text(x + 2.0, 4.25, f"EXECUTOR {i}", ha="center", fontsize=10.5, weight="bold")
    ax.text(x + 2.0, 3.93, "JVM, 4 core, 2 GB heap", ha="center", fontsize=8.5)
    for k in range(4):
        tx = x + 0.35 + k * 0.85
        ax.add_patch(FancyBboxPatch((tx, 2.8), 0.7, 0.75, boxstyle="round,pad=0.01,rounding_size=0.06",
                                    fc="white", ec=INK, lw=1))
        ax.text(tx + 0.35, 3.175, f"Task\n{k + 1}", ha="center", va="center", fontsize=8)
    ax.text(x + 2.0, 2.45, "Cache partition (df.cache())", ha="center", fontsize=8.2)
    ax.text(x + 2.0, 2.12, "Python worker cho phần RDD", ha="center", fontsize=8.2)

box(ax, 5.3, 0.35, 8.2, 0.85, C_STORE, "datasets/*.parquet - Simple Wikipedia 2023-09: 238.150 bài, ~161 MB -> 16 partition",
    [], fs=10, title_dy=0.28)

arrow(ax, (4.2, 6.75), (5.3, 6.75), "", color="#1d4ed8")
ax.text(4.75, 7.0, "(1) đăng ký\nxin 8 core", ha="center", fontsize=8, color="#1d4ed8")
arrow(ax, (7.3, 6.15), (7.3, 5.3), "", color="#b45309")
arrow(ax, (11.5, 6.15), (11.5, 5.3), "", color="#b45309")
ax.text(9.4, 5.72, "(2) Master ra lệnh 2 Worker khởi chạy executor", ha="center", fontsize=8.5, color="#b45309")
arrow(ax, (4.2, 4.0), (5.5, 4.0), "", color="#1d4ed8")
arrow(ax, (5.5, 3.3), (4.2, 3.3), "", color="#047857")
ax.text(4.75, 4.35, "(4) task", ha="center", fontsize=8.5, color="#1d4ed8")
ax.text(4.75, 2.65, "(3) đăng ký\n(6) kết quả", ha="center", fontsize=8.5, color="#047857")
arrow(ax, (4.2, 5.45), (9.7, 5.1), "", color="#1d4ed8", rad=-0.06)
ax.text(5.75, 5.32, "(4)/(6) với Executor 1", ha="center", fontsize=8, color="#1d4ed8", bbox=dict(fc="white", ec="none", pad=1))
arrow(ax, (7.3, 1.2), (7.3, 1.75), "", color="#be185d")
arrow(ax, (11.5, 1.2), (11.5, 1.75), "", color="#be185d")
ax.text(9.4, 1.4, "(5) mỗi task đọc 1 split", ha="center", fontsize=8.5, color="#be185d")

fig.savefig(f"{OUT}/arch_standalone.png", dpi=150, bbox_inches="tight")
plt.close(fig)

# ===================================================================== 2) EMR
fig, ax = plt.subplots(figsize=(14, 7.6))
ax.set_xlim(0, 14); ax.set_ylim(0, 7.6); ax.axis("off")
ax.text(7, 7.35, "Kiến trúc chạy chương trình trên Amazon EMR (Spark on YARN) - 1 Primary + 2 Core node",
        ha="center", fontsize=13.5, weight="bold", color=INK)

box(ax, 0.3, 4.6, 3.0, 2.2, "#f3f4f6", "Máy sinh viên",
    ["AWS CLI (emr/run_emr.ps1)", "1. upload code + dữ liệu", "2. create-cluster + step", "3. tải log, kết quả"])
ax.add_patch(FancyBboxPatch((3.9, 0.3), 9.8, 6.7, boxstyle="round,pad=0.02,rounding_size=0.2",
                            fc="none", ec="#f59e0b", lw=1.5, ls="--"))
ax.text(4.1, 6.75, "AWS Region (ví dụ ap-southeast-1)  -  VPC / EMR cluster", fontsize=9.5, color="#b45309", style="italic")

box(ax, 4.3, 4.1, 4.0, 2.1, C_MASTER, "PRIMARY node (m5.xlarge)",
    ["YARN ResourceManager", "Spark DRIVER (client mode, step)", "HDFS NameNode, Spark History"])
for i, x in enumerate([4.3, 8.9]):
    ax.add_patch(FancyBboxPatch((x, 0.6), 4.3, 3.1, boxstyle="round,pad=0.02,rounding_size=0.15",
                                fc=C_WORKER, ec=INK, lw=1.4))
    ax.text(x + 0.2, 3.45, f"CORE node {i + 1} (m5.xlarge, 4 vCPU, 16 GB)", fontsize=10.5, weight="bold")
    ax.text(x + 0.2, 3.12, "YARN NodeManager + HDFS DataNode", fontsize=8.5)
    box(ax, x + 0.3, 0.8, 3.7, 2.0, C_EXEC, "YARN container: EXECUTOR",
        ["Task, Task, Task, Task", "Python worker (PySpark)"], fs=10)
box(ax, 9.1, 4.1, 4.3, 2.1, C_STORE, "Amazon S3 bucket",
    ["code/hcmus_count.py", "datasets/*.parquet", "output/   logs/"], fs=10.5)

arrow(ax, (3.3, 5.7), (4.3, 5.7), "", color="#1d4ed8")
arrow(ax, (3.3, 6.35), (9.1, 5.9), "", color="#be185d", rad=-0.1)
ax.text(6.3, 6.5, "upload / download (aws s3 cp)", ha="center", fontsize=8.5, color="#be185d", bbox=dict(fc="white", ec="none", pad=1))
arrow(ax, (6.3, 4.1), (6.3, 3.7), "cấp container", color="#b45309", lx=-0.75)
arrow(ax, (8.3, 4.3), (9.6, 3.7), "task / kết quả", color="#1d4ed8", lx=0.0, ly=0.15)
arrow(ax, (12.2, 4.1), (12.2, 3.7), "", color="#be185d")
ax.text(12.25, 3.9, "  đọc/ghi s3://", ha="left", va="center", fontsize=8, color="#be185d")
ax.text(8.6, 0.42, "Executor trên core node 1 cũng đọc/ghi S3 trực tiếp như core node 2", ha="center", fontsize=8, color="#be185d", style="italic")

fig.savefig(f"{OUT}/arch_emr.png", dpi=150, bbox_inches="tight")
plt.close(fig)
print("done")
