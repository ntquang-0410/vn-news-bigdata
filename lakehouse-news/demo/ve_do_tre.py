"""Vẽ đồ thị độ trễ từ demo/do_tre.csv.
Chạy: python demo/ve_do_tre.py demo/do_tre.csv demo/do_tre.png [giây bắt đầu đổ dồn]"""
import sys, pandas as pd, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
for f in ["Segoe UI", "Arial", "DejaVu Sans"]:
    if any(x.name == f for x in fm.fontManager.ttflist):
        plt.rcParams["font.family"] = f; break
d = pd.read_csv(sys.argv[1]); d["phut"] = d["giay"] / 60
fig, (a, b) = plt.subplots(2, 1, figsize=(11, 8), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
a.fill_between(d["phut"], d["tre"], color="#e4572e", alpha=0.35, label="Độ trễ (tin Kafka đã có nhưng Bronze chưa đọc)")
a.plot(d["phut"], d["tre"], color="#e4572e"); a.set_ylabel("Số tin chưa xử lý"); a.grid(alpha=0.3)
if len(sys.argv) > 3:
    t1 = float(sys.argv[3]) / 60; t2 = d[d["kafka_tong"] == d["kafka_tong"].max()]["phut"].iloc[0]
    a.axvspan(t1, t2, color="#999", alpha=0.15); a.annotate("Đang đổ dồn dữ liệu vào Kafka", (t1 + 0.1, d["tre"].max() * 0.8), fontsize=9)
i = d["tre"].idxmax(); a.annotate(f"Đỉnh: {int(d['tre'][i])} tin", (d["phut"][i], d["tre"][i]), xytext=(d["phut"][i] + 0.8, d["tre"][i] * 0.9), arrowprops={"arrowstyle": "->"})
a.set_title("Pipeline chịu tải: độ trễ tăng khi đổ dồn rồi về 0, không mất tin"); a.legend(loc="upper left", fontsize=9)
b.plot(d["phut"], d["kafka_tong"], label="Tổng tin trong Kafka", color="#1f77b4"); b.plot(d["phut"], d["bronze_da_doc"], label="Tin Bronze đã đọc", color="#2ca02c")
b.set_xlabel("Phút kể từ lúc bật pipeline"); b.set_ylabel("Số tin"); b.grid(alpha=0.3); b.legend(fontsize=9)
fig.tight_layout(); fig.savefig(sys.argv[2], dpi=110); print("da ve", sys.argv[2])
