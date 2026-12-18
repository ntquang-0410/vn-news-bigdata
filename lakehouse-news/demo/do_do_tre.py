"""Đo độ trễ của pipeline: cứ vài giây lấy số tin trong Kafka và số tin Bronze đã đọc.

    tre = (tổng tin trong Kafka) - (tin Bronze đã đọc)

Bronze đã đọc = số gốc lúc bắt đầu + tổng "nhận N tin" trong log của container pipeline.
Dừng khi có file `dung` trong thư mục demo, hoặc hết --toi-da phút.

Cách dùng (từ thư mục lakehouse-news):
    python demo/do_do_tre.py --bronze-goc 11445 --ra demo/do_tre.csv
"""
import argparse, os, re, subprocess, time

DOT = re.compile(r"Bronze đợt (\d+): nhận (\d+) tin, xử lý ([\d.]+) tin/giây, tồn trung bình mỗi phân vùng ([\d.]+)")


def chay(lenh):
    return subprocess.run(lenh, capture_output=True, text=True, encoding="utf-8", errors="replace").stdout


def kafka_tong():
    out = chay(["docker", "exec", "news-kafka-1", "/opt/kafka/bin/kafka-get-offsets.sh",
                "--bootstrap-server", "localhost:9092", "--topic", "tin-tho"])
    return sum(int(d.rsplit(":", 1)[1]) for d in out.split() if d.count(":") == 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bronze-goc", type=int, required=True, help="số tin Bronze đã đọc lúc bắt đầu đo")
    ap.add_argument("--ra", default="demo/do_tre.csv")
    ap.add_argument("--cach", type=int, default=10, help="giây giữa hai lần lấy mẫu")
    ap.add_argument("--toi-da", type=int, default=30, help="số phút tối đa")
    ap.add_argument("--bat-dau", help="mốc bắt đầu (UTC, dạng 2026-12-18T06:13:00): đo tiếp một lần đo bị ngắt")
    ap.add_argument("--anexar", action="store_true", help="ghi nối vào file csv đã có")
    a = ap.parse_args()
    dung = os.path.join(os.path.dirname(os.path.abspath(a.ra)), "dung")
    if os.path.exists(dung): os.remove(dung)
    t0 = time.time(); bat_dau = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t0))
    if a.bat_dau:
        bat_dau = a.bat_dau
        t0 = time.mktime(time.strptime(bat_dau, "%Y-%m-%dT%H:%M:%S")) - time.timezone  # coi mốc là giờ UTC
    da_thay = {}
    with open(a.ra, "a" if a.anexar else "w", encoding="utf-8") as f:
        if not a.anexar:
            f.write("giay,kafka_tong,bronze_da_doc,tre,bronze_dot,silver_dot,gold_lan,tin_giay\n")
        while time.time() - t0 < a.toi_da * 60 and not os.path.exists(dung):
            log = chay(["docker", "logs", "--since", bat_dau + "Z", "news-pipeline-1"])
            for m in DOT.finditer(log):
                da_thay[int(m.group(1))] = (int(m.group(2)), float(m.group(3)))
            tong_doc = a.bronze_goc + sum(v[0] for v in da_thay.values())
            kt = kafka_tong()
            silver = len(re.findall(r"Silver đợt \d+:", log)); gold = len(re.findall(r"Gold đã cập nhật", log))
            moi = da_thay[max(da_thay)][1] if da_thay else 0
            f.write(f"{int(time.time() - t0)},{kt},{tong_doc},{kt - tong_doc},{max(da_thay) if da_thay else 0},{silver},{gold},{moi}\n"); f.flush()
            time.sleep(a.cach)


if __name__ == "__main__":
    main()
