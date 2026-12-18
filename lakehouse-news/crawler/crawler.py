"""Thu thập bài báo từ VnExpress, Tuổi Trẻ, Dân Trí.

Bốn chế độ:
  backfill  Lấy BÀI CŨ số lượng lớn (từ sơ đồ trang của Tuổi Trẻ, Dân Trí và các trang
            chuyên mục của VnExpress), lưu file và gửi vào Kafka. Chạy một lần để có nhiều dữ liệu.
  rss       Đọc RSS, tải các bài chưa lấy, lưu file .jsonl.gz (1 dòng 1 bài)
            và gửi vào Kafka nếu có --kafka.
  phat-lai  Đọc lại các file .jsonl.gz đã lưu và gửi vào Kafka thật nhanh,
            để thử hệ thống khi dữ liệu đổ về dồn dập.
  quang     Đọc kho bài của Quang (thư mục date=*/ hoặc file .zip), bóc page.html bằng cùng
            cách với bài mình tự crawl rồi gửi vào Kafka.
"""
import argparse, glob, gzip, hashlib, html, json, os, re, signal, threading, time, zipfile
from datetime import datetime, timezone

import requests
from bs4 import BeautifulSoup

UA = "Mozilla/5.0 (student lakehouse demo)"
NGHI_GIUA_2_LAN_TAI = 1.0          # giây, để không làm phiền máy chủ của báo

NGUON = {
    "vnexpress": {
        "rss": ["https://vnexpress.net/rss/tin-moi-nhat.rss", "https://vnexpress.net/rss/kinh-doanh.rss",
                "https://vnexpress.net/rss/the-thao.rss", "https://vnexpress.net/rss/giao-duc.rss",
                "https://vnexpress.net/rss/suc-khoe.rss", "https://vnexpress.net/rss/so-hoa.rss"],
        "sapo": "p.description", "noi_dung": "article.fck_detail",
    },
    "tuoitre": {
        "rss": ["https://tuoitre.vn/rss/tin-moi-nhat.rss"],
        "sapo": "[data-role=sapo]", "noi_dung": "div[data-role=content]",
    },
    "dantri": {
        "rss": ["https://dantri.com.vn/rss/home.rss"],
        "sapo": "[data-slot=sapo]", "noi_dung": "div[data-slot=content]",
    },
}

phien = requests.Session()
phien.headers["User-Agent"] = UA


def bay_gio():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def lay_link_rss(url_rss):
    xml = phien.get(url_rss, timeout=20).text
    links = re.findall(r"<link>(?:<!\[CDATA\[)?\s*(https?://[^<\]\s]+?\.html?)\s*(?:\]\]>)?</link>", xml)
    return list(dict.fromkeys(links))  # bỏ trùng, giữ thứ tự


def doc_json_ld(soup):
    for the in soup.find_all("script", type="application/ld+json"):
        try:
            d = json.loads(the.string or "")
        except ValueError:
            continue
        for muc in (d if isinstance(d, list) else d.get("@graph", [d])):
            if isinstance(muc, dict) and "Article" in str(muc.get("@type")):
                return muc
    return {}


def ten_tac_gia(ld, soup, nguon):
    a = ld.get("author")
    if isinstance(a, list):
        a = a[0] if a else None
    if isinstance(a, dict):
        a = a.get("name")
    if a and a.lower() not in ("vnexpress", "tuoi tre", "dân trí"):
        return a
    if nguon == "vnexpress":  # VnExpress ghi tên ở đoạn cuối, căn phải, in đậm
        for p in reversed(soup.select("article.fck_detail p")):
            if p.find("strong") and "right" in (p.get("style") or "") + " ".join(p.get("class", [])):
                return p.get_text(" ", strip=True)
    return None


def boc_bai(url, nguon, html_tho):
    cau_hinh = NGUON[nguon]
    soup = BeautifulSoup(html_tho, "lxml")
    ld = doc_json_ld(soup)
    vung = soup.select_one(cau_hinh["noi_dung"])
    doan = []
    if vung:
        for p in vung.find_all("p"):
            if p.find_parent(["figure", "figcaption"]):
                continue  # chú thích ảnh
            lop = " ".join(p.get("class", []))
            if "Image" in lop or "caption" in lop.lower():
                continue
            if p.find("strong") and "right" in (p.get("style") or "") + lop:
                continue  # dòng tên tác giả cuối bài, đã lấy riêng ở tac_gia
            t = p.get_text(" ", strip=True)
            if t:
                doan.append(t)
    sapo = soup.select_one(cau_hinh["sapo"])
    muc = ld.get("articleSection")
    tu_khoa = ld.get("keywords")
    if not tu_khoa:          # Dân Trí không ghi từ khóa trong JSON-LD mà ghi ở thẻ meta
        meta = soup.find("meta", attrs={"name": "keywords"})
        tu_khoa = meta.get("content") if meta else None
    if isinstance(tu_khoa, str):
        tu_khoa = [k.strip() for k in tu_khoa.split(",") if k.strip()]
    return {
        "url": url,
        "nguon": nguon,
        "chuyen_muc_bao": (muc[0] if isinstance(muc, list) and muc else muc) or None,
        "tieu_de": html.unescape(ld.get("headline") or (soup.h1.get_text(strip=True) if soup.h1 else "")) or None,
        "mo_ta": sapo.get_text(" ", strip=True) if sapo else html.unescape(ld.get("description") or "") or None,
        "noi_dung": "\n\n".join(doan) or None,
        "tac_gia": ten_tac_gia(ld, soup, nguon),
        "tu_khoa": tu_khoa or None,
        "ngay_dang": ld.get("datePublished"),
        "ngay_sua": ld.get("dateModified"),
        "thoi_diem_thu_thap": bay_gio(),
        "html_tho": html_tho,
    }


def tao_producer(kafka):
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=kafka,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        compression_type="gzip",           # HTML nén còn khoảng 1/5
        max_request_size=8 * 1024 * 1024,  # trang báo có thể vài trăm KB
        linger_ms=50,
    )


def chay_rss(a):
    os.makedirs(a.thu_muc, exist_ok=True)
    so_da_lay = os.path.join(a.thu_muc, "da_lay.txt")
    da_lay = set(open(so_da_lay, encoding="utf-8").read().split()) if os.path.exists(so_da_lay) else set()
    producer = tao_producer(a.kafka) if a.kafka else None
    while True:
        for nguon, ch in NGUON.items():
            links = []
            for r in ch["rss"]:
                try:
                    links += lay_link_rss(r)
                except requests.RequestException as e:
                    print(f"[{nguon}] lỗi đọc RSS {r}: {e}")
                time.sleep(NGHI_GIUA_2_LAN_TAI)
            moi = [u for u in dict.fromkeys(links) if hashlib.sha1(u.encode()).hexdigest() not in da_lay][: a.toi_da]
            if not moi:
                print(f"[{nguon}] không có bài mới"); continue
            ten = os.path.join(a.thu_muc, f"{datetime.now():%Y-%m-%d}_{nguon}_{datetime.now():%H%M%S}.jsonl.gz")
            ok = loi = 0
            with gzip.open(ten, "wt", encoding="utf-8") as f, open(so_da_lay, "a", encoding="utf-8") as s:
                for url in moi:
                    try:
                        r = phien.get(url, timeout=20)
                        r.raise_for_status()
                        r.encoding = "utf-8"
                        bai = boc_bai(url, nguon, r.text)
                    except Exception as e:
                        loi += 1; print(f"  lỗi {url}: {e}")
                    else:
                        f.write(json.dumps(bai, ensure_ascii=False) + "\n")
                        s.write(hashlib.sha1(url.encode()).hexdigest() + "\n")
                        da_lay.add(hashlib.sha1(url.encode()).hexdigest())
                        if producer:
                            producer.send(a.topic, key=url, value=bai)
                        ok += 1
                    time.sleep(NGHI_GIUA_2_LAN_TAI)
            if producer:
                producer.flush()
            print(f"[{nguon}] lấy {ok} bài, lỗi {loi} -> {os.path.basename(ten)}")
        if not a.lap:
            break
        print(f"Nghỉ {a.lap} phút rồi đọc RSS lần nữa"); time.sleep(a.lap * 60)


# ---------- BACKFILL: lấy bài cũ ----------

CHUYEN_MUC_VNE = ["thoi-su", "the-gioi", "kinh-doanh", "bat-dong-san", "khoa-hoc-cong-nghe", "giai-tri",
                  "the-thao", "phap-luat", "giao-duc", "suc-khoe", "doi-song", "du-lich", "oto-xe-may"]


def tai_trang(ses, url, **kw):
    """Tải một trang; đứt kết nối thì thử lại (tối đa 4 lần, mỗi lần chờ lâu hơn)."""
    for lan in range(1, 5):
        try:
            r = ses.get(url, timeout=60, **kw)
            break
        except (requests.ConnectionError, requests.Timeout):
            if lan == 4:
                raise
            time.sleep(3 * lan)
    r.raise_for_status()
    r.encoding = "utf-8"
    return r


def link_dantri(ses, nghi):
    """Sơ đồ trang của Dân Trí chia theo tháng, lấy từ tháng mới nhất về trước."""
    chi_muc = tai_trang(ses, "https://dantri.com.vn/sitemap.xml").text
    thang = re.findall(r"<loc>(https://dantri\.com\.vn/sitemaps/article-(\d{4}-\d{2})-\d{2}\.xml)</loc>", chi_muc)
    for url, _ in sorted(thang, key=lambda x: x[1], reverse=True):
        time.sleep(nghi)
        yield from re.findall(r"<loc>(https://dantri\.com\.vn/[^<]+\.htm)</loc>", tai_trang(ses, url).text)


def link_tuoitre(ses, nghi):
    """Sơ đồ trang của Tuổi Trẻ chia theo đợt 5 ngày, lấy từ đợt mới nhất về trước."""
    chi_muc = tai_trang(ses, "https://tuoitre.vn/sitemaps/index.rss").text
    dot = re.findall(r"<loc>(https?://tuoitre\.vn/StaticSitemaps/sitemaps-(\d+)-(\d+)-(\d+)-\d+\.xml)</loc>", chi_muc)
    for url, *_ in sorted(dot, key=lambda x: tuple(map(int, x[1:])), reverse=True):
        time.sleep(nghi)
        yield from re.findall(r"<loc>\s*(https?://tuoitre\.vn/[^<\s]+\.htm)\s*</loc>", tai_trang(ses, url).text)


def link_vnexpress(ses, nghi):
    """VnExpress chuyển hướng sơ đồ trang, nên lật từng trang chuyên mục: thoi-su, thoi-su-p2..."""
    con_lai, da_thay, trang = list(CHUYEN_MUC_VNE), set(), 1
    while con_lai:
        for muc in list(con_lai):
            time.sleep(nghi)
            url = f"https://vnexpress.net/{muc}" + (f"-p{trang}" if trang > 1 else "")
            r = ses.get(url, timeout=60, allow_redirects=False)
            r.encoding = "utf-8"
            moi = []
            if r.status_code == 200:
                links = re.findall(r"https://vnexpress\.net/[a-z0-9-]+-\d{7}\.html", r.text)
                moi = [u for u in dict.fromkeys(links) if u not in da_thay]
            if not moi:            # hết trang của chuyên mục này
                con_lai.remove(muc)
                continue
            da_thay.update(moi)
            yield from moi
        trang += 1


LINK_CU = {"vnexpress": link_vnexpress, "tuoitre": link_tuoitre, "dantri": link_dantri}


def backfill_mot_bao(nguon, a, producer, da_lay, so, khoa, dung):
    ses = requests.Session()
    ses.headers["User-Agent"] = UA
    ok = loi = loi_lien_tiep = 0
    f = None
    try:
        for url in LINK_CU[nguon](ses, a.nghi):
            if dung.is_set() or ok >= a.toi_da:
                break
            ma = hashlib.sha1(url.encode()).hexdigest()
            if ma in da_lay:
                continue
            try:
                bai = boc_bai(url, nguon, tai_trang(ses, url).text)
            except Exception as e:
                loi += 1; loi_lien_tiep += 1
                print(f"  lỗi {url}: {e}")
                if loi_lien_tiep >= 20:   # máy chủ từ chối liên tục thì dừng, không tải cố
                    print(f"[{nguon}] lỗi 20 lần liền, dừng"); break
                time.sleep(a.nghi)
                continue
            loi_lien_tiep = 0
            if ok % 500 == 0:             # mỗi file tối đa 500 bài
                if f:
                    f.close()
                f = gzip.open(os.path.join(a.thu_muc,
                              f"{datetime.now():%Y-%m-%d}_{nguon}_backfill_{datetime.now():%H%M%S}.jsonl.gz"),
                              "wt", encoding="utf-8")
            f.write(json.dumps(bai, ensure_ascii=False) + "\n")
            f.flush()     # ghi xuống đĩa ngay: máy tắt ngang thì file vẫn đọc được tới bài này
            if producer:
                producer.send(a.topic, key=url, value=bai)
            with khoa:
                so.write(ma + "\n"); so.flush()
                da_lay.add(ma)
            ok += 1
            if ok % 50 == 0:
                print(f"[{nguon}] đã lấy {ok}/{a.toi_da} bài, bài đang lấy đăng ngày {(bai['ngay_dang'] or '?')[:10]}")
            time.sleep(a.nghi)
    except requests.RequestException as e:
        print(f"[{nguon}] không đọc được danh sách bài: {e}")
    finally:
        if f:
            f.close()
        print(f"[{nguon}] xong: {ok} bài, lỗi {loi}")


def chay_backfill(a):
    os.makedirs(a.thu_muc, exist_ok=True)
    so_da_lay = os.path.join(a.thu_muc, "da_lay.txt")
    da_lay = set(open(so_da_lay, encoding="utf-8").read().split()) if os.path.exists(so_da_lay) else set()
    producer = tao_producer(a.kafka) if a.kafka else None
    khoa, dung = threading.Lock(), threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: dung.set())
    bat_dau = time.time()
    with open(so_da_lay, "a", encoding="utf-8") as so:
        # Ba báo chạy song song, mỗi báo vẫn nghỉ giữa 2 lần tải như bình thường
        luong = [threading.Thread(target=backfill_mot_bao, args=(n, a, producer, da_lay, so, khoa, dung))
                 for n in a.bao]
        for t in luong:
            t.start()
        try:
            while any(t.is_alive() for t in luong):
                time.sleep(0.5)
        except KeyboardInterrupt:
            print("Đang dừng, chờ ghi xong bài đang lấy...")
            dung.set()
        for t in luong:
            t.join()
    if producer:
        producer.flush()
    print(f"Backfill xong sau {(time.time() - bat_dau) / 60:.1f} phút")


def chay_phat_lai(a):
    producer = tao_producer(a.kafka)
    files = sorted(glob.glob(a.tu_file))
    gui = 0; bat_dau = time.time()
    for ten in files:
        try:
            with gzip.open(ten, "rt", encoding="utf-8") as f:
                for dong in f:
                    bai = json.loads(dong)
                    bai["thoi_diem_thu_thap"] = bay_gio()
                    producer.send(a.topic, key=bai["url"], value=bai)
                    gui += 1
                    if a.toc_do:  # giới hạn số bài mỗi giây
                        cho = gui / a.toc_do - (time.time() - bat_dau)
                        if cho > 0: time.sleep(cho)
        except (EOFError, ValueError) as e:   # file bị cắt ngang khi đang crawl: dùng phần đọc được
            print(f"{os.path.basename(ten)} bị cụt, chỉ lấy phần đọc được ({type(e).__name__})")
    producer.flush()
    t = time.time() - bat_dau
    print(f"Đã phát lại {gui} bài từ {len(files)} file trong {t:.1f} giây ({gui / max(t, 0.001):.0f} bài/giây)")


# ---------- NẠP KHO BÀI CỦA QUANG ----------

def doc_kho_quang(goc):
    """Duyệt từng bài: thư mục date=*/<bài>/ hoặc file .zip nén các thư mục đó.
    Trả về (ngày, tên bài, hàm đọc một file trong bài)."""
    for bai in sorted(glob.glob(os.path.join(goc, "date=*", "*"))):
        def doc(ten, bai=bai):
            with open(os.path.join(bai, ten), "rb") as f:
                return f.read()
        yield os.path.basename(os.path.dirname(bai))[5:], os.path.basename(bai), doc
    for tep in sorted(glob.glob(os.path.join(goc, "*.zip"))):
        with zipfile.ZipFile(tep) as z:
            for n in sorted(z.namelist()):
                if n.endswith("/manifest.json") and "date=" in n:
                    dau = n[: -len("manifest.json")]
                    yield (n.split("date=")[1].split("/")[0], dau.rstrip("/").split("/")[-1],
                           lambda ten, z=z, dau=dau: z.read(dau + ten))


def chay_quang(a):
    producer = tao_producer(a.kafka)
    gui = loi = 0
    bat_dau = time.time()
    for ngay, ten, doc in doc_kho_quang(a.tu_thu_muc):
        if not a.tu_ngay <= ngay <= a.den_ngay:
            continue
        try:
            m = json.loads(doc("manifest.json"))
            url = m["url"]
            nguon = next(n for n in NGUON if n in url.split("/")[2])
            bai = boc_bai(url, nguon, doc("page.html").decode("utf-8", "replace"))
            bai["tu_khoa"] = bai["tu_khoa"] or (m.get("article") or {}).get("tags") or None
            bai["thoi_diem_thu_thap"] = m.get("crawled_at") or bai["thoi_diem_thu_thap"]
        except (KeyError, ValueError, OSError, StopIteration, IndexError) as e:
            loi += 1; print(f"  bỏ qua {ten}: {type(e).__name__} {e}")
            continue
        producer.send(a.topic, key=url, value=bai)
        gui += 1
        if gui % 200 == 0:
            print(f"đã gửi {gui} bài")
        if a.toc_do:
            cho = gui / a.toc_do - (time.time() - bat_dau)
            if cho > 0:
                time.sleep(cho)
    producer.flush()
    t = time.time() - bat_dau
    print(f"Đã gửi {gui} bài của Quang vào Kafka trong {t:.0f} giây, bỏ qua {loi} bài")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("che_do", choices=["backfill", "rss", "phat-lai", "quang"])
    p.add_argument("--tu-thu-muc", default="/data/quang", help="quang: nơi chứa date=*/ hoặc file .zip")
    p.add_argument("--tu-ngay", default="0000", help="quang: chỉ lấy từ ngày này, ví dụ 2026-12-07")
    p.add_argument("--den-ngay", default="9999", help="quang: đến hết ngày này")
    p.add_argument("--thu-muc", default="/data/raw", help="nơi lưu file .jsonl.gz")
    p.add_argument("--toi-da", type=int, default=100, help="số bài mới tối đa mỗi báo mỗi lượt")
    p.add_argument("--nghi", type=float, default=NGHI_GIUA_2_LAN_TAI, help="backfill: giây nghỉ giữa 2 lần tải")
    p.add_argument("--bao", nargs="+", default=list(NGUON), choices=list(NGUON), help="backfill: lấy báo nào")
    p.add_argument("--lap", type=float, default=0, help="số phút nghỉ giữa các lượt; 0 = chạy một lượt")
    p.add_argument("--kafka", default=None, help="ví dụ kafka:9092; bỏ trống thì chỉ lưu file")
    p.add_argument("--topic", default="tin-tho")
    p.add_argument("--tu-file", default="/data/raw/*.jsonl.gz", help="file dùng để phát lại")
    p.add_argument("--toc-do", type=float, default=0, help="bài/giây khi phát lại; 0 = nhanh hết mức")
    a = p.parse_args()
    if a.che_do in ("phat-lai", "quang") and not a.kafka:
        p.error(f"chế độ {a.che_do} cần --kafka")
    {"backfill": chay_backfill, "rss": chay_rss, "phat-lai": chay_phat_lai, "quang": chay_quang}[a.che_do](a)
