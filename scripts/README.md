# Scripts: bố cục output, đồng bộ Drive, kiểm tra & crawl liên tục

## File

| File | Vai trò |
|---|---|
| `sync_to_drive.py` | Bố cục toàn bộ output vào `drive_export/` + upload Drive (rclone hoặc thư mục mount) |
| `check_readiness.py` | Kiểm tra tổng thể độ sẵn sàng crawl hàng loạt / container / Drive |
| `run_bulk_continuous.py` | Chạy crawl hàng loạt liên tục theo category, có lock + state + sync Drive |
| `drive_common.py` | Phát hiện backend Drive dùng chung |

## 1. Bố cục output

```bash
python3 scripts/sync_to_drive.py --organize-only --checksums
```

Kết quả nằm trong `drive_export/`:

```
drive_export/
├── README.md
├── articles/
│   ├── source=<vnexpress|tuoitre|dantri>/category=<category_slug>/date=<YYYY-MM-DD>/<article_id>_<slug>/
│   │   └── page.html, article.json, article.md, images/, ...
│   └── source=<source>/date=<YYYY-MM-DD>/...   # bài cũ chưa gán category (legacy)
├── categories/
│   └── <source>/<category_slug>/articles.json, bulk_manifest.json
├── catalog/
│   ├── articles_index.json
│   ├── categories_index.json
│   ├── categories.json
│   ├── export_manifest.json
│   └── checksums.sha256
└── lakehouse/                      # nếu có /workspace/backfill_cache, state
    ├── backfill_cache/source=.../batch_*.parquet
    └── state/seen_urls.db
```

## 2. Cấu hình Drive

### Cách A: rclone (khuyến nghị)

```bash
# Cài rclone (nếu chưa có)
curl https://rclone.org/install.sh | sudo bash

# Tạo remote Google Drive tên "gdrive" (OAuth mở trình duyệt)
rclone config
# hoặc: rclone config create gdrive drive

rclone listremotes      # phải thấy gdrive:
rclone lsd gdrive:      # kiểm tra truy cập
```

Upload:

```bash
python3 scripts/sync_to_drive.py \
  --backend rclone --rclone-remote gdrive \
  --remote-path VietnamNewsLakehouse/output --checksums

# Xem trước (không upload)
python3 scripts/sync_to_drive.py --backend rclone --dry-run
```

### Cách B: Google Drive Desktop / thư mục đã mount

```bash
python3 scripts/sync_to_drive.py \
  --backend folder \
  --drive-dir "/home/<user>/Google Drive/My Drive" \
  --remote-path VietnamNewsLakehouse/output
```

Hoặc set biến môi trường:

```bash
export DRIVE_BACKEND=rclone          # hoặc folder
export DRIVE_RCLONE_REMOTE=gdrive
export DRIVE_REMOTE_PATH=VietnamNewsLakehouse/output
export DRIVE_DIR="/path/to/Google Drive/My Drive"
```

Sau khi cấu hình, `--backend auto` tự chọn rclone nếu có remote, không thì thư mục mount.

## 3. Kiểm tra độ sẵn sàng

```bash
python3 scripts/check_readiness.py
# Báo cáo JSON: output/readiness_report.json
```

Kiểm tra: Python/thư viện, file nguồn, unit tests, dung lượng/ quyền ghi,
3 trang chủ, RSS mẫu, sitemap, inventory category, Docker, Kafka, RustFS, Drive.

### Gán category cho bài báo (cào lần đầu)

- Khi crawler cào thành công một bài trong category X, manifest + `article.json` lưu
  `category: {source, name, slug, url}` và SQLite `crawled_articles` lưu
  `category_slug/category_name/category_url`.
- Nếu bài đó xuất hiện lại ở category khác, `--skip-existing` thấy `article_id` đã có
  trong SQLite state/local manifest nên **bỏ qua, không cào lại**.
- SQLite giữ category **đầu tiên** (không ghi đè nếu bài được mark lại).
- Khi sync Drive, bài có category được xếp vào
  `articles/source=<source>/category=<slug>/date=<date>/<article_dir>/`;
  bài cũ chưa có category giữ layout cũ `articles/source=/date=/`.

## 4. Crawl hàng loạt liên tục

```bash
# Chạy thử 1 vòng, giới hạn nhỏ
python3 scripts/run_bulk_continuous.py --dry-run --max-categories 5
python3 scripts/run_bulk_continuous.py --once --max-pages 2 --limit-articles 20 \
  --download-images

# Chạy nền liên tục, tự sync Drive sau mỗi category
nohup python3 scripts/run_bulk_continuous.py \
  --cycle-sleep 1800 --max-pages 20 --download-images --sync-drive \
  > /tmp/bulk_continuous.out 2>&1 &
```

- Lock chống chạy trùng: `output/.bulk_continuous.lock`.
- Dừng an toàn: `touch output/.stop_bulk` hoặc Ctrl+C.
- State để resume: `output/bulk_continuous_state.json`.
- Log: `output/logs/bulk_continuous.log`.
- `crawl_categories.py crawl --skip-existing` tự bỏ qua bài đã cào.

## 5. Trạng thái kiểm tra gần nhất (2026-12-15)

| Hạng mục | Trạng thái |
|---|---|
| Crawl local hàng loạt (3 báo, RSS/category, HTML/JSON, tests) | **READY** |
| Lakehouse container (Docker/Kafka/RustFS) | **NOT READY** từ môi trường host hiện tại |
| Upload Google Drive | **READY** — remote `gdrive` đã xác thực, output đã đẩy lên `gdrive:VietnamNewsLakehouse/output` |

Chi tiết xem `output/readiness_report.json`.

## 6. Cấu hình đường dẫn & dịch vụ nền

Mọi cấu hình cá nhân đặt trong `.env` ở root repo (xem `.env.example`):

```bash
cp .env.example .env
# sửa LAKEHOUSE_DATA_DIR / CRAWL_OUTPUT_DIR / DRIVE_STAGING_DIR nếu muốn
```

Mặc định nếu không set env:

```
<repo>/data/output/            # output crawl (bài lẻ, category, logs)
<repo>/.drive_staging/         # staging SSD trước khi upload Drive
<repo>/state/crawled_articles.db
```

Nếu muốn lưu tạm ra ổ ngoài:

```bash
# trong .env
LAKEHOUSE_DATA_DIR=/run/media/<user>/<ten_o>/big_data_processing/data
```

### Quản lý service nền

```bash
./scripts/start_services.sh     # crawler continuous + sync loop độc lập (mặc định 120s/lần)
./scripts/status_services.sh    # PID, state, stop flags, dung lượng, log
./scripts/stop_services.sh      # dừng an toàn cả crawler + sync loop
```

Có thể override khi start:

```bash
CRAWL_WORKERS=4 CRAWL_RPS=1.0 DRIVE_SYNC_INTERVAL=120 MAX_PAGES=20 CYCLE_SLEEP=1800 \
  ./scripts/start_services.sh
```

Hoặc chạy riêng vòng sync Drive:

```bash
python3 scripts/run_drive_sync_loop.py --interval 300 --checksums
```

- Cờ dừng crawler: `<out>/.stop_bulk`.
- Cờ dừng sync loop: `<out>/.stop_drive_sync`.
- `start_services.sh` / `stop_services.sh` / `status_services.sh` tự đọc `.env`.

### Đồng bộ Google Drive cho từng thành viên

Mỗi thành viên dùng tài khoản Drive riêng:

```bash
rclone config          # tạo remote tên "gdrive" (Google Drive OAuth)
rclone lsd gdrive:     # kiểm tra truy cập

python3 scripts/sync_to_drive.py --backend rclone --checksums
# hoặc không cần rclone nếu mount Google Drive Desktop:
# DRIVE_BACKEND=folder DRIVE_DIR="/duong/dan/Google Drive/My Drive" python3 scripts/sync_to_drive.py
```

Không commit `rclone.conf`, `.env`, `client_secret*.json` hay token lên Git.

## 7. Crawl đa luồng

`crawl_categories.py crawl` và `run_bulk_continuous.py` hỗ trợ:

- `--workers N`: số bài crawl đồng thời (mặc định 4, env `CRAWL_WORKERS`).
- `--rps R`: giới hạn request/giây **trên mỗi domain** (mặc định 1.0, env `CRAWL_RPS`).
  `Fetcher` thread-safe (Session riêng mỗi thread) + cooldown domain khi gặp 429.
- `--retries N`: số lần retry khi 429/5xx/lỗi mạng (mặc định 3, exponential backoff + Retry-After).

```bash
python3 crawl_categories.py crawl "https://vnexpress.net/thoi-su" \
  --max-pages 1 --limit-articles 20 --workers 4 --rps 1.0 --download-images

CRAWL_WORKERS=8 CRAWL_RPS=1.5 ./scripts/start_services.sh
```

Tăng RPS >= 2.0 dễ bị VnExpress trả 429 và chậm hơn do phải chờ cooldown. Với 4 worker,
RPS 1.0 tốc độ đo được khoảng 1.100–1.600 bài/giờ (tuỳ nguồn/category).

## 8. Lưu tạm + tự xoá sau khi lên Drive

Output local chỉ là vùng đệm tạm:

1. Crawler ghi bài vào `<out>/`.
2. `sync_to_drive.py` bố cục bài chưa sync sang `<staging>/`, upload Drive.
3. Upload thành công (`rc=0`) → tự xoá bài khỏi staging và `<out>/<article_id>_<slug>/`.
4. `catalog/articles_index.json` là catalog tích luỹ (giữ lịch sử mọi bài đã upload).
5. `state/crawled_articles.db` (đổi bằng env `CRAWL_STATE_DB`) lưu `article_id` đã cào
   để `--skip-existing` không cào lại bài đã xoá khỏi ổ tạm.

Tắt tự xoá khi cần giữ local:

```bash
python3 scripts/sync_to_drive.py --keep-local --checksums
```

Kiểm tra nhanh:

```bash
python3 - <<'PY'
import json
from crawler.paths import DEFAULT_STAGING_DIR, DEFAULT_OUTPUT_DIR, DEFAULT_STATE_DB
from pathlib import Path
print("output:", DEFAULT_OUTPUT_DIR)
print("staging:", DEFAULT_STAGING_DIR)
print("state:", DEFAULT_STATE_DB)
p = Path(DEFAULT_STAGING_DIR) / "catalog" / "articles_index.json"
print("catalog:", json.loads(p.read_text())["count"] if p.exists() else 0)
PY
```

### Chu kỳ dọn ổ tạm

- Mỗi lần sync chỉ stage tối đa **`SYNC_MAX_ARTICLES`** bài (mặc định **500**), cũ nhất trước.
- Upload xong batch đó (`rc=0`) mới chạy prune: xoá bài khỏi staging + `output/`, giải phóng chỗ.
- Vòng sync chạy mỗi **120 giây**; nếu batch trước chưa xong thì vòng sau bỏ qua (lock), không chồng chéo.
- Các thư mục gốc `output/categories/`, `output/logs/`, `.drive_staging/catalog/`, `state/` **không bị xoá** — chỉ các thư mục bài báo đã upload thành công bị dọn.
- Muốn đổi kích thước batch: thêm vào `.env`:

```bash
SYNC_MAX_ARTICLES=500   # nhỏ hơn => dọn thường xuyên hơn, batch upload ngắn hơn
```

### Backpressure: tự pause crawler chờ upload

Crawler kiểm tra trước mỗi category và trước mỗi bài viết. Khi **số thư mục bài
chờ upload trong `output/`** hoặc **dung lượng trống của ổ chứa output** chạm
ngưỡng, crawler tạm dừng; vòng sync Drive vẫn tiếp tục upload + prune. Crawler
tự chạy tiếp khi **cả hai** đã về ngưỡng an toàn (hysteresis tránh bật/tắt liên tục):

```bash
CRAWL_BACKPRESSURE_ENABLED=1        # 0 = tắt hoàn toàn
CRAWL_PAUSE_PENDING_ARTICLES=10000  # pause khi >= 10.000 bài chờ trong output (0 = tắt)
CRAWL_RESUME_PENDING_ARTICLES=1000  # chỉ chạy tiếp khi <= 1.000 bài
CRAWL_PAUSE_FREE_GB=8               # pause khi ổ còn <= 8GB trống (0 = tắt)
CRAWL_RESUME_FREE_GB=20             # chỉ chạy tiếp khi ổ còn >= 20GB trống
CRAWL_BACKPRESSURE_POLL_SECONDS=15  # thời gian kiểm tra lại khi đang pause
```

- Khi đang pause, stop file `.stop_bulk` / Ctrl+C vẫn dừng được trong ~0,5 giây.
- Trạng thái hiện tại ghi tại `<out>/.backpressure_state.json` và hiển thị trong
  `./scripts/status_services.sh` (`PAUSED`, số bài chờ, dung lượng trống, lý do).
- Nếu không đọc được dung lượng thư mục output (Ổ ngoài mất kết nối/read-only),
  crawler cũng tự pause thay vì ghi lỗi liên tục.
- Log chuyển trạng thái có tiền tố `[BACKPRESSURE]` trong `logs/bulk_continuous.log`.
