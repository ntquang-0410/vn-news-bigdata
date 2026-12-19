# Vietnamese News Raw Crawler

Hệ thống cào **toàn bộ thông tin thô** của một bài báo Việt Nam: HTML gốc,
metadata, JSON-LD, `dataLayer`, nội dung theo từng block (đoạn văn, heading,
ảnh, bảng, embed, box tin liên quan), link, tag, tác giả, thời gian và bình luận.

Đang hỗ trợ:

| Site | Nhận diện | Nội dung chính | Ghi chú |
|---|---|---|---|
| VnExpress | `vnexpress.net` | `article.fck_detail` | Bình luận + trả lời qua API công khai |
| Tuổi Trẻ | `tuoitre.vn` | `.detail-content[data-role=content]` | Bình luận + trả lời (`child_comments`) |
| Dân trí | `dantri.com.vn` | `[data-slot=content]` | Bình luận + trả lời (`isReply=true`) |
| Khác | fallback | `article`, `[itemprop=articleBody]`... | Dùng selector tổng quát |

Đã cào thử thành công:

- <https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html>
- <https://tuoitre.vn/10-su-kien-bao-dong-ve-an-toan-ai-nam-2026-10026121413153975.htm>
- <https://dantri.com.vn/cong-nghe/meta-go-hon-15-trieu-tai-khoan-cua-thanh-thieu-nien-tai-uc-20261206223104650.htm>

---

## 0. Bắt đầu nhanh cho thành viên nhóm

```bash
git clone https://github.com/ntquang-0410/vn-news-bigdata.git
cd vn-news-bigdata
./scripts/setup_local.sh          # tạo .venv, cài dependencies, tạo .env, chạy tests

source .venv/bin/activate
cp .env.example .env              # nếu chưa có; chỉnh đường dẫn/Drive nếu cần
python3 scripts/check_readiness.py

# Cào 1 bài
python3 run.py "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html" --download-images

# Phát hiện category + cào hàng loạt
python3 crawl_categories.py tree
python3 crawl_categories.py list "https://vnexpress.net/giao-duc" --max-pages 2
python3 scripts/run_bulk_continuous.py --once --max-pages 2 --limit-articles 20
```

- Cấu hình cá nhân đặt trong `.env` (đã gitignore): đường dẫn output/staging, số worker, rclone remote.
- Mỗi thành viên tự chạy `rclone config` tạo remote Drive của mình (mặc định tên `gdrive`), hoặc dùng `DRIVE_BACKEND=folder` + `DRIVE_DIR` nếu mount Google Drive Desktop.
- **Không commit** `.env`, `state/`, dữ liệu crawl, `rclone.conf`, file `client_secret*.json`, token.

## 1. Cài đặt

```bash
git clone https://github.com/ntquang-0410/vn-news-bigdata.git
cd vn-news-bigdata
./scripts/setup_local.sh
```

Yêu cầu: Python 3.10+. `requirements.txt` gộp toàn bộ thư viện local crawler + scripts (`requests`, `httpx`, `feedparser`, `boto3`, `pyarrow`, `polars`, ...).

Hoặc cài thủ công:

```bash
python3 -m venv .venv && source .venv/bin/activate
python3 -m pip install -r requirements.txt
cp .env.example .env   # sửa đường dẫn/Drive nếu cần
```

## 2. Chạy nhanh

```bash
# Cào 1 bài, kèm bình luận (nếu site hỗ trợ)
python3 run.py "https://tuoitre.vn/10-su-kien-bao-dong-ve-an-toan-ai-nam-2026-10026121413153975.htm"

# Cào nhiều bài + tải ảnh
python3 run.py \
  "https://tuoitre.vn/10-su-kien-bao-dong-ve-an-toan-ai-nam-2026-10026121413153975.htm" \
  "https://dantri.com.vn/cong-nghe/meta-go-hon-15-trieu-tai-khoan-cua-thanh-thieu-nien-tai-uc-20261206223104650.htm" \
  --download-images

# Parse lại từ HTML đã lưu (không cần mạng)
python3 run.py --html page.html --url "https://dantri.com.vn/..." --no-comments

# Dạng module
python3 -m crawler --help
```

### Tuỳ chọn CLI

| Tuỳ chọn | Ý nghĩa |
|---|---|
| `-o, --out` | Thư mục đầu ra (mặc định `output`) |
| `--no-comments` | Không gọi API bình luận |
| `--download-images` | Tải ảnh chính trong bài + ảnh đại diện |
| `--max-comment-pages` | Giới hạn số trang bình luận (mặc định 100) |
| `--timeout` | Timeout mỗi request, giây (mặc định 30) |
| `--delay` | Nghỉ giữa các request, giây (mặc định 0.8) |
| `--retries` | Số lần retry khi lỗi mạng/5xx (mặc định 3) |
| `--proxy` | Proxy `http://host:port` |
| `--quiet` | Chỉ in JSON manifest cuối cùng |
| `--html` | Parse từ file HTML thay vì tải mạng |
| `--url` | URL tương ứng khi dùng `--html` |

## 3. Category & cào hàng loạt

### Cơ chế từng site

| Site | Menu / cây category | Phân trang | Ghi chú |
|---|---|---|---|
| VnExpress | `nav.main-nav` + `nav.nav-folder` ở trang category | `/<category>-p2`, `-p3`... | Tối đa khoảng 20 trang/category |
| Tuổi Trẻ | `nav.header__nav` + `ul.sub-category` (kèm `data-zoneid`) | `/timeline/<zone>/trang-2.htm` | Zone lấy từ breadcrumb hoặc bài đầu tiên |
| Dân trí | `ol.menu-wrap-v3` + `ol.submenu` | `/<category>/trang-2.htm` | Đi đến khi gặp 404 |

### 3.1. Xem toàn bộ cây category

```bash
python3 crawl_categories.py tree
# Đọc 3 trang chủ, lấy category cấp 1 + category con
# Ghi: output/categories.json
```

Kết quả quét thử: VnExpress 17 category cấp 1 / 112 URL, Tuổi Trẻ 19 / 88,
Dân trí 15 / 102.

### 3.2. Liệt kê toàn bộ URL bài viết trong một category

```bash
# VnExpress: đi đến hết (khoảng 20 trang)
python3 crawl_categories.py --delay 1.2 list \
  "https://vnexpress.net/giao-duc" --all \
  -o output/categories/vnexpress_giao_duc/articles.json

# Tuổi Trẻ: giới hạn 20 trang để tránh quét quá sâu
python3 crawl_categories.py list \
  "https://tuoitre.vn/cong-nghe.htm" --max-pages 20 \
  -o output/categories/tuoitre_cong_nghe/articles.json

# Dân trí: đi đến hết (khoảng 30 trang)
python3 crawl_categories.py list \
  "https://dantri.com.vn/cong-nghe.htm" --all \
  -o output/categories/dantri_cong_nghe/articles.json
```

Kết quả quét thử:

| Category | URL bài | Trang | Dừng vì |
|---|---:|---:|---|
| VnExpress – Giáo dục | 621 | 20 | 429 ở trang 21 (đã hết trang) |
| Tuổi Trẻ – Công nghệ | 397 | 20 | `max_pages` |
| Dân trí – Công nghệ | 902 | 30 | 404 ở trang 31 (hết bài) |

File kết quả có dạng:

```jsonc
{
  "site": "dantri",
  "category": { "name": "Công nghệ", "url": "...", "zone_id": null, "subcategories": [] },
  "articles": [
    { "url": "https://dantri.com.vn/cong-nghe/...-20261214003702796.htm",
      "article_id": "20261214003702796", "title": "..." }
  ],
  "count": 902,
  "pages_fetched": 30,
  "page_urls": ["..."],
  "stop_reason": "end_of_pages",
  "exhausted": true
}
```

### 3.3. Cào hàng loạt sau khi có danh sách URL

```bash
# Cào 20 bài đầu của category, kèm bình luận + ảnh
python3 crawl_categories.py crawl \
  "https://dantri.com.vn/cong-nghe.htm" \
  --max-pages 3 --limit-articles 20 \
  --download-images

# Bỏ qua bài đã cào trước đó
python3 crawl_categories.py crawl \
  "https://vnexpress.net/giao-duc" --max-pages 2 --skip-existing
```

Output:

```
output/
├── categories/<site>_<category>/
│   ├── articles.json        # toàn bộ URL đã phát hiện
│   └── bulk_manifest.json   # tổng hợp bài đã cào/lỗi
└── <article_id>_<slug>/     # output chi tiết từng bài như cũ
```

### 3.4. Lưu ý khi quét hàng loạt

- `--all` đi đến hết nhưng có chặn an toàn **500 trang**.
- VnExpress dễ trả `429` nếu quét nhanh; dùng `--delay 1.2` hoặc cao hơn.
- Tuổi Trẻ `/timeline` lùi được nhiều năm, `--all` có thể rất lâu; nên dùng
  `--max-pages` trước rồi tăng dần.
- URL được lọc theo đúng host và mẫu ID bài viết, tự bỏ trùng và bỏ link
  category/tag.

## 4. Kết quả đầu ra

Mỗi bài báo tạo một thư mục:

```
output/
├── categories.json                 # Cây category của 3 site
├── categories/                     # Kết quả quét category
│   ├── vnexpress_giao-duc/
│   │   ├── articles.json           # Toàn bộ URL bài viết
│   │   └── bulk_manifest.json      # Nếu đã cào hàng loạt
│   ├── tuoitre_cong-nghe/
│   └── dantri_cong-nghe/
├── 5155533_thay-co-boi-roi-chay-theo-minh-chung-kpi/
├── 10026121413153975_10-su-kien-bao-dong-ve-an-toan-ai-nam-2026/
└── 20261206223104650_meta-go-hon-1-5-trieu-tai-khoan-cua-thanh-thieu-nien-tai-uc/
    ├── page.html        # HTML gốc nguyên bản
    ├── article.json     # Bản tổng hợp đầy đủ
    ├── metadata.json    # Meta tags, OG, Twitter Card, JSON-LD, dataLayer, JS vars
    ├── blocks.json      # Nội dung tách theo block, đúng thứ tự
    ├── article.md       # Bản Markdown dễ đọc
    ├── article.txt      # Title + sapo + toàn bộ text
    ├── links.json       # Link trong bài + link toàn trang
    ├── images.json      # src, original_src, srcset, caption, credit, kích thước
    ├── comments.json    # Bình luận (nếu có) + metadata phân trang/trạng thái
    ├── manifest.json    # Tóm tắt lần cào, cấu hình, danh sách file
    └── images/          # Chỉ khi dùng --download-images
        ├── 000_....jpg
        ├── 001_....webp
        └── index.json
```

Thống kê 3 bài đã cào:

| Bài | Đoạn | Heading | Ảnh | Bảng | Box tin liên quan | Từ |
|---|---:|---:|---:|---:|---:|---:|
| VnExpress – KPI giáo viên | 25 | 0 | 1 | 1 | 0 | 1.320 |
| Tuổi Trẻ – An toàn AI 2026 | 27 | 10 | 3 | 0 | 3 | 1.588 |
| Dân trí – Meta và trẻ vị thành niên | 19 | 2 | 2 | 0 | 0 | 789 |

### Cấu trúc `article.json`

```jsonc
{
  "crawl": { "version": "1.0.0", "crawled_at": "...", "elapsed_ms": 3547, "options": {} },
  "source": {
    "site": "tuoitre.vn",
    "site_name": "tuoitre",              // vnexpress | tuoitre | dantri | generic
    "url": "...", "canonical": "...", "article_id": "10026121413153975",
    "final_url": "...", "fetched_at": "...", "language": "vi"
  },
  "http": { "status_code": 200, "headers": {}, "bytes": 515917, "sha256": "...", "elapsed_ms": 691 },
  "meta": {
    "tags": [ { "attribute": "name|property", "key": "...", "content": "..." } ],
    "lookup": { "keywords": "...", "og:image": "..." },
    "open_graph": {}, "twitter": {}
  },
  "json_ld": [ /* toàn bộ JSON-LD đã parse */ ],
  "news_article": { /* node NewsArticle trong @graph */ },
  "datalayer": { "values": { "articleId": "...", "articleTags": "..." }, "pushes": [] },
  "js_vars": { "article_id": "...", "site_id": "..." },
  "article": {
    "found": true,
    "title": "...",
    "sapo": "...",
    "location_stamp": "TP HCM",            // nếu có
    "authors": ["TẤN NGHI"],
    "author_links": ["https://tuoitre.vn/tac-gia/tan-nghi-53798.htm"],
    "publisher": "TUOI TRE ONLINE",
    "published_at": { "raw": "...", "iso": "...", "epoch": 0, "timezone": "..." },
    "modified_at": {},
    "visible_date": {},
    "section": [ { "text": "Công nghệ", "href": "..." } ],
    "topics": ["Công nghệ"],
    "tags": ["AI", "Elon Musk", "Anthropic", "tấn công mạng"],
    "stats": {
      "chars": 7402, "words": 1588, "paragraphs": 27, "headings": 10,
      "images": 3, "tables": 0, "embeds": 0, "related_boxes": 3
    },
    "blocks": [
      { "type": "title", "level": 1, "text": "...", "html": "..." },
      { "type": "sapo", "text": "...", "html": "...", "links": [] },
      { "type": "paragraph", "text": "...", "html": "...", "links": [] },
      { "type": "heading", "level": 2, "text": "...", "html": "..." },
      {
        "type": "image", "src": "...", "original_src": "...", "srcset": "...",
        "caption": "...", "credit": "REUTERS", "width": "1920", "height": "1304"
      },
      { "type": "table", "rows": [["", "Điểm số", "..."]], "html": "..." },
      { "type": "list", "ordered": false, "items": [] },
      { "type": "quote", "text": "..." },
      { "type": "embed", "embed_url": "...", "html": "..." },
      {
        "type": "related",
        "items": [ { "title": "Tin A", "href": "...", "image": "...", "date": "..." } ]
      },
      { "type": "source", "text": "Theo www.reuters.com", "links": [] }
    ],
    "text": "...", "markdown": "...",
    "images": [], "tables": [], "embeds": [], "related_boxes": [],
    "source_note": { "text": "Theo www.reuters.com", "links": [] },
    "image_urls": [ /* toàn bộ biến thể ảnh, kể cả JSON-LD/OG */ ],
    "primary_image_urls": [ /* ảnh chính dùng khi tải về */ ],
    "links": [ { "text": "...", "href": "..." } ],
    "page_links": [ ... ]
  },
  "comments_config": { "type": "comment", "article_id": "...", "site_id": null },
  "comments_summary": {
    "site": "tuoitre", "available": true, "error": null,
    "total": 0, "totalitem": 0, "reply_total": 0, "reply_fetched": 0,
    "fetched": 0, "comment_count_hint": 0
  }
}
```

### Các loại block được nhận diện

`title`, `sapo`, `paragraph`, `heading`, `image`, `table`, `list`, `quote`,
`embed` (iframe/video), `related` (box tin liên quan), `source` (ghi nguồn),
`caption`, `html` (khối HTML chưa phân loại).

Mỗi block giữ cả `text` đã chuẩn hoá và `html` gốc để không mất định dạng
(in đậm, in nghiêng, link...).

### Bình luận

| Site | Endpoint | Phân trang | Trả lời |
|---|---|---|---|
| VnExpress | `usi-saas.vnexpress.net/index/get` | `offset` + `limit` | Chỉ có `replys.total` |
| Tuổi Trẻ | `id.tuoitre.vn/api/getlist-comment.api` | `pageindex` + `pagesize` | `child_comments` |
| Dân trí | `webapi.dantri.com.vn/listcomment` | `offset` + `limit` | `isReply=true` |

`comments.json` chứa cả payload gốc và bản chuẩn hoá:

```jsonc
{
  "site": "dantri",
  "available": true,
  "error": null,
  "total": 3,
  "totalitem": 5,
  "reply_total": 2,
  "reply_fetched": 2,
  "fetched": 3,
  "pages": [ { "offset": 0, "limit": 50, "returned": 3, "count": 3 } ],
  "items": [ /* payload gốc từ API */ ],
  "normalized": [
    {
      "id": "5452518891927575432",
      "parent_id": null,
      "author": "Nguyên Bia Bà",
      "avatar": "...",
      "content": "...",
      "created_at": "2026-12-14T11:39:52.743",
      "likes": 1,
      "reply_count": 2,
      "replies": [
        { "id": "...", "parent_id": "...", "author": "...", "content": "..." }
      ]
    }
  ]
}
```

## 5. Kiến trúc

Repo được tổ chức theo 5 lớp của kiến trúc đích:

```text
layer1_ingestion/       # Crawler & Packer 4 mode + Kafka 4.4.0 local
├── crawler/            # package implementation (main/storage/compact/packer/adls...)
└── kafka/              # docker-compose Kafka KRaft + Kafka UI
layer2_storage/spark/   # (đang xây dựng) Spark 4.2.1 + Delta trên ADLS Gen2
layer3_metadata/        # (đang xây dựng) _delta_log + Synapse SQL Catalog
layer4_api/             # (đang xây dựng) Synapse Serverless SQL + Qdrant Cloud
layer5_consumption/     # (đang xây dựng) Power BI, Synapse Studio, Streamlit RAG
scripts/                # legacy: collector USB/Drive + sync + vận hành dịch vụ
crawler/                # shim tương thích trỏ về layer1_ingestion/crawler
```

Cây code crawler chi tiết:

```
run.py                  # entry point cào bài lẻ
crawl_categories.py     # entry point tree/list/crawl theo category
layer1_ingestion/crawler/
├── cli.py              # argparse, in tóm tắt, xử lý nhiều URL
├── category_cli.py     # CLI tree / list / crawl hàng loạt
├── categories.py       # cây category, phân trang, phát hiện URL bài
├── fetcher.py          # requests.Session + retry + lưu thông tin HTTP
├── sites.py            # cấu hình selector/rule cho từng site
├── extractor.py        # bóc meta, JSON-LD, dataLayer, block nội dung
├── comments.py         # API bình luận VnExpress / Tuổi Trẻ / Dân trí
├── storage.py          # SQLite seen_urls + Kafka producer + legacy S3
├── compact.py          # JSON compact (~20KB) + global_article_id
├── packer.py           # Packer archive USB -> Parquet 1.000 bài/file
├── adls_storage.py     # Azure ADLS Gen2 / local mirror / S3 legacy
├── pipeline.py         # ghép các bước, tạo manifest
└── utils.py            # clean text, slug, sha256, parse datetime
```

Luồng chạy:

1. `Fetcher.get(url)` tải HTML (UA trình duyệt, retry 5xx/429, delay lịch sự).
2. `get_site_config(url)` chọn adapter theo host.
3. `extract_page(html, url)`:
   - đọc toàn bộ `<meta>` (name/property/http-equiv/itemprop);
   - parse mọi `<script type="application/ld+json">`;
   - gom `dataLayer.push({...})` và các biến JS (giải mã `\uXXXX`);
   - tìm vùng nội dung theo adapter, duyệt cây và sinh block theo thứ tự;
   - trích bảng thành ma trận, ảnh kèm caption/credit, box tin liên quan, nguồn;
   - fallback JSON-LD cho title/sapo/tác giả/breadcrumb/ngày nếu thiếu.
4. `fetch_comments(site_name=...)` gọi API tương ứng, phân trang và lấy cả trả lời.
5. Ghi artifact + `manifest.json`.

Với category (crawl hàng loạt):

1. `build_category_tree(home_url)` đọc menu trang chủ + trang category con.
2. `discover_articles(category_url)` lần lượt tải các trang theo đúng kiểu phân
   trang của site, lọc URL theo mẫu ID bài viết và khử trùng.
3. `crawl_categories.py crawl` gọi lại pipeline bài lẻ cho từng URL, ghi
   `articles.json` + `bulk_manifest.json`.

## 6. Giới hạn đã biết

- **Bình luận**: cả 3 site đều lấy được bình luận gốc. VnExpress và Dân trí
  phân trang qua API; Tuổi Trẻ trả `child_comments` lồng trong từng bình luận.
  Nếu bài không có bình luận, `comments.json` vẫn có `available: true`,
  `fetched: 0`.
- **Bình luận trả lời (reply)**:
  - Tuổi Trẻ: lấy từ `child_comments` (thường đã đầy đủ);
  - Dân trí: gọi lại `/listcomment?...&isReply=true` cho từng bình luận gốc;
  - VnExpress: API chỉ trả bình luận gốc, metadata `replys.total` vẫn được giữ
    nhưng nội dung reply không công khai qua endpoint này.
- **Nội dung lazy-load**: các box "Tin liên quan/Cùng chuyên mục" nạp bằng JS
  sau khi tải trang có thể không có trong HTML tĩnh. Box tin liên quan chèn
  trực tiếp trong bài (Tuổi Trẻ) vẫn được lấy đầy đủ.
- **Bài premium/paywall**: chỉ lấy phần HTML mà server trả về cho khách.
- **Ảnh**: `src` là bản hiển thị, `original_src` là bản gốc khi có. Khi tải về,
  crawler chỉ tải ảnh chính (`primary_image_urls`) để tránh trùng biến thể;
  CDN có thể đổi định dạng (WebP/AVIF), crawler đổi đuôi theo `Content-Type`.

## 7. Lưu ý sử dụng

Công cụ phục vụ học tập/nghiên cứu và trích xuất dữ liệu cá nhân. Hãy:
- giữ `--delay` hợp lý, không tăng số luồng ồ ạt;
- tôn trọng `robots.txt`, điều khoản sử dụng và bản quyền nội dung của từng báo;
- không tái xuất bản nguyên văn nội dung bài báo.

## 8. Thêm site mới

Chỉ cần thêm một `SiteConfig` trong `layer1_ingestion/crawler/sites.py`:

```python
NEWSITE = SiteConfig(
    name="newsite",
    hosts=("newsite.vn",),
    content=(".article-body", "article"),
    title=("h1.article-title", "h1"),
    sapo=(".article-sapo",),
    authors=("a[rel='author']",),
    breadcrumb=(".breadcrumb a",),
    published=("time[datetime]",),
    image_attrs=("data-src", "data-original", "src"),
    tags_mode="meta",          # hoặc "vnexpress"/"dantri"
    comments_mode="none",
)
SITES = (VNEXPRESS, TUOITRE, DANTRI, NEWSITE)
```

Nếu site có cấu trúc đặc biệt (box tin liên quan, nguồn, heading `<p><strong>`),
dùng các field `related_box`, `source_note`, `promote_bold_p`, `skip`.
Phần `pipeline.py` và `storage.py` không cần sửa.

## 9. Test

```bash
python3 -m unittest discover -s tests -v
```

21 test offline cho VnExpress, Tuổi Trẻ, Dân trí, bình luận, category và generic fallback.

## 10. Lakehouse Layer 1 — Crawler & Packer (4 mode) + Kafka Local

Container Lớp 1 nằm trong [`layer1_ingestion/README.md`](layer1_ingestion/README.md)
với 4 mode `single`, `rss`, `backfill` (Packer archive USB → Parquet 1.000 bài/file),
`replay`; gửi JSON compact ~20KB gzip vào Kafka local và upload Parquet lên
Azure ADLS Gen2 `bronze/backfill/` (hoặc local mirror khi chưa cấu hình Azure).

Các file chính: `layer1_ingestion/crawler/main.py`, `compact.py`, `packer.py`,
`adls_storage.py`, `storage.py`, `scraper.py`, `Dockerfile`, `requirements.txt`;
Kafka local: `layer1_ingestion/kafka/docker-compose.yml`.

## 11. Bố cục output, Drive & crawl liên tục

Xem [`scripts/README.md`](scripts/README.md):

```bash
python3 scripts/check_readiness.py                 # kiểm tra tổng thể
python3 scripts/sync_to_drive.py --organize-only   # bố cục -> drive_export/
python3 scripts/sync_to_drive.py --backend rclone  # upload Drive sau khi cấu hình rclone
python3 scripts/run_bulk_continuous.py --sync-drive --cycle-sleep 1800
```


### Cấu hình đường dẫn, lưu tạm & Drive

Sao chép `.env.example` thành `.env` rồi chỉnh các biến cần thiết:

- Mặc định portable: `./data/output/` (output crawl), `./.drive_staging/` (staging SSD), `./state/crawled_articles.db` (SQLite chống cào lại).
- Có thể trỏ ra ổ ngoài/NAS bằng `LAKEHOUSE_DATA_DIR=/duong/dan/du_lieu` (khi đó output là `$LAKEHOUSE_DATA_DIR/output`).
- Muốn đẩy Drive: cấu hình `rclone config` remote tên `gdrive` (hoặc `DRIVE_RCLONE_REMOTE=<remote>`), sau đó chạy `python3 scripts/sync_to_drive.py --checksums`. Upload thành công sẽ tự xoá bài khỏi ổ tạm; catalog tích luỹ giữ trong `.drive_staging/catalog/`.
- Quản lý service nền: `./scripts/start_services.sh`, `./scripts/status_services.sh`, `./scripts/stop_services.sh`. Chi tiết xem `scripts/README.md`.
