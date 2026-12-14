<<<<<<< HEAD
# VnExpress Raw Crawler

Hệ thống cào **toàn bộ thông tin thô** của một bài báo VnExpress: HTML gốc, metadata,
JSON-LD, biến `dataLayer`, nội dung theo từng block (đoạn văn, ảnh, bảng, embed),
link, tag, tác giả, thời gian và bình luận.

Chạy thử với bài:
<https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html>

---

## 1. Cài đặt

```bash
cd /home/ntquang0410/VSCode/news_crawler_testing
python3 -m pip install -r requirements.txt
```

Yêu cầu: Python 3.10+ (`requests`, `beautifulsoup4`, `lxml`).

## 2. Chạy nhanh

```bash
# Cào bài báo, kèm bình luận
python3 run.py "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html"

# Cào + tải ảnh về máy
python3 run.py "https://vnexpress.net/thay-co-boi-roi-chay-theo-minh-chung-kpi-5155533.html" \
  --download-images

# Nhiều bài cùng lúc
python3 run.py "https://vnexpress.net/bai-1-5155533.html" "https://vnexpress.net/bai-2-5155534.html"

# Parse lại từ HTML đã lưu (không cần mạng)
python3 run.py --html page.html --url "https://vnexpress.net/..." --no-comments
```

Cũng có thể chạy dạng module:

```bash
python3 -m crawler "https://vnexpress.net/..."
python3 -m crawler --help
```

### Tuỳ chọn CLI

| Tuỳ chọn | Ý nghĩa |
|---|---|
| `-o, --out` | Thư mục đầu ra (mặc định `output`) |
| `--no-comments` | Không gọi API bình luận |
| `--download-images` | Tải ảnh trong bài + ảnh đại diện |
| `--max-comment-pages` | Giới hạn số trang bình luận (mặc định 100) |
| `--timeout` | Timeout mỗi request, giây (mặc định 30) |
| `--delay` | Nghỉ giữa các request, giây (mặc định 0.8) |
| `--retries` | Số lần retry khi lỗi mạng/5xx (mặc định 3) |
| `--proxy` | Proxy `http://host:port` |
| `--quiet` | Chỉ in JSON manifest cuối cùng |
| `--html` | Parse từ file HTML thay vì tải mạng |
| `--url` | URL tương ứng khi dùng `--html` |

## 3. Kết quả đầu ra

Mỗi bài báo tạo một thư mục:

```
output/5155533_thay-co-boi-roi-chay-theo-minh-chung-kpi/
├── page.html        # HTML gốc nguyên bản (291 KB)
├── article.json     # Bản tổng hợp đầy đủ (metadata + nội dung + block + tóm tắt bình luận)
├── metadata.json    # Meta tags, Open Graph, Twitter Card, JSON-LD, dataLayer, JS vars
├── blocks.json      # Nội dung tách theo block, đúng thứ tự xuất hiện
├── article.md       # Bản Markdown dễ đọc
├── article.txt      # Title + sapo + toàn bộ text
├── links.json       # Link trong bài + link toàn trang
├── images.json      # Thông tin ảnh: src, srcset, caption, credit, kích thước
├── comments.json    # Toàn bộ bình luận gốc + metadata phân trang
├── manifest.json    # Tóm tắt lần cào, cấu hình, danh sách file
└── images/          # Chỉ khi dùng --download-images
    ├── 000_....webp
    ├── 001_....png
    └── index.json
```

### Cấu trúc `article.json`

```jsonc
{
  "crawl": { "version": "1.0.0", "crawled_at": "...", "elapsed_ms": 4221, "options": {} },
  "source": {
    "site": "vnexpress.net",
    "url": "...", "canonical": "...", "article_id": "5155533",
    "final_url": "...", "fetched_at": "...", "language": "vi"
  },
  "http": { "status_code": 200, "headers": {}, "bytes": 291338, "sha256": "...", "elapsed_ms": 691 },
  "meta": {
    "tags": [ { "attribute": "name|property", "key": "...", "content": "..." } ],
    "lookup": { "pubdate": "...", "tt_article_id": "5155533", "og:image": "..." },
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
    "location_stamp": "TP HCM",
    "authors": ["..."],
    "published_at": { "raw": "...", "iso": "...", "epoch": 0, "timezone": "..." },
    "modified_at": {},
    "visible_date": {},
    "section": [ { "text": "Giáo dục", "href": "..." } ],
    "tags": ["KPI", "TP HCM", "..."],
    "topics": ["Áp lực KPI của công chức, viên chức", "Giáo dục", "Tin tức"],
    "image_urls": ["..."],
    "stats": { "chars": 0, "words": 0, "paragraphs": 25, "images": 1, "tables": 1, "embeds": 0 },
    "blocks": [
      { "type": "title", "level": 1, "text": "...", "html": "..." },
      { "type": "sapo", "text": "...", "html": "...", "links": [] },
      { "type": "paragraph", "text": "...", "html": "...", "links": [] },
      { "type": "image", "src": "...", "srcset": "...", "caption": "...", "credit": "Hoàng Nam", "width": "1020", "height": "765" },
      { "type": "table", "rows": [["", "Điểm số", "..."]], "html": "..." },
      { "type": "list", "ordered": false, "items": [] },
      { "type": "quote", "text": "..." },
      { "type": "embed", "embed_url": "...", "html": "..." }
    ],
    "text": "...", "markdown": "...",
    "images": [], "tables": [], "embeds": [],
    "links": [ { "text": "...", "href": "..." } ],
    "page_links": [ ... ]
  },
  "comments_config": { "type": "comment", "article_id": 5155533, "site_id": 1000000 },
  "comments_summary": { "available": true, "total": 20, "totalitem": 26, "reply_total": 6, "fetched": 20 },
  "counts": { "page_links": 0, "article_links": 0, "images": 0 }
}
```

### Các loại block được nhận diện

`title`, `sapo`, `paragraph`, `heading`, `image`, `table`, `list`, `quote`,
`embed` (iframe/video), `caption`, `html` (khối HTML chưa phân loại).

Mỗi block giữ cả `text` đã chuẩn hoá và `html` gốc để không mất định dạng
(in đậm, in nghiêng, link...).

## 4. Kiến trúc

```
run.py                  # entry point
crawler/
├── cli.py              # argparse, in tóm tắt, xử lý nhiều URL
├── fetcher.py          # requests.Session + retry + lưu thông tin HTTP
├── extractor.py        # bóc meta, JSON-LD, dataLayer, block nội dung
├── comments.py         # API bình luận công khai của VnExpress
├── storage.py          # ghi JSON/text, tải ảnh, đặt tên file an toàn
├── pipeline.py         # ghép các bước, tạo manifest
└── utils.py            # clean text, slug, sha256, parse datetime
```

Luồng chạy:

1. `Fetcher.get(url)` tải HTML (UA trình duyệt, retry 5xx/429, delay lịch sự).
2. `extract_page(html, url)`:
   - đọc toàn bộ `<meta>` (name/property/http-equiv/itemprop);
   - parse mọi `<script type="application/ld+json">`;
   - gom `dataLayer.push({...})` và các biến JS;
   - tìm `article.fck_detail`, duyệt cây và sinh block theo thứ tự;
   - trích bảng thành ma trận, ảnh kèm caption/credit, link.
3. `fetch_comments()` gọi `usi-saas.vnexpress.net` theo `article_id` + `site_id`.
4. Ghi artifact + `manifest.json`.

## 5. Giới hạn đã biết

- **Bình luận trả lời (reply)**: API danh sách chỉ trả bình luận gốc; metadata
  `replys.total` vẫn được giữ, nhưng nội dung reply do VnExpress tải qua endpoint
  riêng không công bố. `comments.json` ghi rõ `reply_total`.
- **Nội dung lazy-load**: các box "Tin liên quan", "Cùng chuyên mục", "Tag" được
  VnExpress nạp bằng JS sau khi tải trang. Crawler lấy dữ liệu có trong HTML tĩnh;
  link trong bài và link toàn trang vẫn được thu đầy đủ từ HTML.
- **Bài premium/paywall**: chỉ lấy phần HTML mà server trả về cho khách.
- **Ảnh**: CDN có thể tự đổi định dạng (WebP/AVIF); crawler đổi đuôi file theo
  `Content-Type` thực tế.

## 6. Lưu ý sử dụng

Công cụ phục vụ học tập/nghiên cứu và trích xuất dữ liệu cá nhân. Hãy:
- giữ `--delay` hợp lý, không tăng số luồng ồ ạt;
- tôn trọng `robots.txt`, điều khoản sử dụng và bản quyền nội dung của VnExpress;
- không tái xuất bản nguyên văn nội dung bài báo.

## 7. Mở rộng sang site khác

Phần dùng chung (`fetcher`, `storage`, `comments` interface) giữ nguyên; chỉ cần
viết thêm adapter trong `extractor.py` (hoặc tách `extractors/<site>.py`) với:
- selector container nội dung;
- quy tắc nhận diện block;
- ánh xạ metadata → `title/sapo/author/published_at/tags`.

`pipeline.py` chỉ phụ thuộc vào dict kết quả của `extract_page`, nên không cần
sửa khi thêm site.
=======
# vn-news-bigdata
>>>>>>> befd28d676a3cce68d955349de1926e43aaf5a04
