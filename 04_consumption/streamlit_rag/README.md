# Streamlit News RAG & Semantic Search — Lớp 5 AI (TV3)

Ứng dụng gồm 3 tab:
1. **Hỏi-Đáp Tin tức (News RAG Chatbot):** truy xuất Top-K bài báo từ Qdrant Cloud (`vn-news-lakehouse`),
   gọi LLM qua OpenAI-compatible API của **AMD Token Lab** (fallback Gemini nếu chỉ có `GEMINI_API_KEY`),
   trả lời strictly grounded kèm trích dẫn `[1]`, `[2]` và thẻ nguồn có ảnh `thumbnail_url`, tiêu đề,
   nguồn, ngày đăng, số bình luận, link bài gốc.
2. **Tìm kiếm Ngữ nghĩa:** tìm nhanh Top-K bài tương đồng bằng Cosine Similarity, không gọi LLM.
3. **Trạng thái Hệ thống:** hiển thị `points_count`, trạng thái (`green`), vector size, cấu hình quantization
   và payload indexes của collection Qdrant.

## 1. Cài đặt & cấu hình `.env`

```bash
pip install -r 04_consumption/streamlit_rag/requirements.txt
```

Các biến cần có trong `.env` (không commit `.env` thật):

```env
QDRANT_URL=https://your-cluster.qdrant.io
QDRANT_API_KEY=...
QDRANT_COLLECTION=vn-news-lakehouse

# LLM chính: AMD Token Lab (OpenAI-compatible)
AMD_BASE_URL=https://api.tokenlab.amd.com/v1
AMD_API_KEY=...
AMD_DEFAULT_MODEL=Qwen4-35B-A3B

# Fallback nếu không có AMD_API_KEY
GEMINI_API_KEY=...
# GEMINI_MODEL=gemini-2.5-flash
```

Model LLM hỗ trợ trong dropdown:
- **`Qwen4-35B-A3B`** (mặc định)
- **`DeepSeek-V4-Flash-0731`**
- **`Qwen3.8-27B`**

## 2. Chạy ứng dụng

```bash
streamlit run 04_consumption/streamlit_rag/app_rag.py
```

Mặc định mở tại `http://localhost:8501`.

## 3. Luồng xử lý RAG (`rag_core.py`)

1. **Embedding câu hỏi:** `f"query: {user_query}"` → `intfloat/multilingual-e5-small` (384 chiều, cosine).
2. **Payload filter Qdrant:** lọc theo `source`, `category_name`, khoảng `published_date`
   (dùng `MatchAny` trên các ngày ISO `YYYY-MM-DD` trong khoảng — tương thích với payload index `KEYWORD` đã tạo trên collection; cần chọn cả Từ ngày và Đến ngày).
3. **Truy vấn Qdrant:** `client.query_points(..., limit=top_k, score_threshold=...)`.
4. **Prompt strictly grounded:**
   - Chỉ trả lời dựa trên NGỮ CẢNH Top-K bài báo.
   - Không bịa đặt, không dùng kiến thức ngoài ngữ cảnh.
   - Trích dẫn `[1]`, `[2]` kèm tiêu đề + ngày đăng.
   - Nếu không đủ thông tin → nói rõ: *“Tôi không tìm thấy thông tin phù hợp trong các bài báo hiện có.”*
5. **LLM client:** `openai.OpenAI(api_key=..., base_url=AMD_BASE_URL)`; nếu thiếu `AMD_API_KEY` thì fallback
   Gemini qua OpenAI-compatible endpoint (`https://generativelanguage.googleapis.com/v1beta/openai/`).

## 4. Bộ lọc trên sidebar

- Model LLM (`Qwen4-35B-A3B` / `DeepSeek-V4-Flash-0731` / `Qwen3.8-27B`)
- Đầu báo (`source`) — lấy từ facet Qdrant Cloud
- Chuyên mục (`category_name`) — lấy từ facet Qdrant Cloud
- Khoảng ngày (`published_date`)
- `top_k` (mặc định 5)
- `score_threshold` (ngưỡng Cosine tối thiểu)

## 5. Lưu ý vận hành

- Model embedding được cache bằng `@st.cache_resource` để tránh tải lại mỗi lần tương tác.
- Qdrant client cũng được cache bằng `@st.cache_resource`.
- Nếu collection chưa có dữ liệu hoặc chưa bật payload index, hãy chạy:
  ```bash
  python 02_spark_lakehouse/qdrant_sync.py --optimize-collection
  ```
- Với hơn 150k bài, collection đã được cấu hình `INT8 always_ram` + vector `on_disk` + HNSW `on_disk=False`
  (xem `02_spark_lakehouse/qdrant_sync.py`).
