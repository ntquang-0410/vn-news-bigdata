# Streamlit News RAG & Hybrid Search — Lớp 5 AI (TV3)

Ứng dụng gồm 3 tab:
1. **Hỏi-Đáp Tin tức (News RAG Chatbot):** truy xuất Top-K **chunk full-text** từ **LanceDB trên Azure ADLS Gen2**
   (`az://lakehouse/lancedb`, table `vn_news_chunks`) theo 3 chế độ Hybrid (Vector + BM25/RRF), Vector hoặc
   Full-Text BM25; gọi LLM OpenAI-compatible **AMD Token Lab** (fallback Gemini) với prompt strictly grounded;
   hiển thị câu trả lời kèm thanh độ trễ `LanceDB: ...ms • LLM: ...s` và thẻ nguồn có đoạn `chunk_text` khớp nhất,
   ảnh `thumbnail_url`, tiêu đề, nguồn, ngày đăng, bình luận, link bài gốc.
2. **Tìm kiếm Ngữ nghĩa / Hybrid Search:** tìm nhanh không gọi LLM, hiển thị `chunk_text`, điểm cosine/BM25/relevance
   và thanh độ trễ `LanceDB: ...ms`.
3. **Trạng thái Hệ thống:** hiển thị bảng `vn_news_chunks` trên Azure ADLS Gen2 (URI `az://lakehouse/lancedb`,
   tổng số chunks, tổng số bài viết duy nhất, trạng thái FTS / Vector index).

## 1. Cài đặt & cấu hình `.env`

```bash
pip install -r 04_consumption/streamlit_rag/requirements.txt
```

Các biến cần có trong `.env` (không commit `.env` thật):

```env
# Vector Serving mặc định: LanceDB trên Azure ADLS Gen2
VECTOR_BACKEND=lancedb
LANCEDB_URI=az://lakehouse/lancedb
LANCEDB_TABLE=vn_news_chunks
AZURE_STORAGE_ACCOUNT=ntquang0410
AZURE_STORAGE_CONTAINER=lakehouse
AZURE_STORAGE_KEY=...

# LLM chính: AMD Token Lab (OpenAI-compatible)
AMD_BASE_URL=https://api.tokenlab.amd.com/v1
AMD_API_KEY=...
AMD_DEFAULT_MODEL=Qwen4-35B-A3B

# Fallback nếu không có AMD_API_KEY
GEMINI_API_KEY=...
# GEMINI_MODEL=gemini-2.5-flash

# (Tùy chọn legacy) VECTOR_BACKEND=qdrant + QDRANT_URL/QDRANT_API_KEY/QDRANT_COLLECTION
```

Model LLM hỗ trợ trong dropdown:
- **`Qwen4-35B-A3B`** (mặc định)
- **`DeepSeek-V4-Flash`**
- **`Qwen3.8-27B`**

## 2. Chạy ứng dụng

```bash
streamlit run 04_consumption/streamlit_rag/app_rag.py
```

Mặc định mở tại `http://localhost:8501`.

## 3. Luồng xử lý RAG (`rag_core.py`)

1. **Embedding câu hỏi:** `f"query: {user_query}"` → `intfloat/multilingual-e5-small` (384 chiều, cosine).
2. **Metadata filter an toàn:** SQL expression LanceDB cho `source`, `category_name` và khoảng `published_date`
   (`YYYY-MM-DD`); validate ký tự + escape dấu nháy đơn chống SQL injection.
3. **Truy vấn LanceDB:**
   - `hybrid` *(mặc định)*: Vector + BM25 (RRF fusion), phù hợp báo chí tiếng Việt.
   - `vector`: tìm theo ngữ nghĩa (cosine similarity).
   - `fts`: Full-Text BM25 trên `chunk_text`.
4. **Prompt strictly grounded:** chỉ dùng `chunk_text` khớp nhất trong NGỮ CẢNH; trích dẫn `[1]`, `[2]` kèm tiêu đề
   + ngày đăng; nếu không đủ thông tin trả lời rõ *“Tôi không tìm thấy thông tin phù hợp trong các bài báo hiện có.”*
5. **LLM client:** `openai.OpenAI(api_key=..., base_url=AMD_BASE_URL)`; fallback Gemini qua OpenAI-compatible endpoint.
6. **Đo latency:** `rag_query()` trả `retrieval_ms` và `llm_ms` để hiển thị trên UI.

## 4. Bộ lọc trên sidebar

- Model LLM (`Qwen4-35B-A3B` / `DeepSeek-V4-Flash` / `Qwen3.8-27B`)
- **Chế độ tìm kiếm:** `Hybrid (Vector + BM25)` / `Vector` / `Full-Text BM25`
- Đầu báo (`source`) — facet từ LanceDB
- Chuyên mục (`category_name`) — facet từ LanceDB
- Khoảng ngày (`published_date`)
- `top_k` (mặc định **6 chunks**)
- `score_threshold` (ngưỡng Cosine tối thiểu, dùng cho chế độ Vector)

## 5. Dữ liệu LanceDB & vận hành

- Bảng `vn_news_chunks` nằm trực tiếp trên `az://lakehouse/lancedb` (dùng chung Azure Storage key trong `.env`),
  gồm `chunk_text` + `vector` 384 chiều; không giới hạn RAM 1 GiB như Qdrant Free.
- Nếu bảng/index chưa có, chạy:
  ```bash
  python 02_spark_lakehouse/lancedb_sync.py --stats
  python 02_spark_lakehouse/lancedb_sync.py --build-indexes
  # Sau mỗi đợt nạp lớn: đưa chunk mới vào index, nếu không tìm kiếm sẽ chậm dần
  python 02_spark_lakehouse/lancedb_sync.py --optimize-indexes
  ```
  hoặc chạy backfill/notebook với `VECTOR_BACKEND=lancedb`.
- Model embedding và LanceDB table/client được cache bằng `@st.cache_resource`.
