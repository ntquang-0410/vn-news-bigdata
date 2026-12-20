"""Tạo sẵn dataset, 4 biểu đồ và 1 dashboard trong Superset (chạy bên trong container superset).

Chạy lại nhiều lần được: cái đã có thì sửa tại chỗ, không xóa, không tạo trùng.

    docker compose exec -T superset python /app/tao_dashboard.py

Cần: kết nối "Synapse (vn_news_lakehouse)" (khai sẵn lúc khởi động) và 3 view gold của Quang:
gold.daily_metrics, gold.top_engagement, gold.tfidf_keywords.
Đăng nhập bằng tài khoản admin, mật khẩu lấy từ biến SUPERSET_ADMIN_PASSWORD của container.
"""
import json
import os
import sys

import requests

B = "http://127.0.0.1:8088"
TEN_KET_NOI = "Synapse (vn_news_lakehouse)"
TEN_DASH = "Tin tức Lakehouse (Azure)"
SLUG = "tin-tuc-azure"

s = requests.Session()


def kiem(r, viec):
    """Báo lỗi dễ đọc kèm nội dung Superset trả về, rồi dừng."""
    if r.status_code >= 400:
        sys.exit(f"LỖI khi {viec}: HTTP {r.status_code}\n{r.text[:800]}")
    return r


mat_khau = os.environ.get("SUPERSET_ADMIN_PASSWORD")
if not mat_khau:
    sys.exit("Container chưa có biến SUPERSET_ADMIN_PASSWORD.")
r = kiem(s.post(B + "/api/v1/security/login",
                json={"username": "admin", "password": mat_khau, "provider": "db", "refresh": True}),
         "đăng nhập Superset")
s.headers.update({"Authorization": "Bearer " + r.json()["access_token"], "Referer": B})
s.headers["X-CSRFToken"] = kiem(s.get(B + "/api/v1/security/csrf_token/"), "lấy CSRF").json()["result"]

cac_db = kiem(s.get(B + "/api/v1/database/"), "đọc danh sách kết nối").json()["result"]
db = [d["id"] for d in cac_db if d["database_name"] == TEN_KET_NOI]
if not db:
    sys.exit(f"Không thấy kết nối '{TEN_KET_NOI}'. Kiểm tra SYNAPSE_SQL_* trong .env rồi khởi động lại superset.")
db = db[0]


def tim(duong, cot, gia_tri):
    q = {"filters": [{"col": cot, "opr": "eq", "value": gia_tri}]}
    return kiem(s.get(B + duong, params={"q": json.dumps(q)}), f"tìm {gia_tri}").json()["result"]


def bang(ten, schema="gold", sql=None):
    """Dataset vật lý (view gold.<ten>) hoặc ảo (có câu SQL). Đã có thì làm mới cột."""
    co = tim("/api/v1/dataset/", "table_name", ten)
    if co:
        kiem(s.put(B + f"/api/v1/dataset/{co[0]['id']}/refresh"), f"làm mới dataset {ten}")
        return co[0]["id"]
    than = {"database": db, "schema": schema, "table_name": ten}
    if sql:
        than["sql"] = sql
    return kiem(s.post(B + "/api/v1/dataset/", json=than), f"tạo dataset {ten}").json()["id"]


def tong(cot, nhan):
    return {"expressionType": "SIMPLE", "column": {"column_name": cot}, "aggregate": "SUM", "label": nhan}


def bieu_do(ten, ds, loai, tham_so):
    co = tim("/api/v1/chart/", "slice_name", ten)
    tham_so.update({"datasource": f"{ds}__table", "viz_type": loai})
    than = {"slice_name": ten, "viz_type": loai, "datasource_id": ds,
            "datasource_type": "table", "params": json.dumps(tham_so)}
    if co:
        kiem(s.put(B + f"/api/v1/chart/{co[0]['id']}", json=than), f"sửa biểu đồ {ten}")
        return co[0]["id"]
    return kiem(s.post(B + "/api/v1/chart/", json=than), f"tạo biểu đồ {ten}").json()["id"]


# ---- Dataset ----
ds_ngay = bang("daily_metrics")
ds_tu = bang("tfidf_keywords")
# Dataset ảo: thêm cột ảnh (thẻ <img>) từ thumbnail_url để bảng hiện ảnh nhỏ
ds_top = bang("top_engagement_anh", sql=(
    "SELECT engagement_rank, published_date, source, category_name, title, canonical_url, "
    "comment_total, reply_total, engagement_score, "
    "'<img src=\"' + ISNULL(thumbnail_url, '') + '\" width=\"90\" />' AS anh "
    "FROM gold.top_engagement"))

# ---- Biểu đồ ----
c1 = bieu_do("Số bài theo ngày và theo báo", ds_ngay, "echarts_timeseries_line",
             {"x_axis": "published_date", "time_grain_sqla": "P1D", "metrics": [tong("article_count", "Số bài")],
              "groupby": ["source"], "row_limit": 1000, "show_legend": True, "adhoc_filters": []})
c2 = bieu_do("Số bài theo chuyên mục", ds_ngay, "pie",
             {"groupby": ["category_name"], "metric": tong("article_count", "Số bài"), "row_limit": 12,
              "show_legend": True, "show_labels": True, "label_type": "key_value", "adhoc_filters": []})
c3 = bieu_do("Top bài nhiều bình luận", ds_top, "table",
             {"query_mode": "raw",
              # engagement_rank chỉ là hạng trong từng ngày + chuyên mục, nên xếp toàn bảng theo số bình luận
              "all_columns": ["anh", "source", "title", "comment_total", "reply_total", "published_date"],
              "order_by_cols": ['["comment_total", false]', '["reply_total", false]'], "row_limit": 20,
              "allow_render_html": True, "adhoc_filters": []})
c4 = bieu_do("Từ khóa nổi bật", ds_tu, "word_cloud",
             {"series": "keyword", "metric": tong("tfidf_score", "Điểm TF-IDF"), "row_limit": 60,
              "size_from": 12, "size_to": 60, "rotation": "flat", "adhoc_filters": []})

# ---- Dashboard ----
vi_tri = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
          "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1", "ROW-2"], "parents": ["ROOT_ID"]}}
for hang, cac in (("ROW-1", [c1, c2]), ("ROW-2", [c3, c4])):
    vi_tri[hang] = {"type": "ROW", "id": hang, "children": [f"CHART-{c}" for c in cac],
                    "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for c in cac:
        vi_tri[f"CHART-{c}"] = {"type": "CHART", "id": f"CHART-{c}", "children": [],
                                "parents": ["ROOT_ID", "GRID_ID", hang],
                                "meta": {"chartId": c, "width": 12 // len(cac), "height": 70}}
than = {"dashboard_title": TEN_DASH, "published": True, "slug": SLUG, "position_json": json.dumps(vi_tri)}
co = tim("/api/v1/dashboard/", "dashboard_title", TEN_DASH)
if co:
    dash = co[0]["id"]
    kiem(s.put(B + f"/api/v1/dashboard/{dash}", json=than), "sửa dashboard")
else:
    dash = kiem(s.post(B + "/api/v1/dashboard/", json=than), "tạo dashboard").json()["id"]
for c in (c1, c2, c3, c4):
    kiem(s.put(B + f"/api/v1/chart/{c}", json={"dashboards": [dash]}), "gắn biểu đồ vào dashboard")

print(f"Xong. Dashboard: {B}/superset/dashboard/{SLUG}/  (biểu đồ {c1}, {c2}, {c3}, {c4})")
