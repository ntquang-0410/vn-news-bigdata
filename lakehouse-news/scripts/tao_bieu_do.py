"""Tạo sẵn 5 biểu đồ và 1 bảng điều khiển trong Superset (chạy trong container superset).
   Chạy lại được nhiều lần: cái đã có thì sửa tại chỗ, không xóa.
   docker compose exec superset python /app/tao_bieu_do.py"""
import json, os, requests
B = "http://127.0.0.1:8088"; s = requests.Session()
tok = s.post(B + "/api/v1/security/login", json={"username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                                                  "provider": "db", "refresh": True}).json()["access_token"]
s.headers.update({"Authorization": "Bearer " + tok, "Referer": B})
s.headers["X-CSRFToken"] = s.get(B + "/api/v1/security/csrf_token/").json()["result"]
db = [d["id"] for d in s.get(B + "/api/v1/database/").json()["result"] if d["database_name"].startswith("Lakehouse")][0]

def bang(ten):
    q = {"filters": [{"col": "table_name", "opr": "eq", "value": ten}]}
    c = s.get(B + "/api/v1/dataset/", params={"q": json.dumps(q)}).json()["result"]
    if c:
        s.put(B + f"/api/v1/dataset/{c[0]['id']}/refresh").raise_for_status()
        return c[0]["id"]
    r = s.post(B + "/api/v1/dataset/", json={"database": db, "schema": "gold", "table_name": ten}); r.raise_for_status()
    return r.json()["id"]

TONG = lambda cot, nhan: {"expressionType": "SIMPLE", "column": {"column_name": cot}, "aggregate": "SUM", "label": nhan}

def bieu_do(ten, ds, loai, tham_so):
    q = {"filters": [{"col": "slice_name", "opr": "eq", "value": ten}]}
    co = s.get(B + "/api/v1/chart/", params={"q": json.dumps(q)}).json()["result"]
    tham_so.update({"datasource": f"{ds}__table", "viz_type": loai})
    than = {"slice_name": ten, "viz_type": loai, "datasource_id": ds,
            "datasource_type": "table", "params": json.dumps(tham_so)}
    if co:
        s.put(B + f"/api/v1/chart/{co[0]['id']}", json=than).raise_for_status()
        return co[0]["id"]
    r = s.post(B + "/api/v1/chart/", json=than)
    r.raise_for_status(); return r.json()["id"]

ngay, tu, gio = bang("bai_theo_ngay"), bang("tu_khoa_theo_ngay"), bang("bai_theo_gio")
the_ds = bang("the_theo_ngay")
c1 = bieu_do("Số bài theo chuyên mục", ngay, "pie",
             {"groupby": ["chuyen_muc_bao"], "metric": TONG("so_bai", "Số bài"), "row_limit": 10,
              "show_legend": True, "show_labels": True, "label_type": "key_value", "adhoc_filters": []})
c2 = bieu_do("Từ khóa nổi bật", the_ds, "word_cloud",
             {"series": "the", "metric": TONG("so_bai", "Số bài"), "row_limit": 60, "size_from": 12, "size_to": 60,
              "rotation": "flat", "adhoc_filters": []})
c3 = bieu_do("Số bài theo giờ và theo báo", gio, "echarts_timeseries_bar",
             {"x_axis": "gio", "time_grain_sqla": "PT1H", "metrics": [TONG("so_bai", "Số bài")], "groupby": ["nguon"],
              "stack": True, "row_limit": 1000, "show_legend": True, "adhoc_filters": [],
              "x_axis_time_format": "%d/%m %H:%M"})

dang_tang, the = bang("tu_khoa_dang_tang"), bang("the_theo_ngay")
c4 = bieu_do("Từ khóa đang tăng", dang_tang, "table",
             {"query_mode": "raw", "all_columns": ["ngay", "nguon", "the", "so_bai", "so_bai_nen", "lan_tang", "diem"],
              "order_by_cols": ['["ngay", false]', '["nguon", true]', '["diem", false]'], "row_limit": 90,
              "table_timestamp_format": "%d/%m/%Y",
              "adhoc_filters": [{"expressionType": "SIMPLE", "clause": "WHERE", "subject": "hang",
                                 "operator": "<=", "comparator": 5}]})
c5 = bieu_do("Xu hướng từ khóa theo ngày", the, "echarts_timeseries_line",
             {"x_axis": "ngay", "time_grain_sqla": "P1D", "metrics": [TONG("so_bai", "Số bài")], "groupby": ["the"],
              "series_limit": 8, "series_limit_metric": TONG("so_bai", "Số bài"), "row_limit": 1000,
              "show_legend": True, "x_axis_time_format": "%d/%m",
              "adhoc_filters": [{"expressionType": "SIMPLE", "clause": "WHERE", "subject": "ngay",
                                 "operator": "TEMPORAL_RANGE", "comparator": "Last month"}]})

vi_tri = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
          "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1", "ROW-2", "ROW-3"], "parents": ["ROOT_ID"]}}
for hang, cac in (("ROW-1", [c4, c5]), ("ROW-2", [c1, c2]), ("ROW-3", [c3])):
    vi_tri[hang] = {"type": "ROW", "id": hang, "children": [f"CHART-{c}" for c in cac],
                    "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    for c in cac:
        vi_tri[f"CHART-{c}"] = {"type": "CHART", "id": f"CHART-{c}", "children": [], "parents": ["ROOT_ID", "GRID_ID", hang],
                                "meta": {"chartId": c, "width": 12 // len(cac), "height": 70}}
q = {"filters": [{"col": "dashboard_title", "opr": "eq", "value": "Tin tức Lakehouse"}]}
co = s.get(B + "/api/v1/dashboard/", params={"q": json.dumps(q)}).json()["result"]
than = {"dashboard_title": "Tin tức Lakehouse", "published": True, "slug": "tin-tuc",
        "position_json": json.dumps(vi_tri)}
if co:
    dash = co[0]["id"]
    s.put(B + f"/api/v1/dashboard/{dash}", json=than).raise_for_status()
else:
    r = s.post(B + "/api/v1/dashboard/", json=than); r.raise_for_status(); dash = r.json()["id"]
for c in (c1, c2, c3, c4, c5):
    s.put(B + f"/api/v1/chart/{c}", json={"dashboards": [dash]}).raise_for_status()
print(f"Bảng điều khiển: {B}/superset/dashboard/tin-tuc/  (biểu đồ {c1}, {c2}, {c3}, {c4}, {c5})")
