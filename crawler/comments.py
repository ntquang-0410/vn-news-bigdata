"""Lấy bình luận qua API công khai của VnExpress."""

from __future__ import annotations

from typing import Any

from .fetcher import Fetcher, FetchError

COMMENTS_ENDPOINT = "https://usi-saas.vnexpress.net/index/get"


def fetch_comments(
    fetcher: Fetcher,
    *,
    article_id: str | int,
    site_id: str | int = 1003497,
    object_type: int = 1,
    limit: int = 50,
    max_pages: int = 100,
    referer: str | None = None,
) -> dict[str, Any]:
    """Tải toàn bộ bình luận cấp 1 (phân trang) và giữ nguyên payload gốc.

    API trả về ``data.total`` (số bình luận gốc) và ``data.totalitem``
    (bao gồm cả trả lời). Một số bình luận có metadata ``replys`` nhưng
    danh sách trả lời rỗng; phần metadata đó vẫn được giữ nguyên.
    """
    items: list[dict[str, Any]] = []
    pages: list[dict[str, Any]] = []
    total = None
    totalitem = None
    offset = 0
    error: str | None = None

    for _ in range(max_pages):
        params = {
            "offset": offset,
            "limit": limit,
            "objectid": article_id,
            "objecttype": object_type,
            "siteid": site_id,
        }
        query = "&".join(f"{k}={v}" for k, v in params.items())
        url = f"{COMMENTS_ENDPOINT}?{query}"
        try:
            payload = fetcher.get_json(url, referer=referer)
        except FetchError as exc:
            error = str(exc)
            break

        if payload.get("error") not in (0, "0", None):
            error = str(payload.get("errorDescription") or payload.get("error"))
            break

        data = payload.get("data") or {}
        page_items = data.get("items") or []
        total = data.get("total", total)
        totalitem = data.get("totalitem", totalitem)
        pages.append(
            {
                "offset": offset,
                "limit": limit,
                "returned": len(page_items),
                "total": total,
                "totalitem": totalitem,
            }
        )
        if not page_items:
            break
        items.extend(page_items)
        offset += len(page_items)

        # Dừng khi đã lấy đủ số bình luận gốc.
        target = totalitem if isinstance(totalitem, int) else total
        if isinstance(target, int) and offset >= target:
            break
        if len(page_items) < limit:
            break

    # Bỏ trùng theo comment_id (API đôi khi trả lặp khi có bình luận mới).
    seen: set[Any] = set()
    unique_items: list[dict[str, Any]] = []
    for item in items:
        cid = item.get("comment_id")
        if cid in seen:
            continue
        seen.add(cid)
        unique_items.append(item)

    reply_total = 0
    for item in unique_items:
        replys = item.get("replys")
        if isinstance(replys, dict):
            try:
                reply_total += int(replys.get("total") or 0)
            except (TypeError, ValueError):
                pass

    return {
        "available": error is None,
        "error": error,
        "endpoint": COMMENTS_ENDPOINT,
        "params": {
            "objectid": article_id,
            "objecttype": object_type,
            "siteid": site_id,
        },
        "total": total,
        "totalitem": totalitem,
        "reply_total": reply_total,
        "fetched": len(unique_items),
        "pages": pages,
        "items": unique_items,
    }
