"""Lấy bình luận qua API công khai của từng site.

- VnExpress: ``usi-saas.vnexpress.net``
- Tuổi Trẻ: ``id.tuoitre.vn/api/getlist-comment.api``
- Dân trí: ``webapi.dantri.com.vn/listcomment``

Mỗi hàm trả về cùng một cấu trúc chung, gồm ``items`` (payload gốc) và
``normalized`` (dạng thống nhất để đọc/ghi DB).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode

from .fetcher import Fetcher, FetchError

VNEXPRESS_ENDPOINT = "https://usi-saas.vnexpress.net/index/get"
TUOITRE_ENDPOINT = "https://id.tuoitre.vn/api/getlist-comment.api"
TUOITRE_APP_KEY = (
    "lHLShlUMAshjvNkHmBzNqERFZammKUXB1DjEuXKfWAwkunzW6fFbfrhP/"
    "IG0Xwp7aPwhwIuucLW1TVC9lzmUoA=="
)
DANTRI_ENDPOINT = "https://webapi.dantri.com.vn/listcomment"


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _epoch_to_iso(value: Any) -> str | None:
    epoch = _as_int(value, -1)
    if epoch < 0:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()


def _dedupe(items: list[dict[str, Any]], key: str) -> list[dict[str, Any]]:
    seen: set[Any] = set()
    result: list[dict[str, Any]] = []
    for item in items:
        value = item.get(key)
        if value in seen:
            continue
        seen.add(value)
        result.append(item)
    return result


# ---------------------------------------------------------------------------
# Chuẩn hoá
# ---------------------------------------------------------------------------


def _normalize_vnexpress(item: dict[str, Any]) -> dict[str, Any]:
    replies = item.get("replys") if isinstance(item.get("replys"), dict) else {}
    return {
        "id": item.get("comment_id"),
        "parent_id": item.get("parent_id"),
        "author": item.get("full_name"),
        "avatar": item.get("avatar"),
        "content": item.get("content"),
        "created_at": _epoch_to_iso(item.get("creation_time")),
        "created_epoch": item.get("creation_time"),
        "likes": item.get("userlike"),
        "reply_count": replies.get("total") or 0,
        "replies": [],
    }


def _normalize_tuoirte(item: dict[str, Any]) -> dict[str, Any]:
    children = [
        _normalize_tuoirte(child)
        for child in (item.get("child_comments") or [])
        if isinstance(child, dict)
    ]
    return {
        "id": item.get("id"),
        "parent_id": item.get("parent_id"),
        "author": item.get("sender_fullname"),
        "avatar": item.get("sender_avatar"),
        "content": item.get("content"),
        "created_at": item.get("created_date"),
        "likes": item.get("likes"),
        "reactions": item.get("reactions"),
        "reply_count": item.get("child_count") or len(children),
        "replies": children,
    }


def _normalize_dantri(item: dict[str, Any]) -> dict[str, Any]:
    user = item.get("user") or {}
    reactions = item.get("reactions") or {}
    children = [
        _normalize_dantri(child)
        for child in (item.get("replies") or [])
        if isinstance(child, dict)
    ]
    return {
        "id": item.get("commentId"),
        "parent_id": item.get("parentId"),
        "author": user.get("name"),
        "avatar": user.get("avatar"),
        "content": item.get("commentContent"),
        "created_at": item.get("createdDate"),
        "likes": reactions.get("total"),
        "reply_count": item.get("replyCount") or len(children),
        "replies": children,
    }


# ---------------------------------------------------------------------------
# VnExpress
# ---------------------------------------------------------------------------


def _fetch_vnexpress_comments(
    fetcher: Fetcher,
    *,
    article_id: str | int,
    site_id: str | int = 1003497,
    object_type: int = 1,
    limit: int = 50,
    max_pages: int = 100,
    referer: str | None = None,
) -> dict[str, Any]:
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
        url = f"{VNEXPRESS_ENDPOINT}?{urlencode(params)}"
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

        target = totalitem if isinstance(totalitem, int) else total
        if isinstance(target, int) and offset >= target:
            break
        if len(page_items) < limit:
            break

    items = _dedupe(items, "comment_id")
    reply_total = 0
    for item in items:
        replys = item.get("replys")
        if isinstance(replys, dict):
            reply_total += _as_int(replys.get("total"))

    return {
        "site": "vnexpress",
        "available": error is None,
        "error": error,
        "endpoint": VNEXPRESS_ENDPOINT,
        "params": {
            "objectid": article_id,
            "objecttype": object_type,
            "siteid": site_id,
        },
        "total": total,
        "totalitem": totalitem,
        "reply_total": reply_total,
        "reply_fetched": 0,
        "fetched": len(items),
        "pages": pages,
        "items": items,
        "normalized": [_normalize_vnexpress(item) for item in items],
    }


# ---------------------------------------------------------------------------
# Tuổi Trẻ
# ---------------------------------------------------------------------------


def _tuoirte_items(payload: dict[str, Any]) -> list[dict[str, Any]]:
    data = payload.get("Data")
    if isinstance(data, str):
        import json

        data = data.strip()
        if not data:
            return []
        try:
            data = json.loads(data)
        except ValueError:
            return []
    if isinstance(data, dict):
        data = data.get("items") or data.get("comments") or []
    return data if isinstance(data, list) else []


def _fetch_tuoirte_comments(
    fetcher: Fetcher,
    *,
    article_id: str | int,
    page_size: int = 50,
    sort: int = 1,
    max_pages: int = 100,
    referer: str | None = None,
) -> dict[str, Any]:
    items: list[dict[str, Any]] = []
    pages: list[dict[str, Any]] = []
    error: str | None = None

    for page_index in range(1, max_pages + 1):
        params = {
            "pageindex": page_index,
            "pagesize": page_size,
            "objId": article_id,
            "objType": 1,
            "sort": sort,
            "appKey": TUOITRE_APP_KEY,
        }
        url = f"{TUOITRE_ENDPOINT}?{urlencode(params)}"
        try:
            payload = fetcher.get_json(url, referer=referer)
        except FetchError as exc:
            error = str(exc)
            break

        if not payload.get("Success"):
            error = str(payload.get("Message") or "Tuổi Trẻ API trả về Success=false")
            break

        page_items = _tuoirte_items(payload)
        pages.append(
            {
                "pageindex": page_index,
                "pagesize": page_size,
                "returned": len(page_items),
            }
        )
        if not page_items:
            break
        items.extend(page_items)
        if len(page_items) < page_size:
            break

    items = _dedupe(items, "id")
    reply_total = sum(_as_int(item.get("child_count")) for item in items)
    reply_included = sum(len(item.get("child_comments") or []) for item in items)

    return {
        "site": "tuoitre",
        "available": error is None,
        "error": error,
        "endpoint": TUOITRE_ENDPOINT,
        "params": {"objId": article_id, "objType": 1, "sort": sort},
        "total": len(items),
        "totalitem": len(items) + reply_total,
        "reply_total": reply_total,
        "reply_fetched": reply_included,
        "fetched": len(items),
        "pages": pages,
        "items": items,
        "normalized": [_normalize_tuoirte(item) for item in items],
    }


# ---------------------------------------------------------------------------
# Dân trí
# ---------------------------------------------------------------------------


def _fetch_dantri_replies(
    fetcher: Fetcher,
    *,
    comment_id: str | int,
    reply_count: int,
    limit: int,
    max_pages: int,
    referer: str | None,
) -> list[dict[str, Any]]:
    replies: list[dict[str, Any]] = []
    offset = 0
    for _ in range(max_pages):
        params = {
            "objectId": comment_id,
            "objectType": 1,
            "isReply": "true",
            "offset": offset,
            "limit": limit,
        }
        url = f"{DANTRI_ENDPOINT}?{urlencode(params)}"
        try:
            payload = fetcher.get_json(url, referer=referer)
        except FetchError:
            break
        if payload.get("error"):
            break
        page_items = payload.get("items") or []
        if not page_items:
            break
        replies.extend(page_items)
        offset += len(page_items)
        if reply_count and offset >= reply_count:
            break
        if len(page_items) < limit:
            break
    return _dedupe(replies, "commentId")


def _fetch_dantri_comments(
    fetcher: Fetcher,
    *,
    article_id: str | int,
    limit: int = 50,
    order_by: str = "popular",
    max_pages: int = 100,
    fetch_replies: bool = True,
    max_reply_pages: int = 20,
    referer: str | None = None,
) -> dict[str, Any]:
    items: list[dict[str, Any]] = []
    pages: list[dict[str, Any]] = []
    total = None
    error: str | None = None
    offset = 0

    for _ in range(max_pages):
        params = {
            "objectId": article_id,
            "objectType": 1,
            "offset": offset,
            "limit": limit,
            "orderBy": order_by,
        }
        url = f"{DANTRI_ENDPOINT}?{urlencode(params)}"
        try:
            payload = fetcher.get_json(url, referer=referer)
        except FetchError as exc:
            error = str(exc)
            break

        if payload.get("error"):
            error = str(payload.get("error"))
            break

        page_items = payload.get("items") or []
        total = payload.get("count", total)
        pages.append(
            {
                "offset": offset,
                "limit": limit,
                "returned": len(page_items),
                "count": total,
            }
        )
        if not page_items:
            break
        items.extend(page_items)
        offset += len(page_items)
        if isinstance(total, int) and offset >= total:
            break
        if len(page_items) < limit:
            break

    items = _dedupe(items, "commentId")
    reply_total = sum(_as_int(item.get("replyCount")) for item in items)
    reply_fetched = 0

    if fetch_replies:
        for item in items:
            declared = _as_int(item.get("replyCount"))
            if declared <= 0:
                item["replies"] = []
                continue
            replies = _fetch_dantri_replies(
                fetcher,
                comment_id=item.get("commentId"),
                reply_count=declared,
                limit=min(limit, 50),
                max_pages=max_reply_pages,
                referer=referer,
            )
            item["replies"] = replies
            reply_fetched += len(replies)

    return {
        "site": "dantri",
        "available": error is None,
        "error": error,
        "endpoint": DANTRI_ENDPOINT,
        "params": {
            "objectId": article_id,
            "objectType": 1,
            "orderBy": order_by,
        },
        "total": total if isinstance(total, int) else len(items),
        "totalitem": (total if isinstance(total, int) else len(items)) + reply_total,
        "reply_total": reply_total,
        "reply_fetched": reply_fetched,
        "fetched": len(items),
        "pages": pages,
        "items": items,
        "normalized": [_normalize_dantri(item) for item in items],
    }


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------


def fetch_comments(
    fetcher: Fetcher,
    *,
    site_name: str = "vnexpress",
    article_id: str | int,
    site_id: str | int = 1003497,
    object_type: int = 1,
    limit: int = 50,
    max_pages: int = 100,
    referer: str | None = None,
    fetch_replies: bool = True,
    order_by: str = "popular",
    sort: int = 1,
) -> dict[str, Any]:
    """Lấy bình luận theo site; trả về cấu trúc thống nhất."""
    if site_name == "vnexpress":
        return _fetch_vnexpress_comments(
            fetcher,
            article_id=article_id,
            site_id=site_id,
            object_type=object_type,
            limit=limit,
            max_pages=max_pages,
            referer=referer,
        )
    if site_name == "tuoitre":
        return _fetch_tuoirte_comments(
            fetcher,
            article_id=article_id,
            page_size=limit,
            sort=sort,
            max_pages=max_pages,
            referer=referer,
        )
    if site_name == "dantri":
        return _fetch_dantri_comments(
            fetcher,
            article_id=article_id,
            limit=limit,
            order_by=order_by,
            max_pages=max_pages,
            fetch_replies=fetch_replies,
            referer=referer,
        )
    return {
        "site": site_name,
        "available": False,
        "error": f"comments_not_supported:{site_name}",
        "endpoint": None,
        "params": {},
        "total": None,
        "totalitem": None,
        "reply_total": None,
        "reply_fetched": 0,
        "fetched": 0,
        "pages": [],
        "items": [],
        "normalized": [],
    }
