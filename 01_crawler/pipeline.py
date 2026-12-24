"""Ghép fetch + extract + comments + storage thành một lần cào."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from . import __version__
from .comments import fetch_comments
from .extractor import extract_page
from .fetcher import Fetcher, FetchError
from .artifacts import download_images, write_json, write_text
from .utils import slugify, utc_now_iso


def _output_dir(root: Path, article_id: str | int | None, title: str, url: str) -> Path:
    identifier = str(article_id) if article_id else slugify(url.rsplit("/", 1)[-1], 40)
    slug = slugify(title, 60)
    return root / f"{identifier}_{slug}" if slug else root / identifier


def crawl(
    url: str,
    *,
    out_root: str | Path = "output",
    fetcher: Fetcher | None = None,
    html: str | None = None,
    get_comments: bool = True,
    save_images: bool = False,
    max_comment_pages: int = 100,
    category: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Cào một bài báo và trả về manifest của lần cào."""
    started = time.monotonic()
    fetcher = fetcher or Fetcher()
    out_root = Path(out_root)
    fetch_info: dict[str, Any] | None = None

    if html is None:
        result = fetcher.get(url, encoding="utf-8")
        html = result.text
        fetch_info = result.as_dict()

    data = extract_page(html, url)

    if fetch_info:
        data["http"] = fetch_info
        data["source"]["fetched_at"] = fetch_info["fetched_at"]
        data["source"]["final_url"] = fetch_info["final_url"]
    else:
        data["source"]["fetched_at"] = utc_now_iso()

    category_info: dict[str, Any] | None = None
    if category:
        category_info = {
            "source": str(
                category.get("source")
                or data["source"].get("site_name")
                or ""
            ),
            "name": str(category.get("name") or ""),
            "slug": str(category.get("slug") or ""),
            "url": str(category.get("url") or ""),
        }

    article_id = data["source"].get("article_id")
    title = data["article"].get("title") or ""
    target = _output_dir(out_root, article_id, title, url)
    target.mkdir(parents=True, exist_ok=True)

    # HTML gốc nguyên bản
    write_text(target / "page.html", html)

    # Bình luận (API công khai hiện chỉ có ở VnExpress)
    comments: dict[str, Any] = {
        "available": False,
        "error": "disabled",
        "items": [],
        "total": None,
    }
    if get_comments:
        config = data.get("comments_config") or {}
        site_name = data["source"].get("site_name")
        if article_id:
            site_id = (
                config.get("site_id")
                or data["meta"]["lookup"].get("tt_site_id_new")
                or 1003497
            )
            comments = fetch_comments(
                fetcher,
                site_name=site_name,
                article_id=article_id,
                site_id=site_id,
                object_type=int(config.get("article_type") or 1),
                max_pages=max_comment_pages,
                referer=url,
            )
            if config.get("comment_count_hint") is not None:
                comments["comment_count_hint"] = config["comment_count_hint"]
        else:
            comments = {
                "available": False,
                "error": "missing article_id",
                "items": [],
                "total": None,
            }

    # Ảnh (tuỳ chọn)
    image_report: list[dict[str, Any]] = []
    if save_images:
        image_urls = (
            data["article"].get("primary_image_urls")
            or data["article"].get("image_urls")
            or []
        )
        image_report = download_images(
            fetcher,
            image_urls,
            target / "images",
            referer=url,
        )

    elapsed_ms = int((time.monotonic() - started) * 1000)

    article = data["article"]
    comments_summary = {
        "site": comments.get("site"),
        "available": comments.get("available"),
        "error": comments.get("error"),
        "total": comments.get("total"),
        "totalitem": comments.get("totalitem"),
        "reply_total": comments.get("reply_total"),
        "reply_fetched": comments.get("reply_fetched"),
        "fetched": comments.get("fetched"),
        "comment_count_hint": comments.get("comment_count_hint"),
    }

    # JSON tổng hợp
    bundle = {
        "crawl": {
            "crawler": "vnexpress-raw-crawler",
            "version": __version__,
            "crawled_at": utc_now_iso(),
            "elapsed_ms": elapsed_ms,
            "options": {
                "get_comments": get_comments,
                "save_images": save_images,
                "max_comment_pages": max_comment_pages,
                "offline": fetch_info is None,
            },
        },
        **data,
        "comments_summary": comments_summary,
    }
    if category_info:
        bundle["category"] = category_info
    write_json(target / "article.json", bundle)

    # Metadata thô tách riêng
    write_json(
        target / "metadata.json",
        {
            "source": data["source"],
            "http": data["http"],
            "meta": data["meta"],
            "json_ld": data["json_ld"],
            "news_article": data["news_article"],
            "datalayer": data["datalayer"],
            "js_vars": data["js_vars"],
            "comments_config": data["comments_config"],
        },
    )

    write_json(target / "comments.json", comments)
    write_json(
        target / "links.json",
        {
            "article_links": article.get("links", []),
            "page_links": article.get("page_links", []),
        },
    )
    write_json(target / "images.json", article.get("images", []))
    write_json(target / "blocks.json", article.get("blocks", []))

    # Bản đọc nhanh
    text_parts = [article.get("title") or "", article.get("sapo") or "", article.get("text") or ""]
    write_text(target / "article.txt", "\n\n".join(p for p in text_parts if p).strip() + "\n")
    write_text(target / "article.md", article.get("markdown") or "")

    manifest = {
        "url": url,
        "final_url": data["source"].get("final_url") or url,
        "article_id": article_id,
        "title": title,
        "crawled_at": bundle["crawl"]["crawled_at"],
        "elapsed_ms": elapsed_ms,
        "output_dir": str(target),
        "article": {
            "authors": article.get("authors"),
            "published_at": article.get("published_at"),
            "modified_at": article.get("modified_at"),
            "tags": article.get("tags"),
            "stats": article.get("stats"),
        },
        "comments": comments_summary,
        "files": {
            "html": "page.html",
            "bundle": "article.json",
            "metadata": "metadata.json",
            "markdown": "article.md",
            "text": "article.txt",
            "blocks": "blocks.json",
            "links": "links.json",
            "images": "images.json",
            "comments": "comments.json",
        },
    }
    if category_info:
        manifest["category"] = category_info
    if save_images:
        manifest["downloaded_images"] = image_report
    write_json(target / "manifest.json", manifest)
    return manifest


def crawl_or_raise(url: str, **kwargs: Any) -> dict[str, Any]:
    try:
        return crawl(url, **kwargs)
    except FetchError as exc:
        raise SystemExit(f"Lỗi tải bài báo: {exc}") from exc
