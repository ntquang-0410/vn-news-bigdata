"""CLI: python -m crawler <url> [options]"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import __version__
from .fetcher import Fetcher, FetchError
from .paths import DEFAULT_OUTPUT_DIR
from .pipeline import crawl


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="vnexpress-raw-crawler",
        description=(
            "Cào toàn bộ thông tin thô của bài báo VnExpress: metadata, JSON-LD, "
            "dataLayer, nội dung theo block, bảng, ảnh, link và bình luận."
        ),
    )
    parser.add_argument("urls", nargs="*", help="URL bài báo (có thể truyền nhiều URL)")
    parser.add_argument(
        "--url",
        dest="single_url",
        help="URL bài báo khi dùng kèm --html (chế độ offline)",
    )
    parser.add_argument(
        "--html",
        help="Đọc HTML từ file thay vì tải mạng (dùng để test/parse lại)",
    )
    parser.add_argument(
        "-o",
        "--out",
        default=DEFAULT_OUTPUT_DIR,
        help=f"Thư mục đầu ra (mặc định: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--no-comments",
        action="store_true",
        help="Không gọi API bình luận (API hiện chỉ hỗ trợ VnExpress)",
    )
    parser.add_argument(
        "--download-images",
        action="store_true",
        help="Tải ảnh trong bài về thư mục images/",
    )
    parser.add_argument(
        "--max-comment-pages",
        type=int,
        default=100,
        help="Giới hạn số trang bình luận (mặc định: 100)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="Timeout mỗi request, giây (mặc định: 30)",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.8,
        help="Khoảng nghỉ giữa các request, giây (mặc định: 0.8)",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Số lần retry khi lỗi mạng/5xx (mặc định: 3)",
    )
    parser.add_argument(
        "--proxy",
        help="Proxy dạng http://host:port",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Chỉ in kết quả JSON cuối cùng",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    return parser


def _print_summary(manifest: dict) -> None:
    article = manifest.get("article", {}) or {}
    stats = article.get("stats") or {}
    comments = manifest.get("comments") or {}
    print(f"  Bài viết : {manifest.get('title')}")
    print(f"  Article ID: {manifest.get('article_id')}")
    authors = ", ".join(article.get("authors") or []) or "(không rõ)"
    print(f"  Tác giả  : {authors}")
    published = (article.get("published_at") or {}).get("raw")
    print(f"  Xuất bản : {published}")
    print(
        "  Nội dung : {paragraphs} đoạn, {images} ảnh, {tables} bảng, {words} từ".format(
            paragraphs=stats.get("paragraphs", 0),
            images=stats.get("images", 0),
            tables=stats.get("tables", 0),
            words=stats.get("words", 0),
        )
    )
    print(f"  Bình luận: {comments.get('fetched')}/{comments.get('total')} (gốc)")
    if comments.get("reply_fetched") is not None:
        print(
            "             trả lời: "
            f"{comments.get('reply_fetched')}/{comments.get('reply_total')}"
        )
    if not comments.get("available") and comments.get("error"):
        hint = comments.get("comment_count_hint")
        suffix = f", gợi ý từ trang: {hint}" if hint is not None else ""
        print(f"             không lấy được ({comments['error']}{suffix})")
    print(f"  Thư mục  : {manifest.get('output_dir')}")
    print(f"  Thời gian: {manifest.get('elapsed_ms')} ms")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    urls = list(args.urls)
    offline_html = None
    if args.html:
        offline_html = Path(args.html).read_text(encoding="utf-8", errors="replace")
        if args.single_url:
            urls = [args.single_url]
        elif not urls:
            parser.error("--html cần đi kèm URL qua --url hoặc tham số vị trí")

    if not urls:
        parser.error("Cần ít nhất một URL bài báo")

    fetcher = Fetcher(
        timeout=args.timeout,
        retries=args.retries,
        delay=args.delay,
        proxy=args.proxy,
    )

    manifests: list[dict] = []
    failures: list[tuple[str, str]] = []

    for index, url in enumerate(urls, start=1):
        if not args.quiet:
            print(f"[{index}/{len(urls)}] {url}")
        try:
            manifest = crawl(
                url,
                out_root=args.out,
                fetcher=fetcher,
                html=offline_html,
                get_comments=not args.no_comments,
                save_images=args.download_images,
                max_comment_pages=args.max_comment_pages,
            )
        except (FetchError, OSError) as exc:
            failures.append((url, str(exc)))
            print(f"  LỖI: {exc}", file=sys.stderr)
            continue
        manifests.append(manifest)
        if not args.quiet:
            _print_summary(manifest)

    if args.quiet:
        print(json.dumps(manifests, ensure_ascii=False, indent=2))

    if failures:
        print(f"\n{len(failures)} URL thất bại:", file=sys.stderr)
        for url, error in failures:
            print(f"- {url}: {error}", file=sys.stderr)
        return 1
    return 0
