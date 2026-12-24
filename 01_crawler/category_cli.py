"""CLI cho category: xem cây category, liệt kê URL, cào hàng loạt."""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from .backpressure import BackpressureGate
from .categories import build_category_tree, discover_articles
from .fetcher import Fetcher, FetchError
from .local_state import LocalSeenStore
from .paths import DEFAULT_CATEGORIES_FILE, DEFAULT_OUTPUT_DIR, DEFAULT_STATE_DB
from .pipeline import crawl
from .utils import category_slug_from_url, slugify, utc_now_iso

HOMES = [
    "https://vnexpress.net/",
    "https://tuoitre.vn/",
    "https://dantri.com.vn/",
]


def _print_tree(node: dict, indent: int = 0) -> None:
    print("  " * indent + f"- {node['name']}  [{node.get('url')}]")
    for child in node.get("children") or []:
        _print_tree(child, indent + 1)


def _existing_dirs(out_root: Path, article_id: str) -> list[Path]:
    # Chỉ coi là đã cào xong khi có manifest.json (tránh bỏ qua bài bị dừng giữa chừng)
    return [
        path
        for path in sorted(out_root.glob(f"{article_id}_*"))
        if (path / "manifest.json").exists()
    ]


def cmd_tree(args: argparse.Namespace) -> int:
    fetcher = Fetcher(timeout=args.timeout, delay=args.delay)
    homes = args.homes or HOMES
    result = {"fetched_at": utc_now_iso(), "sites": []}
    for home in homes:
        print(f"Đọc category: {home}")
        tree = build_category_tree(
            home,
            fetcher=fetcher,
            include_children=not args.no_children,
            max_categories=args.max_categories,
        )
        result["sites"].append(tree)
        for category in tree["categories"]:
            _print_tree(category)
        print(
            f"  => {tree['total_categories']} category cấp 1, "
            f"{tree['total_urls']} URL category\n"
        )

    if not args.no_save:
        path = Path(args.out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Đã ghi: {path}")
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    fetcher = Fetcher(timeout=args.timeout, delay=args.delay)
    all_results = []
    for url in args.urls:
        page_limit = 0 if args.all else args.max_pages
        print(f"Quét URL bài viết: {url} (max_pages={page_limit or 'all'})")
        try:
            result = discover_articles(
                url,
                fetcher=fetcher,
                max_pages=page_limit,
                include_subcategories=not args.no_subcategories,
            )
        except FetchError as exc:
            print(f"  LỖI: {exc}", file=sys.stderr)
            continue
        all_results.append(result)
        print(
            f"  {result['count']} bài, {result['pages_fetched']} trang, "
            f"dừng: {result['stop_reason']}"
        )
        if args.urls_only:
            for item in result["articles"]:
                print(item["url"])
        else:
            for item in result["articles"][: args.preview]:
                print(f"  - {item['article_id']}  {item['title'][:70]}")

    if args.out and all_results:
        path = Path(args.out)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = all_results[0] if len(all_results) == 1 else all_results
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Đã ghi: {path}")
    return 0 if all_results else 1


def cmd_crawl(args: argparse.Namespace) -> int:
    rate_limit = max(0.0, float(getattr(args, "rps", 0.0) or 0.0))
    workers = max(1, int(getattr(args, "workers", 1) or 1))
    fetcher = Fetcher(
        timeout=args.timeout,
        retries=int(getattr(args, "retries", 3) or 3),
        delay=0.0 if rate_limit > 0 else args.delay,
        rate_limit=rate_limit,
    )
    out_root = Path(args.out)
    out_root.mkdir(parents=True, exist_ok=True)
    stop_file = Path(args.stop_file) if args.stop_file else out_root / ".stop_bulk"
    if stop_file.exists():
        print(f"Tìm thấy stop file {stop_file} — dừng trước khi bắt đầu.")
        return 0
    backpressure = BackpressureGate(out_root)
    if not backpressure.wait_until_allowed(stop_file=stop_file):
        print(f"Tìm thấy stop file {stop_file} — dừng trước khi bắt đầu.")
        return 0

    page_limit = 0 if args.all else args.max_pages
    result = discover_articles(
        args.url,
        fetcher=fetcher,
        max_pages=page_limit,
    )
    articles = result["articles"]
    if args.limit_articles > 0:
        articles = articles[: args.limit_articles]

    category_url = str(result["category"].get("url") or args.url)
    category_info = {
        "source": result["site"],
        "name": str(result["category"].get("name") or ""),
        "slug": category_slug_from_url(category_url, result["category"].get("name") or ""),
        "url": category_url,
    }
    category_dir = out_root / "categories" / (
        f"{result['site']}_{slugify(result['category']['name'], 50)}"
    )
    category_dir.mkdir(parents=True, exist_ok=True)
    (category_dir / "articles.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print(
        f"Category: {result['category']['name']} | {len(articles)} bài sẽ cào "
        f"({result['pages_fetched']} trang) | workers={workers} "
        f"rps/domain={rate_limit if rate_limit > 0 else 'legacy-delay'}"
    )

    manifests: list[dict] = []
    failures: list[dict] = []
    stopped = False
    print_lock = threading.Lock()

    # Lọc trước các bài đã cào xong (thư mục local còn manifest + SQLite state
    # để không cào lại bài đã upload Drive và bị xoá khỏi ổ tạm).
    completed_ids: set[str] = set()
    seen_store = LocalSeenStore(getattr(args, "state_db", None) or DEFAULT_STATE_DB)
    if args.skip_existing:
        try:
            with os.scandir(out_root) as entries:
                for entry in entries:
                    if entry.is_dir() and os.path.exists(
                        os.path.join(entry.path, "manifest.json")
                    ):
                        completed_ids.add(entry.name.split("_", 1)[0])
        except OSError:
            completed_ids = set()
        completed_ids.update(
            seen_store.seen_ids(item["article_id"] for item in articles)
        )

    pending: list[tuple[int, dict]] = []
    skipped = 0
    for index, item in enumerate(articles, start=1):
        article_id = item["article_id"]
        if args.skip_existing and article_id in completed_ids:
            skipped += 1
            continue
        pending.append((index, item))
    if skipped:
        print(f"Đã bỏ qua {skipped} bài đã cào xong (skip-existing), còn {len(pending)} bài cần cào.")

    def _run_one(index: int, item: dict) -> tuple[str, int, dict, Any]:
        if stop_file.exists():
            return "stopped", index, item, None
        if not backpressure.wait_until_allowed(stop_file=stop_file):
            return "stopped", index, item, None
        with print_lock:
            print(f"[{index}/{len(articles)}] START {item['title'][:60]} | {item['url']}", flush=True)
        try:
            manifest = crawl(
                item["url"],
                out_root=out_root,
                fetcher=fetcher,
                get_comments=not args.no_comments,
                save_images=args.download_images,
                max_comment_pages=args.max_comment_pages,
                category=category_info,
            )
            with print_lock:
                print(f"[{index}/{len(articles)}] DONE  {item['article_id']}", flush=True)
            return "ok", index, item, manifest
        except (FetchError, OSError) as exc:
            with print_lock:
                print(f"[{index}/{len(articles)}] LỖI: {exc}", file=sys.stderr, flush=True)
            return "error", index, item, str(exc)
        except Exception as exc:  # noqa: BLE001
            with print_lock:
                print(f"[{index}/{len(articles)}] LỖI không mong đợi: {exc}", file=sys.stderr, flush=True)
            return "error", index, item, str(exc)

    if workers <= 1:
        for index, item in pending:
            if stop_file.exists():
                print(f"Tìm thấy stop file {stop_file} — dừng sau {len(manifests)} bài đã cào.")
                stopped = True
                break
            status, _, _, payload = _run_one(index, item)
            if status == "ok":
                manifests.append(payload)
                seen_store.mark(
                    {
                        "article_id": item["article_id"],
                        "url": item["url"],
                        "source": result["site"],
                        "category_slug": category_info["slug"],
                        "category_name": category_info["name"],
                        "category_url": category_info["url"],
                    }
                )
            elif status == "error":
                failures.append({"url": item["url"], "error": payload})
            elif status == "stopped":
                stopped = True
                break
    else:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="crawl") as executor:
            futures = {}
            for index, item in pending:
                if stop_file.exists():
                    stopped = True
                    break
                futures[executor.submit(_run_one, index, item)] = (index, item)
            for future in as_completed(futures):
                index, item = futures[future]
                try:
                    status, _, _, payload = future.result()
                except Exception as exc:  # noqa: BLE001
                    status, payload = "error", str(exc)
                if status == "ok":
                    manifests.append(payload)
                    seen_store.mark(
                        {
                            "article_id": item["article_id"],
                            "url": item["url"],
                            "source": result["site"],
                            "category_slug": category_info["slug"],
                            "category_name": category_info["name"],
                            "category_url": category_info["url"],
                        }
                    )
                elif status == "error":
                    failures.append({"url": item["url"], "error": payload})
                elif status == "stopped":
                    stopped = True
                if stop_file.exists() and not stopped:
                    stopped = True
                    print(f"Tìm thấy stop file {stop_file} — huỷ các bài chưa chạy.")
                if stopped:
                    for pending_future in futures:
                        if not pending_future.done():
                            pending_future.cancel()

    bulk = {
        "category": result["category"],
        "site": result["site"],
        "crawled_at": utc_now_iso(),
        "article_count": len(articles),
        "crawled": len(manifests),
        "failed": len(failures),
        "workers": workers,
        "rps_per_domain": rate_limit,
        "manifests": manifests,
        "failures": failures,
    }
    (category_dir / "bulk_manifest.json").write_text(
        json.dumps(bulk, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    seen_store.close()
    print(
        f"Xong: {len(manifests)} thành công, {len(failures)} lỗi"
        + (" (đã dừng theo stop file)" if stopped else "")
        + f". Manifest: {category_dir / 'bulk_manifest.json'}"
    )
    return 0 if (not failures or stopped) else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="crawl_categories",
        description=(
            "Khám phá category và lấy toàn bộ URL bài viết của "
            "VnExpress / Tuổi Trẻ / Dân trí."
        ),
    )
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--delay", type=float, default=0.8)
    sub = parser.add_subparsers(dest="command", required=True)

    tree = sub.add_parser("tree", help="Đọc trang chủ và in cây category")
    tree.add_argument("homes", nargs="*", help="URL trang chủ (mặc định cả 3 site)")
    tree.add_argument("--no-children", action="store_true", help="Không lấy category con")
    tree.add_argument("--max-categories", type=int, default=0)
    tree.add_argument("-o", "--out", default=DEFAULT_CATEGORIES_FILE)
    tree.add_argument("--no-save", action="store_true")
    tree.set_defaults(func=cmd_tree)

    listing = sub.add_parser("list", help="Liệt kê toàn bộ URL bài viết trong category")
    listing.add_argument("urls", nargs="+", help="URL category")
    listing.add_argument("--max-pages", type=int, default=20)
    listing.add_argument("--all", action="store_true", help="Đi đến hết (chặn an toàn 500 trang)")
    listing.add_argument("--no-subcategories", action="store_true")
    listing.add_argument("--urls-only", action="store_true")
    listing.add_argument("--preview", type=int, default=10)
    listing.add_argument("-o", "--out", help="Ghi JSON kết quả")
    listing.set_defaults(func=cmd_list)

    bulk = sub.add_parser("crawl", help="Cào hàng loạt toàn bộ bài trong category")
    bulk.add_argument("url", help="URL category")
    bulk.add_argument("--max-pages", type=int, default=20)
    bulk.add_argument("--all", action="store_true")
    bulk.add_argument("--limit-articles", type=int, default=0)
    bulk.add_argument("--skip-existing", action="store_true")
    bulk.add_argument("--no-comments", action="store_true")
    bulk.add_argument("--download-images", action="store_true")
    bulk.add_argument("--max-comment-pages", type=int, default=100)
    bulk.add_argument(
        "--workers",
        type=int,
        default=int(os.getenv("CRAWL_WORKERS", "4")),
        help="Số luồng crawl bài đồng thời (mặc định 4)",
    )
    bulk.add_argument(
        "--rps",
        type=float,
        default=float(os.getenv("CRAWL_RPS", "1.0")),
        help="Giới hạn request/giây cho mỗi domain (mặc định 1.0; 0 = dùng --delay tuần tự)",
    )
    bulk.add_argument("--retries", type=int, default=3, help="Số lần retry khi 429/5xx/lỗi mạng")
    bulk.add_argument(
        "--state-db",
        default=os.getenv("CRAWL_STATE_DB", DEFAULT_STATE_DB),
        help=f"SQLite lưu article_id đã cào (mặc định: {DEFAULT_STATE_DB})",
    )
    bulk.add_argument(
        "--stop-file",
        default=os.getenv("BULK_STOP_FILE", ""),
        help="File cờ dừng (mặc định: <out>/.stop_bulk)",
    )
    bulk.add_argument("-o", "--out", default=DEFAULT_OUTPUT_DIR)
    bulk.set_defaults(func=cmd_crawl)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if getattr(args, "max_categories", None) == 0:
        args.max_categories = None
    return args.func(args)
