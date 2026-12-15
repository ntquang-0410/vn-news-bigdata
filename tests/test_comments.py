"""Test parser/API bình luận bằng fetcher giả (không cần mạng)."""

from __future__ import annotations

import unittest
from urllib.parse import parse_qs, urlparse

from crawler.comments import fetch_comments


class FakeFetcher:
    def __init__(self, handler):
        self.handler = handler
        self.calls: list[str] = []

    def get_json(self, url: str, *, referer: str | None = None):
        self.calls.append(url)
        return self.handler(url, parse_qs(urlparse(url).query))


def _first(query: dict[str, list[str]], key: str) -> str:
    return (query.get(key) or [""])[0]


class CommentsTest(unittest.TestCase):
    def test_tuoirte_with_replies(self) -> None:
        def handler(url, q):
            if urlparse(url).netloc == "id.tuoitre.vn":
                if _first(q, "pageindex") == "1":
                    return {
                        "Success": True,
                        "Message": "Thành công",
                        "Data": (
                            '[{"id":"c1","parent_id":"0","content":"Gốc",'
                            '"sender_fullname":"A","sender_avatar":null,'
                            '"created_date":"2026-12-14T10:00:00",'
                            '"likes":2,"child_count":1,"child_comments":['
                            '{"id":"c2","parent_id":"c1","content":"Trả lời",'
                            '"sender_fullname":"B","child_count":0,'
                            '"child_comments":null}]}]'
                        ),
                    }
                return {"Success": True, "Data": "[]", "Message": "Thành công"}
            raise AssertionError(url)

        data = fetch_comments(
            FakeFetcher(handler),
            site_name="tuoitre",
            article_id="1001",
        )
        self.assertTrue(data["available"])
        self.assertEqual(data["fetched"], 1)
        self.assertEqual(data["reply_total"], 1)
        self.assertEqual(data["reply_fetched"], 1)
        root = data["normalized"][0]
        self.assertEqual(root["author"], "A")
        self.assertEqual(root["replies"][0]["content"], "Trả lời")

    def test_dantri_pagination_and_replies(self) -> None:
        def handler(url, q):
            if _first(q, "isReply") == "true":
                return {
                    "count": 100,
                    "items": [
                        {
                            "commentId": "r1",
                            "parentId": "c1",
                            "commentContent": "Phản hồi",
                            "createdDate": "2026-12-14T11:00:00",
                            "user": {"name": "B", "avatar": None},
                            "reactions": {"total": 1},
                            "replyCount": 0,
                        }
                    ],
                }
            return {
                "count": 1,
                "items": [
                    {
                        "commentId": "c1",
                        "parentId": None,
                        "commentContent": "Gốc",
                        "createdDate": "2026-12-14T10:00:00",
                        "user": {"name": "A", "avatar": None},
                        "reactions": {"total": 3},
                        "replyCount": 1,
                    }
                ],
            }

        data = fetch_comments(
            FakeFetcher(handler),
            site_name="dantri",
            article_id="2001",
        )
        self.assertTrue(data["available"])
        self.assertEqual(data["total"], 1)
        self.assertEqual(data["reply_fetched"], 1)
        self.assertEqual(len(data["normalized"][0]["replies"]), 1)
        # Có 1 request gốc + 1 request reply
        self.assertEqual(len(data["pages"]), 1)

    def test_vnexpress(self) -> None:
        def handler(url, q):
            offset = int(_first(q, "offset") or 0)
            if offset == 0:
                return {
                    "error": 0,
                    "data": {
                        "total": 1,
                        "totalitem": 3,
                        "items": [
                            {
                                "comment_id": 1,
                                "parent_id": 1,
                                "content": "Bình luận",
                                "full_name": "A",
                                "creation_time": 1797207309,
                                "userlike": 5,
                                "replys": {"total": 2},
                            }
                        ],
                    },
                }
            return {
                "error": 0,
                "data": {"total": 1, "totalitem": 3, "items": []},
            }

        data = fetch_comments(
            FakeFetcher(handler),
            site_name="vnexpress",
            article_id="5155533",
        )
        self.assertTrue(data["available"])
        self.assertEqual(data["reply_total"], 2)
        self.assertEqual(data["normalized"][0]["likes"], 5)
        self.assertIsNotNone(data["normalized"][0]["created_at"])

    def test_unknown_site(self) -> None:
        data = fetch_comments(
            FakeFetcher(lambda *_: {}),
            site_name="generic",
            article_id="1",
        )
        self.assertFalse(data["available"])
        self.assertIn("comments_not_supported", data["error"])


if __name__ == "__main__":
    unittest.main()
