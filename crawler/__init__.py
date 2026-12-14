"""Bộ cào dữ liệu bài báo VnExpress (raw extraction).

Gói này tách riêng 4 việc:
- fetcher: tải HTML/JSON với retry, lưu thông tin HTTP
- extractor: bóc toàn bộ metadata + nội dung bài viết
- comments: lấy bình luận qua API công khai của VnExpress
- pipeline: ghép các bước và ghi artifact ra đĩa
"""

__version__ = "1.0.0"
