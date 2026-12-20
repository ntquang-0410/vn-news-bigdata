-- ============================================================
-- 6 truy vấn T-SQL demo Lớp 5 — chạy trên Azure Synapse Studio
-- Kết nối: Serverless SQL pool vn-new-synapse-ondemand
-- Database: vn_news_lakehouse (collation Latin1_General_100_BIN2_UTF8)
-- Quy ước: chỉ chọn cột cần thiết, không quét toàn bộ cột trên bảng
-- có cột HTML thô (Synapse Serverless tính phí theo dữ liệu quét).
-- ============================================================

USE [vn_news_lakehouse];
GO

-- ------------------------------------------------------------
-- 1) Kiểm tra 10 bài mới nhất vừa cào ở silver.articles
--    (chứng minh luồng --mode single / streaming đã vào Silver)
-- ------------------------------------------------------------
SELECT TOP (10)
    a.[global_article_id],
    a.[source],
    a.[category_slug],
    a.[category_name],
    a.[title],
    a.[published_at_iso],
    a.[published_date],
    a.[crawled_at],
    a.[word_count],
    a.[image_count],
    a.[comment_total],
    a.[reply_total],
    a.[thumbnail_url],
    a.[canonical_url]
FROM [silver].[articles] AS a
ORDER BY a.[crawled_at] DESC, a.[published_at_iso] DESC;
GO

-- ------------------------------------------------------------
-- 2) JOIN silver.articles + silver.article_images + silver.article_tags
--    cho bài mới nhất (chứng minh ELT đã tách bảng thành công)
-- ------------------------------------------------------------
DECLARE @latest_global_article_id NVARCHAR(200);

SELECT TOP (1)
    @latest_global_article_id = a.[global_article_id]
FROM [silver].[articles] AS a
ORDER BY a.[crawled_at] DESC, a.[published_at_iso] DESC;

SELECT
    a.[global_article_id],
    a.[source],
    a.[category_name],
    a.[title],
    a.[published_date],
    a.[comment_total],
    i.[image_index],
    i.[src] AS [image_url],
    i.[caption],
    i.[credit],
    t.[tag]
FROM [silver].[articles] AS a
LEFT JOIN [silver].[article_images] AS i
    ON i.[global_article_id] = a.[global_article_id]
LEFT JOIN [silver].[article_tags] AS t
    ON t.[global_article_id] = a.[global_article_id]
WHERE a.[global_article_id] = @latest_global_article_id
ORDER BY i.[image_index], t.[tag];
GO

-- ------------------------------------------------------------
-- 3) Xem bình luận của 1 bài báo cụ thể từ silver.article_comments
--    Ví dụ bài single đã kiểm chứng: vnexpress_5155533 (56 bình luận)
-- ------------------------------------------------------------
SELECT
    c.[global_article_id],
    c.[comment_id],
    c.[author],
    c.[content],
    c.[likes],
    c.[parent_id],
    c.[reply_count],
    c.[created_at]
FROM [silver].[article_comments] AS c
WHERE c.[global_article_id] = N'vnexpress_5155533'
ORDER BY c.[likes] DESC, c.[created_at] DESC;
GO

-- ------------------------------------------------------------
-- 4) Thống kê sản lượng bài & tương tác từ gold.daily_metrics
-- ------------------------------------------------------------
SELECT
    d.[published_date],
    d.[source],
    d.[category_name],
    d.[article_count],
    d.[total_words],
    d.[total_comments],
    d.[total_replies]
FROM [gold].[daily_metrics] AS d
ORDER BY d.[published_date] DESC, d.[total_comments] DESC, d.[article_count] DESC;
GO

-- ------------------------------------------------------------
-- 5) Top 10 bài viết tương tác cao nhất kèm thumbnail_url
--    từ gold.top_engagement (hiển thị ảnh trên Apache Superset)
-- ------------------------------------------------------------
SELECT TOP (10)
    e.[published_date],
    e.[source],
    e.[category_name],
    e.[engagement_rank],
    e.[global_article_id],
    e.[title],
    e.[comment_total],
    e.[reply_total],
    e.[engagement_score],
    e.[thumbnail_url],
    e.[canonical_url]
FROM [gold].[top_engagement] AS e
ORDER BY e.[engagement_score] DESC, e.[comment_total] DESC, e.[published_date] DESC;
GO

-- ------------------------------------------------------------
-- 6) Top 20 từ khóa tiếng Việt nổi bật từ gold.tfidf_keywords
--    (tổng hợp theo từ khóa đã tra ngược từ vocabulary)
-- ------------------------------------------------------------
SELECT TOP (20)
    k.[keyword],
    COUNT(*) AS [article_occurrences],
    CAST(SUM(k.[tfidf_score]) AS DECIMAL(18, 6)) AS [total_tfidf_score]
FROM [gold].[tfidf_keywords] AS k
GROUP BY k.[keyword]
ORDER BY [total_tfidf_score] DESC, [article_occurrences] DESC, k.[keyword] ASC;
GO
