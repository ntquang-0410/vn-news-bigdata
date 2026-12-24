-- ============================================================
-- Lớp 3 & 4 — Azure Synapse Serverless SQL Catalog
-- Database : vn_news_lakehouse (UTF-8 collation cho tiếng Việt)
-- Storage  : https://ntquang0410.dfs.core.windows.net/lakehouse/
-- Chuẩn     : AGENTS.md mục 5.4 / 5.6 / 6.4
--
-- QUYỀN ĐỌC ADLS GEN2 (chạy 1 lần, không đặt secret thật trong file):
--   Cách A (khuyến nghị) — RBAC cho Synapse Managed Identity:
--     1. Trong Azure Portal, bật System-assigned Managed Identity cho Synapse workspace.
--     2. Vào Storage Account ntquang0410 -> Access control (IAM) -> Add role assignment
--        -> role "Storage Blob Data Contributor" (hoặc "Storage Blob Data Reader")
--        cho principal của Synapse workspace, phạm vi container lakehouse.
--     3. Nếu storage bật firewall, thêm Synapse workspace vào danh sách mạng được phép.
--     4. Với SQL login (ví dụ sqladminuser) dùng OPENROWSET trực tiếp URL bên dưới,
--        tạo server-level credential một lần trong master bằng login sysadmin:
--          CREATE CREDENTIAL [https://ntquang0410.dfs.core.windows.net/lakehouse]
--          WITH IDENTITY = 'Managed Identity';
--        (Entra ID user không cần bước này; SQL login cần credential khớp base URL container.)
--   Cách B — SAS token với MASTER KEY + DATABASE SCOPED CREDENTIAL:
--     Chạy trong database vn_news_lakehouse (hoặc master) bằng SQL admin:
--       IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys
--                      WHERE name = '##MS_DatabaseMasterKey##')
--           CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<mat-khau-manh>';
--       GO
--       CREATE DATABASE SCOPED CREDENTIAL lakehouse_sas
--       WITH IDENTITY = 'SHARED ACCESS SIGNATURE',
--            SECRET = '<sas-token-khong-dau-hoi>';
--       GO
--     Sau đó có thể tạo EXTERNAL DATA SOURCE trỏ tới container lakehouse
--     với CREDENTIAL = lakehouse_sas và truyền DATA_SOURCE='lakehouse_ds'
--     vào OPENROWSET nếu workspace không dùng Managed Identity.
--
-- LƯU Ý FINOPS: chỉ tạo 7 view Silver/Gold theo hợp đồng dữ liệu; KHÔNG tạo
-- view cho Bronze và KHÔNG expose cột HTML thô để tránh quét thừa dữ liệu.
-- ============================================================

IF DB_ID(N'vn_news_lakehouse') IS NULL
BEGIN
    CREATE DATABASE [vn_news_lakehouse]
        COLLATE Latin1_General_100_BIN2_UTF8;
END;
GO

USE [vn_news_lakehouse];
GO

-- Schemas tách riêng Metadata (Synapse Catalog) khỏi Storage (ADLS _delta_log/)
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'bronze')
    EXEC (N'CREATE SCHEMA [bronze]');
GO
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'silver')
    EXEC (N'CREATE SCHEMA [silver]');
GO
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'gold')
    EXEC (N'CREATE SCHEMA [gold]');
GO

-- ============================================================
-- SILVER LAYER — 4 bảng Delta sạch (NFC, UTC+7)
-- ============================================================

CREATE OR ALTER VIEW [silver].[articles] AS
SELECT
    [global_article_id],
    [source],
    [category_slug],
    [category_name],
    [title],
    [sapo],
    [text],
    [authors],
    [published_at_iso],
    [published_date],
    [word_count],
    [image_count],
    [comment_total],
    [reply_total],
    [thumbnail_url],
    [canonical_url],
    [crawled_at]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/silver/articles/', FORMAT = 'DELTA') AS [src];
GO

CREATE OR ALTER VIEW [silver].[article_images] AS
SELECT
    [global_article_id],
    [image_index],
    [src],
    [caption],
    [credit]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/silver/article_images/', FORMAT = 'DELTA') AS [src];
GO

CREATE OR ALTER VIEW [silver].[article_tags] AS
SELECT
    [global_article_id],
    [tag]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/silver/article_tags/', FORMAT = 'DELTA') AS [src];
GO

CREATE OR ALTER VIEW [silver].[article_comments] AS
SELECT
    [global_article_id],
    [comment_id],
    [author],
    [content],
    [likes],
    [parent_id],
    [reply_count],
    [created_at]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/silver/article_comments/', FORMAT = 'DELTA') AS [src];
GO

-- ============================================================
-- GOLD LAYER — 3 bảng BI/ML Marts
-- ============================================================

CREATE OR ALTER VIEW [gold].[daily_metrics] AS
SELECT
    [published_date],
    [source],
    [category_name],
    [article_count],
    [total_words],
    [total_comments],
    [total_replies]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/gold/daily_metrics/', FORMAT = 'DELTA') AS [src];
GO

CREATE OR ALTER VIEW [gold].[top_engagement] AS
SELECT
    [published_date],
    [source],
    [category_name],
    [global_article_id],
    [title],
    [canonical_url],
    [thumbnail_url],
    [comment_total],
    [reply_total],
    [engagement_score],
    [engagement_rank]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/gold/top_engagement/', FORMAT = 'DELTA') AS [src];
GO

CREATE OR ALTER VIEW [gold].[tfidf_keywords] AS
SELECT
    [global_article_id],
    [published_date],
    [source],
    [category_name],
    [keyword],
    [tfidf_score],
    [keyword_rank]
FROM OPENROWSET(BULK 'https://ntquang0410.dfs.core.windows.net/lakehouse/gold/tfidf_keywords/', FORMAT = 'DELTA') AS [src];
GO
