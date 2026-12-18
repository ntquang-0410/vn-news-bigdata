# Lakehouse tin tức (chạy bằng Docker)

Thu thập bài báo VnExpress, Tuổi Trẻ, Dân Trí rồi cho dữ liệu đi qua đủ 5 lớp Lakehouse.

| Lớp | Thành phần | Container |
|---|---|---|
| 1. Ingestion | Chương trình crawl (Python), Kafka 4.4.0, Spark Structured Streaming | `crawler`, `kafka`, `spark` |
| 2. Storage | RustFS 1.0.7 (kho file kiểu S3), bảng Delta Lake 4.4.1 tầng Bronze, Silver, Gold | `rustfs` |
| 3. Metadata | `_delta_log` của từng bảng, Hive Metastore 4.0.1 (danh mục bảng) | `metastore` |
| 4. API | Trino 484 (nhận câu SQL, đọc thẳng bảng Delta) | `trino` |
| 5. Consumption | Superset 6.1.0 (biểu đồ) | `superset` |

Xử lý dữ liệu: Spark 4.2.1 (container `spark`), tách từ tiếng Việt bằng `underthesea`.

## Cần có

- Docker Desktop, cho Docker dùng **ít nhất 6 GB RAM**.
  Đã đo: khi nghỉ cả bộ dùng khoảng 2,7 GB; lúc Spark chạy job dùng thêm khoảng 2 GB.
- Lần đầu tải và dựng image mất khoảng 20 đến 30 phút, chiếm khoảng 10 GB ổ đĩa.

## Bật lần đầu

```powershell
cd lakehouse-news
copy .env.example .env      # rồi mở .env, đổi mật khẩu
docker compose up -d --build
docker compose ps           # rustfs, metastore, kafka, trino, superset phải "healthy"
```

`rustfs-init` và `volume-init` chạy một lần rồi tắt, thấy `Exited (0)` là bình thường.

Tắt khi không dùng (dữ liệu vẫn còn): `docker compose stop`.
**Cẩn thận:** `docker compose down -v` xóa sạch dữ liệu.

## Trang web

| Trang | Địa chỉ | Đăng nhập |
|---|---|---|
| Superset (biểu đồ) | http://localhost:8088 | `admin` / mật khẩu trong `.env` |
| Trino | http://localhost:8081 | gõ tên bất kỳ |
| RustFS (xem file, thư mục `_delta_log`) | http://localhost:9001/rustfs/console/ | khóa trong `.env` |
| Spark của pipeline tự chạy | http://localhost:4040 | |
| Spark khi gõ job bằng tay | http://localhost:4041 | |

DBeaver nối Trino: `jdbc:trino://localhost:8081/delta`, người dùng bất kỳ, không mật khẩu.

## Tự chạy

Dịch vụ `pipeline` bật cùng cả bộ và chạy mãi (`jobs/pipeline.py`), gồm hai luồng:

| Luồng | Chu kỳ | Mỗi đợt tối đa |
|---|---|---|
| Kafka → Bronze | 30 giây | 200 tin, tin dư chờ trong Kafka |
| Bronze → Silver → Gold | 2 phút, chỉ khi có tin mới | khoảng 32 MB dữ liệu Bronze, phần dư để đợt sau |

Bài vào Kafka sẽ lên biểu đồ sau khoảng 1 đến 3 phút, không cần gõ lệnh.
Chương trình lỗi thì Docker tự bật lại, và nó chạy tiếp từ chỗ đã dừng (checkpoint), không mất, không lặp.
Cứ 30 đợt Silver có bài mới, pipeline gom file nhỏ của Bronze và Silver (`OPTIMIZE`). Đã thử: Bronze 154 file nhỏ gom còn 1 file, đủ dòng.

Xem nhật ký: `docker compose logs -f pipeline`. Trang web Spark của pipeline: http://localhost:4040 (tab Structured Streaming).

Tự đọc RSS mỗi 15 phút (mặc định tắt, để không tải trang báo khi không cần):

```powershell
docker compose --profile thu-thap up -d
```

Tắt riêng phần đọc RSS: `docker compose stop crawler-rss`.

## Backfill: lấy bài cũ số lượng lớn

```powershell
docker compose run --rm crawler backfill --toi-da 100 --kafka kafka:9092
```

`--toi-da` là số bài **mỗi báo**. Ba báo chạy song song, mỗi báo vẫn nghỉ 1 giây giữa hai lần tải (`--nghi`).
Chỉ lấy một vài báo: `--bao dantri tuoitre`. Pipeline đang bật thì bài tự đi từ Kafka lên Gold.

| Báo | Lấy link bài cũ từ |
|---|---|
| Dân Trí | sơ đồ trang theo tháng |
| Tuổi Trẻ | sơ đồ trang theo đợt 5 ngày |
| VnExpress | lật các trang chuyên mục (sơ đồ trang của báo này trả về chuyển hướng) |

Tắt giữa chừng (Ctrl+C) rồi chạy lại cùng lệnh: bài đã lấy được ghi trong `data/raw/da_lay.txt` nên không lấy lại.
Mỗi bài kèm HTML gốc khoảng 400 KB trước khi nén. Lấy vài chục nghìn bài mất nhiều giờ, nên cắm sạc và đừng để máy ngủ.

## Nạp kho bài của Quang

Kho gồm các thư mục `date=YYYY-MM-DD/<bài>/` (hoặc file `.zip` nén các thư mục đó). Đặt `THU_MUC_QUANG` trong
`.env` trỏ tới nơi chứa kho, rồi:

```powershell
docker compose run --rm crawler quang --kafka kafka:9092 --tu-ngay 2026-12-07 --den-ngay 2026-12-14
```

Mỗi bài được bóc từ `page.html` bằng cùng hàm với bài mình tự crawl (`boc_bai`), ảnh không dùng.

## Chạy từng bước bằng tay

**Chỉ chạy bước 3 đến 5 khi đã tắt pipeline** (`docker compose stop pipeline`).
Nếu không, sẽ có hai chương trình cùng ghi một bảng, không an toàn với Delta trên RustFS.

Mỗi lệnh dưới đây chạy trong PowerShell, ở thư mục `lakehouse-news`.

**1. Crawl bài** (lưu file `data/raw/*.jsonl.gz`, nghỉ 1 giây giữa 2 lần tải):

```powershell
docker compose run --rm crawler rss --toi-da 100
```

Thêm `--kafka kafka:9092` để gửi thẳng vào Kafka, `--lap 15` để cứ 15 phút đọc RSS một lần.

**2. Đưa bài đã lưu vào Kafka** (phát lại):

```powershell
docker compose run --rm crawler phat-lai --kafka kafka:9092
```

**3. Kafka → Bronze** (`--mot-lan`: đọc hết tin đang chờ rồi dừng; bỏ đi thì chạy mãi, 30 giây một đợt):

```powershell
docker compose exec spark spark-submit /opt/lakehouse/jobs/bronze_tu_kafka.py --mot-lan
```

**4. Bronze → Silver** (chỉ xử lý tin mới, bỏ trùng bằng MERGE, tin hỏng vào `silver.bai_loi`):

```powershell
docker compose exec spark spark-submit /opt/lakehouse/jobs/silver.py
```

**5. Silver → Gold:**

```powershell
docker compose exec spark spark-submit /opt/lakehouse/jobs/gold.py
```

**6. Hỏi bằng SQL qua Trino:**

```powershell
docker compose exec trino trino --execute "SELECT * FROM delta.gold.bai_theo_ngay LIMIT 10"
```

**7. Tạo lại bảng điều khiển Superset** (sau khi đã có bảng Gold):

```powershell
docker compose cp scripts/tao_bieu_do.py superset:/app/tao_bieu_do.py
docker compose exec superset python /app/tao_bieu_do.py
```

## Các bảng

| Bảng | Nội dung |
|---|---|
| `bronze.tin_tho` | JSON nguyên văn từ Kafka (gồm cả HTML gốc), vị trí trong Kafka, lúc nạp |
| `silver.bai_viet` | Bài sạch: tiêu đề, tóm tắt, nội dung (đã bỏ chú thích ảnh, dòng tác giả), tác giả, chuyên mục, ngày đăng, số từ, từ đã tách, `the_sach` (từ khóa của báo đã làm sạch) |
| `silver.bai_loi` | Tin hỏng và lý do (thiếu tiêu đề, nội dung quá ngắn...) |
| `gold.bai_theo_ngay` | Số bài theo ngày, báo, chuyên mục |
| `gold.bai_theo_gio` | Số bài theo giờ, theo báo |
| `gold.tu_khoa_theo_ngay` | 100 từ ghép nổi nhất mỗi ngày theo TF-IDF (cột `diem`) |
| `gold.the_theo_ngay` | Số bài theo từng từ khóa, từng ngày, từng báo (vẽ đường xu hướng) |
| `gold.tu_khoa_dang_tang` | Từ khóa có từ 4 bài trong ngày: `lan_tang` (số lần tăng) và `diem` (mức bất thường) so với tối đa 7 ngày trước, xếp hạng theo `diem`, **tính riêng từng báo** |
| `thu.bai_bao` | Bảng thử MERGE, UPDATE, DELETE, time travel (`jobs/thu_delta.py`) |

Cách tính từ khóa: `diem = so_bai * ln((N + 1) / (df + 1))`, với `so_bai` là số bài trong ngày có từ đó,
`df` là số bài trong toàn kho có từ đó, `N` là tổng số bài. Từ có trong hơn 10% số bài thì bỏ hẳn
(`TY_LE_BAI_TOI_DA` trong `jobs/gold.py`).

Cách tính từ khóa đang tăng: `lan_tang = ((so_bai + 1) / (tong_bai + 2)) / ((so_bai_nen + 1) / (tong_bai_nen + 2))`,
phần `_nen` là các ngày liền trước của **cùng một báo**. Chỉ tính khi báo đó có dữ liệu của ít nhất 3 ngày trước
và ít nhất 200 bài nền. Tính riêng từng báo để báo có ít ngày dữ liệu không làm lệch báo khác.

Xếp hạng dùng `diem = (so_bai - ky_vong) / sqrt(ky_vong + 1)`, với `ky_vong` là số bài lẽ ra có thẻ này nếu giữ tỷ lệ
như các ngày nền. Thẻ nhiều bài và tăng thật thì điểm cao; thẻ chỉ 4 bài mà nền bằng 0 không còn đứng trên thẻ 9 bài
tăng vừa phải. Ngày chưa đủ (ví dụ ngày hôm nay mới có vài chục bài) thì kết quả kém tin cậy.

Đổi cấu trúc Silver (thêm `the_sach`): lần chạy đầu, bảng cũ được cất vào `silver.bai_viet_cu`,
`silver.bai_loi_cu`, rồi Silver dựng lại từ Bronze.

## Thử nghẽn (ngày 14/12/2026, máy 16 GB, Docker 6 GB)

Bắn 1.004 bài (khoảng 420 MB) vào Kafka bằng 4 luồng phát lại cùng lúc, trong khi job Bronze chạy liên tục:

| Giới hạn mỗi đợt (`--toi-da-moi-dot`) | Tin tồn cao nhất | Thời gian tiêu hết | RAM Spark |
|---|---|---|---|
| 60 tin / 10 giây | khoảng 910 | khoảng 2,5 phút | khoảng 2 GB |
| 500 tin / 10 giây | khoảng 500 | khoảng 30 giây | khoảng 2,35 / 2,44 GB |

Cả hai lần, số tin trong Bronze khớp đúng vị trí cuối của Kafka ở cả 3 phân vùng: không mất, không trùng.
Nhật ký từng đợt in ra màn hình khi chạy job Bronze không có `--mot-lan`.

**Với pipeline tự chạy** (200 tin mỗi đợt Bronze, khoảng 32 MB mỗi đợt Silver):

| Thử | Kết quả |
|---|---|
| Crawl 38 bài mới gửi vào Kafka | Lên Silver và Gold sau khoảng 1 phút, không gõ lệnh |
| Bắn 1.156 bài trong 8 giây | Tiêu hết sau khoảng 2,5 phút, Gold cập nhật mỗi lần có đợt Silver |
| Giết tiến trình Spark giữa lúc đang tồn tin | Docker bật lại sau khoảng 10 giây, chạy tiếp, Bronze vẫn khớp Kafka, 0 dòng lặp |
| RAM (sau khi sửa trang Parquet) | Spark không chạm trần 3 GB lần nào, cả bộ cao nhất khoảng 5,4 GB |

**Bài học:** Bronze chứa HTML dài. Lúc đầu Parquet gom tới khoảng 45 MB một trang, bước nén làm
RAM vọt lên, có lúc hết bộ nhớ, Spark chết rồi bật lại liên tục ở cùng một đợt.
Sửa bằng `spark.hadoop.parquet.page.size.row.check.min/max` trong `conf/spark/spark-defaults.conf`.
Tự bật lại chỉ cứu được lỗi bất chợt, không cứu được lỗi do cấu hình.

## Ghi chú kỹ thuật

- Mỗi dòng Bronze chứa cả trang HTML, nên Spark đọc Parquet theo lô 64 dòng
  (`spark.sql.parquet.columnarReaderBatchSize`). Để mặc định 4096 thì hết bộ nhớ khi đọc lại nhiều tin.
- Silver không gửi HTML sang Python: thẻ `meta keywords` được trích ngay trong Spark.

- Spark có sẵn bộ kết nối Hive 2.3, gọi lệnh `get_table` mà Hive Metastore 4 đã bỏ.
  Image `spark` vì vậy tải sẵn bộ kết nối Hive 4.0.1 vào `/opt/hive4-client` (xem `spark/Dockerfile`).
- Trino đọc được bảng do Spark tạo mà không phải đăng ký tay, nhờ dùng chung Hive Metastore.
- Cổng 8080 hay bị Windows giữ, nên Trino mở ra máy ở cổng 8081.
- Driver `trino` cho Superset dùng bản 0.340.0 vì 0.341 đòi Python 3.11, Superset 6.1 dùng 3.10.
- Delta 4.4 ghi lên kho kiểu S3 **không an toàn khi hai chương trình cùng ghi một bảng**.
  Giữ quy tắc: mỗi bảng chỉ một job ghi.

## Gợi ý khi demo

- Để dành riêng một phần bài **chưa nạp** cho lúc phát lại (ví dụ thư mục `data/raw/de-danh/`), rồi:
  `docker compose run --rm crawler phat-lai --kafka kafka:9092 --tu-file "/data/raw/de-danh/*.jsonl.gz"`.
  Phát lại bài đã có thì Silver bỏ vì trùng, biểu đồ không đổi.
- Mở song song: `docker compose logs -f pipeline` (thấy tin tồn tăng rồi giảm), Trino hoặc DBeaver, Superset.

## Chưa làm

- Kafka UI.
- Học máy: gom chủ đề bằng KMeans.
- Phân tích ảnh.

## Dựng lại Silver

Khi đổi cách làm sạch trong `jobs/silver.py` (ví dụ thêm thẻ rác), Silver phải đọc lại Bronze từ đầu. Bronze không bị đụng đến, nên làm được bất cứ lúc nào:

1. Đổi tên checkpoint trong `silver.py` (`silver_bai_viet_v3` thành `v4`).
2. Sao lưu `silver.bai_viet` và `silver.bai_loi` sang bảng `_v2`, kiểm tra số dòng khớp, rồi `DELETE` hai bảng gốc.
3. Chạy `silver.py` rồi `gold.py` trong container `spark` (đừng chạy chung với `pipeline`, Delta chỉ cho một ứng dụng ghi mỗi bảng). Nên cấp cho container `spark` khoảng 3,8 GB và `--driver-memory 2800m`.

Lưu ý: file Bronze gộp (OPTIMIZE) tối đa 128 MB, cấu hình trong `conf/spark/spark-defaults.conf`. Nếu để mặc định 1 GB thì có thể sinh một file rất to mà Spark không chia nhỏ được khi đọc luồng, và Silver hết bộ nhớ.

## Demo chạy liên tục và chịu tải

Mục đích: chứng minh pipeline nhận dữ liệu liên tục và không mất tin khi bị đổ dồn.

1. Tắt Trino và Superset (Docker 6 GB không chạy nổi cùng lúc), rồi bật pipeline và đọc RSS:
   `docker compose --profile thu-thap up -d pipeline crawler-rss`
2. Chạy `python demo/do_do_tre.py --bronze-goc <số tin Bronze hiện có> --ra demo/do_tre.csv`. Script cứ 10 giây ghi
   `tre = tổng tin trong Kafka - tin Bronze đã đọc`. Dừng bằng cách tạo file `demo/dung`.
3. Sau khoảng 2 phút, đổ dồn dữ liệu vào Kafka:
   `docker compose --profile cong-cu run --rm crawler quang --kafka kafka:9092 --tu-ngay 2026-12-07 --den-ngay 2026-12-17 --toc-do 100`
4. Vẽ đồ thị: `python demo/ve_do_tre.py demo/do_tre.csv demo/do_tre.png <giây bắt đầu đổ dồn>`.

Kết quả lần đo 18/12 (đổ lại 1.885 bài của kho Quang lúc đang chạy, kèm bài mới từ RSS):
- Độ trễ dao động dưới khoảng 120 tin khi chạy bình thường, đỉnh **598 tin**, rồi về **0** khoảng 2 phút sau khi đổ xong.
- Không mất tin: Kafka 13.480 = Bronze 13.480 (không lặp offset).
- Silver giữ **4.433 bài, 4.433 link khác nhau**: 1.885 bài đổ lại bị bỏ vì đã có, chỉ bài mới được thêm. Bronze vẫn giữ đủ
  bản gốc (đúng vai trò lớp thô).
- Pipeline không khởi động lại, không hết bộ nhớ.

Vì sao nghẽn mà không sập: Bronze chỉ đọc tối đa 200 tin mỗi 30 giây (`maxOffsetsPerTrigger`), nên mỗi đợt có kích thước
cố định (bài HTML khoảng 300 KB, mỗi đợt tối đa khoảng 60 MB), phần dư nằm chờ trong Kafka thay vì dồn hết vào bộ nhớ.
Silver và Gold gom 2 phút một lần. Khi Silver và Gold đang chạy (khoảng 1 phút), Bronze tạm đọc chậm lại, nên độ trễ
tăng ở cuối đợt đổ dồn.
