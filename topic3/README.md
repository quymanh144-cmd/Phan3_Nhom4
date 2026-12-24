# Chủ đề 3 — Stock & News Monitor (v0.1)

Xây dựng hệ thống xử lý giá cổ phiếu gần thời gian thực kết hợp phân tích cảm xúc tin tức tài chính bằng Alpaca, Redpanda, Apache Flink và Streamlit.

Mục tiêu v0.1: chứng minh luồng dữ liệu chạy được với 5 cổ phiếu AAPL, MSFT, NVDA, AMZN, TSLA. Đây là các mã khảo sát kỹ thuật, không phải khuyến nghị mua/bán. Hệ thống không gửi bất kỳ lệnh nào tới Alpaca.

## 1. Kiến trúc

```text
                          (2 WebSocket độc lập)
Alpaca Stock Bars 1m --> producer.py --> Redpanda: stock-prices --+
Alpaca News -----------> VADER -------> Redpanda: market-news ---+--> Apache Flink SQL
                                                                  |   SMA20, SMA50
                                                                  |   nhãn và TB 10 tin
                                                                  v
                                           price-analytics, price-sma50, news-analytics
                                                                  |
                                                                  v
                                             Streamlit dashboard + CSV export
```

Chế độ demo sinh các bản tin với cùng cấu trúc nhưng luôn gắn mode=demo, feed=synthetic và một run_id riêng. Chế độ live dùng dữ liệu thật, không tự động chuyển sang demo khi lỗi. Tin có nhiều mã chỉ được đưa vào các mã thuộc vòng khảo sát; mỗi cặp (article_id, symbol) được giữ một lần trong phiên. Giá và tin được tách topic, cùng mã và run_id để trực quan song song; v0.1 **chưa** thực hiện JOIN event-time trong Flink hoặc sinh tín hiệu giao dịch. Dữ liệu tin có thể chỉ nhắc đến mã, không nhất thiết là tâm lý riêng của mã đó.

## 2. Chuẩn bị (Windows 11)

- Docker Desktop, dùng Linux containers / WSL2. Mở Docker Desktop, đợi Engine running.
- Giải nén project. Mở thư mục chứa `docker-compose.yml` trong VS Code, mở terminal PowerShell.
- Máy cần có Internet để tải image, package và connector. Khuyến nghị Docker được cấp tối thiểu khoảng 6 GB RAM.
- Kiểm tra: `docker --version`, `docker compose version`.
- Tạo cấu hình:

```powershell
Copy-Item .env.example .env
```

Không cần khóa Alpaca khi chạy demo. Không dán khóa ở đây hoặc commit .env.

## 3. Chạy bản demo

**Bước A: khởi động hạ tầng**

```powershell
docker compose up -d --build redpanda console jobmanager taskmanager dashboard
docker compose ps
docker compose run --rm init-topics
```

Truy cập:
- Redpanda Console: http://localhost:8080 — kiểm tra 5 topic.
- Flink Web UI: http://localhost:8081 — kiểm tra TaskManager có 4 slots.
- Nebula Web Terminal: http://localhost:8501. Trang tự làm mới mỗi giây; dữ liệu giá mới xuất hiện khi Alpaca có giao dịch.

Nếu chưa có TaskManager, chờ thêm hoặc xem `docker compose logs taskmanager`.

**Bước B: gửi Flink SQL job (chỉ một lần)**

```powershell
docker compose run --rm sql-client
```

Lệnh thực thi file flink/pipeline.sql. SQL client trả về Job ID; mở Flink UI xác nhận job RUNNING. Không chạy SQL client lần hai khi job cũ đang chạy (có thể gây output trùng).

**Bước C: tạo dữ liệu demo**

```powershell
docker compose run --rm producer demo
```

Mặc định 65 nến/mã, tăng tốc từ 1 phút/nến xuống 0,5 giây cho mỗi lượt 5 mã. Tin giả 13/mã. Dữ liệu số và nội dung tin hoàn toàn minh họa; mục đích là thử đường đi của message, không dùng để kết luận tài chính. Mở Streamlit chọn "Minh họa", chọn mã và run ID, đợi đủ 50 nến để thấy SMA50.

**Bước D: kiểm chứng kết quả thật của hệ thống demo**

Sau khi producer báo Demo finished, đợi tất cả output topic đã cập nhật, khoảng vài giây; chạy:

```powershell
docker compose run --rm --entrypoint python producer -m app.verify
```

Script đọc cả 5 topic, chọn demo run mới nhất, so sánh số bản ghi, tính lại SMA20/SMA50 và trung bình điểm 10 tin bằng Python, đối chiếu với kết quả Flink, kiểm tra nhãn cảm xúc. Nếu tất cả đúng, in PASS; không xem số liệu kỳ vọng là kết quả trước khi script chạy. Kỳ vọng 325 nến nguồn, 325 bản ghi giá + SMA20, 325 bản ghi SMA50, 65 tin nguồn và 65 tin đã xử lý. Nếu chạy demo với --bars khác 65, truyền cùng giá trị --bars vào verify. Chụp màn hình sau khi chạy thành công.

## 4. Chạy dữ liệu thật (live)

1. Đăng nhập Alpaca, tạo Paper API key/secret. Dán **trong file .env trên máy cá nhân**:
   ```dotenv
   APCA_API_KEY_ID=...
   APCA_API_SECRET_KEY=...
   ALPACA_FEED=iex
   ```
2. Giữ nguyên hạ tầng và Flink job đang RUNNING.
3. Mở terminal:
   ```powershell
   docker compose up -d --build dashboard producer
   ```
4. Chọn Live trong Streamlit. Để terminal producer chạy. Ctrl+C để dừng.
5. Basic plan có dữ liệu giá IEX giới hạn phạm vi; SIP có thể yêu cầu quyền trả phí. Giờ ngoài phiên hoặc không có giao dịch đủ điều kiện có thể thiếu nến. Tin xuất hiện không đều. Chưa có tin không có nghĩa neutral.
6. SMA20 cần tối thiểu 20 bar; SMA50 cần 50 bar trong cùng run_id, thường ít nhất khoảng 20 và 50 phút của phiên có giao dịch. Nến cập nhật khi phút đã kết thúc. Dashboard refresh mỗi 2s, điều này không biến giá thành dữ liệu 2s. Khi khởi động, producer đọc dữ liệu Alpaca trong 7 ngày gần nhất, gửi tối đa 1.500 nến mỗi mã và các bản tin qua Redpanda để Flink tính SMA và nhãn cảm xúc. Sau đó producer đăng ký WebSocket Alpaca để tiếp tục cập nhật. Xem tiến độ bằng `docker compose logs -f producer`.
7. Live mode phụ thuộc quyền News WebSocket và dữ liệu IEX của tài khoản. Nếu bị 401/403/406, kiểm tra khóa, quyền truy cập, kết nối đã sử dụng và log. Không chạy nhiều producer live cùng lúc.

## 5. Công thức và phương pháp

- VADER (Valence Aware Dictionary and sEntiment Reasoner) chấm headline + summary tiếng Anh. Điểm compound ∈ [-1,1]. Dùng package độc lập vaderSentiment thay cho nltk.sentiment.vader; cùng hướng từ điển VADER nhưng không khẳng định kết quả hai package giống hệt.
- >= 0,05: positive; <= -0,05: negative; còn lại neutral. Đây là ngưỡng phân lớp VADER thông dụng, khác điều kiện >0/<0 trong chiến lược tác giả.
- SMA(n) = trung bình n giá đóng cửa gần nhất; n=20,50. Đầu ra null trước khi đủ n mẫu. Do nến thưa có thể có gián đoạn, đây là SMA theo **số nến**, không cam kết cửa sổ đúng n phút đồng hồ.
- Trung bình cảm xúc: mean của tối đa 10 bài đã nhận gần nhất theo từng mã, có samples10. Không gán điểm 0 khi không có tin.
- Flink v0.1 dùng processing time nhằm xử lý ngay khi nhận dữ liệu. Producer lọc bar trùng/cũ trong phiên để đảm bảo thứ tự tăng dần theo mã. Tin sắp theo thứ tự nhận, thời gian xuất bản UTC giữ riêng. Phiên producer mới tách riêng để không trộn kết quả.
- Dashboard đọc **output của Flink**, không gọi Alpaca trực tiếp. Lưu lượng in-memory giới hạn 20.000 bản ghi/topic/session, có chức năng xuất CSV.

## 6. Phân biệt phần kế thừa và phần bổ sung

| Nội dung | Bài Shijun Ju (2025) | Bản nhóm v0.1 |
|---|---|---|
| Thu thập Alpaca | Historical news/bars được phát vào broker ở ví dụ trong bài | 2 WebSocket lấy bar 1 phút và news live; demo riêng |
| Message broker | Redpanda, ví dụ 2 broker | 1 broker cho máy sinh viên |
| Giá | SMA20/50 bằng Flink SQL | SMA20/50 đủ số nến, tách topic output |
| NLP | NLTK VADER | vaderSentiment, nhãn 3 loại, TB 10 tin |
| Liên kết | Join news/price event-time, tạo tín hiệu | Hiển thị đồng thời theo mã; JOIN có kiểm soát thời gian là bước tiếp theo |
| Giao dịch | Slack và Alpaca order handler | Không đặt lệnh |
| Giao diện | Redpanda, Flink UI, Alpaca | Thêm Streamlit, 5 mã và CSV |
| Kiểm thử | Quan sát topic và job | Verify tự động so sánh output với dữ liệu đầu vào |

Bài Trade Mamba (2024) cung cấp hướng dẫn tạo Paper API key, lấy bar và dùng WebSocket. Bản này dùng giao thức WebSocket trực tiếp của Alpaca thay vì SDK alpaca-py để chỉ triển khai các kênh cần thiết.

## 7. Gợi ý cấu trúc báo cáo (viết sau khi có kết quả chạy)

1. Giới thiệu đề tài: bối cảnh, mục tiêu, phạm vi 5 mã và dữ liệu 1 phút.
2. Cơ sở lý thuyết: streaming, Redpanda/Kafka, Apache Flink, sentiment, SMA, Streamlit; tổng quan bài báo.
3. Thiết kế và triển khai: kiến trúc, schema, topic, data producer, xử lý Flink SQL, dashboard, phân biệt phần kế thừa/cải tiến.
4. Thực nghiệm: mô tả môi trường, thời gian chạy, dữ liệu thật đã thu nhận, số bản ghi theo mã, tỷ lệ tin tích cực/tiêu cực/trung tính, ví dụ chuỗi giá-cảm xúc, ảnh Redpanda và Flink, kiểm chứng output. Tách kết quả test demo (synthetic) khỏi dữ liệu thật.
5. Kết luận và hạn chế: một broker, IEX không đại diện toàn thị trường, tin không đều, VADER không phải mô hình chuyên ngành tài chính, xử lý processing time và chưa kiểm thử tải/khả năng phục hồi. Hướng phát triển FinBERT, event-time windows, đánh giá ảnh hưởng có độ trễ và đối chiếu với dữ liệu giá.

Ghi nhận dữ liệu live: xuất CSV price/news từ Streamlit theo từng mã, ghi thời điểm thu thập (UTC), số nến, số bài báo (đếm article_id riêng khi tổng hợp toàn bộ 5 mã). Không kết luận nhân quả hay khả năng dự báo từ một phiên quan sát. Độ trễ lấy giá có thể tính ingested_ms - (timestamp_ms + 60000), chỉ với live bar; không phải độ trễ end-to-end dashboard. Kết quả end-to-end cần đặt thêm timestamp ở sink.

## 8. Kiểm thử và giới hạn v0.1

```powershell
# Nếu muốn chạy test không cần Docker, Python 3.11 là đủ:
python -m unittest discover -s tests -v
```

13 kiểm thử hàm chuẩn hóa/validation/dedup đã được chạy trong môi trường tạo project. Môi trường đó không có Docker daemon/CLI và không có khóa API, vì vậy chưa thử image build, SQL planner, kết nối Redpanda hay Alpaca và chưa có ảnh dashboard thực tế. Hãy chạy bước 3 trên máy và ghi nhận lỗi nếu có. Bản đồ kiến trúc và số mẫu kỳ vọng không phải kết quả thực nghiệm.

Hạn chế kỹ thuật: một broker; demo/live không ghi DB bền vững ngoài broker; dedup in-memory theo phiên; không có cơ chế backfill khi rớt mạng, không nhận bar sửa đổi (updatedBars) hoặc news update cùng ID; xử lý state theo processing time, checkpoint chưa được cấu hình lưu bền ngoài container. Không bảo đảm exactly-once toàn hệ thống. Không dùng làm hệ thống giao dịch thật. Khi reset, `docker compose down` chỉ dừng stack; `docker compose down -v` xóa toàn bộ dữ liệu topic, chỉ dùng khi thật sự muốn làm lại và đã xuất CSV.

## 9. Tài liệu tham khảo

- Shijun Ju (27/05/2025), Building a Real-Time Algorithmic Trading System with Apache Flink, Redpanda, and News Sentiment Analysis, Medium. https://medium.com/@jushijun/building-a-real-time-algorithmic-trading-system-with-apache-flink-redpanda-and-news-sentiment-e884081e3251
- Mã nguồn tham khảo tác giả: https://github.com/shj37/Algo-Trading-Sentiment-Analysis-Redpanda-Flink
- Trade Mamba (04/12/2024), The Ultimate Alpaca Markets Paper Trading Guide in Python, InsiderFinance Wire (PDF người dùng cung cấp).
- Alpaca Market Data API: https://docs.alpaca.markets/us/docs/about-market-data-api
- Alpaca Stock WebSocket: https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data
- Alpaca News WebSocket: https://docs.alpaca.markets/us/docs/streaming-real-time-news
- Flink 1.19 SQL Client: https://nightlies.apache.org/flink/flink-docs-release-1.19/docs/dev/table/sqlclient/
- Redpanda Docker Lab: https://docs.redpanda.com/labs/docker-compose/single-broker/

### Web terminal 1 giây

Sau khi tạo topic, gửi `docker compose run --rm sql-seconds` một lần nếu Flink chưa có job `topic3-stock-seconds` đang chạy. Job này chạy cùng `topic3-stock-news`.

Producer gom giao dịch Alpaca theo mã và giây UTC, tạo OHLCV, sau đó gửi tới Redpanda (`stock-seconds`). Flink tính SMA20 và SMA50 trên số nến có giao dịch, rồi terminal đọc kết quả từ `second-analytics` và `second-sma50`. Terminal tải nến 1 giây từ khoảng 45 phút trước mốc giá cuối gần nhất trong giờ giao dịch chính thức đến mốc giá mới nhất, kể cả giao dịch ngoài giờ nếu có. Khi chưa có nến giây của mã đang chọn, biểu đồ hiển thị lịch sử phút và ghi rõ khung thời gian tương ứng. Phần tin đọc kết quả phân loại cảm xúc từ `news-analytics`.
