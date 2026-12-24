# Hệ thống theo dõi giá cổ phiếu và phân tích cảm xúc tin tức tài chính

**Môn Phân tích dữ liệu tài chính quy mô lớn · Chủ đề 3 · Kiểm tra ngày 20/12/2026, giờ Việt Nam**

Hệ thống theo dõi Apple (AAPL), Microsoft (MSFT), NVIDIA (NVDA), Amazon (AMZN) và Tesla (TSLA). Giao diện chính tại [Streamlit](http://localhost:8501) dùng dữ liệu Alpaca. Kết quả bên dưới là ảnh chụp số liệu tại lần kiểm tra, có thể thay đổi khi nhận giao dịch hoặc bài báo mới.

## 1. Kiến trúc và trách nhiệm xử lý

```mermaid
flowchart LR
    R[Alpaca REST] --> P[Python Producer]
    W[Alpaca WebSocket] --> P
    P --> I[Redpanda đầu vào]
    I --> F[Apache Flink SQL]
    F --> O[Redpanda đầu ra]
    O --> C[Consumer Python]
    C --> S[Streamlit và biểu đồ Canvas]
    K[Lịch phiên Alpaca] --> P
    P --> V[Volume lịch phiên]
    V --> C
```

- `app/producer.py` xác thực Alpaca, lấy lịch sử, đăng ký luồng mới, chuẩn hóa dữ liệu, gom giao dịch thành nến giây và tính điểm VADER. `app/core.py` kiểm tra OHLCV và chuẩn hóa bài báo.
- Redpanda lưu sự kiện theo topic, sử dụng giao thức Kafka. Volume `redpanda-data` giữ dữ liệu qua các lần khởi động trong phạm vi chính sách lưu của broker.
- Ba tác vụ Flink SQL đọc topic nguồn và ghi topic kết quả. Giá, giao dịch và tin dùng trên Streamlit đều lấy từ đầu ra Flink. Consumer tại `app/terminal.py` đọc từ offset sớm nhất còn lưu, không tự commit, hợp nhất bản ghi và tạo khung 5 giây, 5 phút.
- `app/market.py` là điểm vào của Streamlit. Thành phần `app/terminal_web/chart/` vẽ biểu đồ Canvas, hỗ trợ xem chi tiết, kéo ngang, cuộn để thu phóng và nhấp đúp trở về giá mới nhất. Mặc định chọn AAPL và 1s. Năm thẻ giá nằm phía trên. SMA được giữ ở backend.
- Volume `market-calendar` chỉ lưu lịch ngày và giờ mở, đóng phiên. Producer ghi nguyên tử, dashboard gắn chỉ đọc. Giá tham chiếu lấy từ nến ngày đã qua Flink.

## 2. Nguồn dữ liệu và thời gian

| Nguồn | Cách dùng |
|---|---|
| `https://data.alpaca.markets/v2/stocks/bars` | Nến 1Min trong 7 ngày, tối đa 1.500 nến mỗi mã lúc khởi động. Nến 1Day trong 365 ngày, giá raw. Đồng bộ lại ngày đã qua trong khoảng 10 ngày mỗi giờ sau lần tải thành công. |
| `https://data.alpaca.markets/v2/stocks/trades` | Giao dịch từ khoảng 45 phút trước mốc phút chính gần nhất tìm thấy trong khoảng 09:30–16:00 New York đến thời điểm truy vấn có trừ khoảng chờ. Nạp tối đa 500 tick gần nhất mỗi mã vào luồng biểu đồ lịch sử, dùng tất cả giao dịch nhận được trong cửa sổ để gom nến giây. |
| `wss://stream.data.alpaca.markets/v2/iex` | Feed IEX được dùng trong lần kiểm tra. Đăng ký trades, bars, dailyBars. Khi đăng ký lại, producer yêu cầu bù giao dịch và nến phút qua REST. |
| `https://data.alpaca.markets/v1beta1/news` | Khởi tạo cửa sổ 7 ngày, phân trang 50 tin. Sau mỗi lượt đồng bộ thành công, kiểm tra lại với khoảng chồng 20 phút, nghỉ 120 giây giữa các lượt. |
| `wss://stream.data.alpaca.markets/v1beta1/news` | Nhận bài mới liên quan đến 5 mã. |
| `GET /v2/calendar` trên máy chủ Alpaca paper-api hoặc api | Tải lịch từ 45 ngày trước đến 14 ngày sau, làm mới mỗi 6 giờ, thử lại sau 5 phút nếu lỗi. Dùng múi giờ America/New_York, kể cả giờ mùa hè và phiên đóng sớm. |

Lịch phiên và ngày của nến ngày được xác định theo New York. Giờ trên thẻ, tin và các khung nội ngày hiển thị theo Asia/Ho_Chi_Minh. Nhãn 1D là ngày giao dịch Mỹ. Ngoài phiên, thẻ hiển thị giá và giờ bản ghi gần nhất, có thể gồm giao dịch ngoài giờ. IEX chỉ phản ánh nguồn giao dịch mà tài khoản nhận được.

Tài liệu nguồn gồm [giao dịch trực tiếp](https://docs.alpaca.markets/us/docs/real-time-stock-pricing-data), [nến lịch sử](https://docs.alpaca.markets/us/reference/stockbars), [tin tức](https://docs.alpaca.markets/us/reference/news-3) và [quy tắc tổng hợp của Alpaca](https://docs.alpaca.markets/us/docs/market-data-faq).

## 3. Mười topic Redpanda và ba tác vụ Flink

| Tác vụ và tệp SQL | Đầu vào | Đầu ra | Xử lý |
|---|---|---|---|
| topic3-stock-news · `flink/pipeline.sql` | stock-prices | price-analytics, price-sma50 | Giữ OHLCV phút, đếm số mẫu, tính SMA20 và SMA50 theo hai nhánh |
| topic3-stock-news | market-news | news-analytics | Áp ngưỡng VADER, đếm và tính trung bình tối đa 10 tin vừa xử lý |
| topic3-stock-seconds · `flink/seconds.sql` | stock-seconds | second-analytics, second-sma50 | Giữ OHLCV giây, tính SMA20 và SMA50 |
| topic3-chart-events · `flink/chart.sql` | chart-events | chart-analytics | Chọn tick và 1d có giá đóng dương, khối lượng không âm |

Mỗi topic có một phân vùng và một bản sao trong cấu hình cục bộ. Hai cửa sổ SMA dùng 20 hoặc 50 hàng gần nhất, phân theo run_id và mã, xếp theo thời gian xử lý Flink. SMA(N) = tổng giá đóng N nến / N, trả NULL khi thiếu mẫu. Producer sắp nến theo thời gian sự kiện trước khi gửi. Khoảng trống giao dịch không được bù bằng giá giả. Cửa sổ SMA tính theo số nến, không bảo đảm độ dài đúng N giây lịch. Khi đổi run_id, cửa sổ được tính lại từ lịch sử của lần chạy mới.

## 4. Giá, phiên tham chiếu và phương pháp gom nến

Thẻ chọn bản ghi có thời điểm mới nhất giữa tick, nến giây và nến phút. Gọi D là ngày của giá đó ở New York. Tìm D trong lịch giao dịch Alpaca, lấy ngày giao dịch đứng ngay trước D, kể cả khi giữa hai phiên có cuối tuần hoặc ngày lễ. Lấy giá đóng nến ngày từ feed tương ứng của ngày trước làm C. Nếu thiếu lịch, thiếu đúng ngày tham chiếu hoặc C không dương, thẻ hiển thị dấu gạch ngang. Khi mở trang vào cuối tuần, mốc D vẫn là ngày của giá đang hiển thị.

**Biến động (%) = (P / C − 1) × 100**, với P là giá mới nhất trước khi làm tròn hiển thị. Ví dụ AAPL ngày 18/12/2026 theo New York có P = 337,56 USD và C ngày 17/12 = 328,68 USD, cho kết quả +2,70%.

- **Tick** thể hiện từng giao dịch bằng đường giá và khối lượng. Khóa chống trùng gồm mã, giây, sàn và ID giao dịch.
- **1s** dùng giây phát sinh giao dịch. Các giao dịch cùng mã, cùng giây được khử trùng theo sàn và ID, rồi sắp theo thời điểm UTC đến phần lẻ giây, dùng ID để phân giải thời điểm bằng nhau.
- **5s** gộp nến 1s và **5m** gộp nến 1m từ đầu ra Flink. Với độ dài B mili giây, mốc bắt đầu là floor(timestamp_ms / B) × B. Khoảng bao gồm đầu và loại cuối. Consumer chỉ giữ một bản ghi cho mỗi mã và mốc nến, ưu tiên thời điểm tiếp nhận mới hơn.
- **1m và 1D** dùng nến Alpaca. Nhà cung cấp có quy tắc riêng theo điều kiện giao dịch, vì vậy có thể khác phép cộng mọi tick. Nến ngày đang giao dịch có thể thay đổi.
- Khi gom nhóm, mở = giá đầu, cao = giá lớn nhất, thấp = giá nhỏ nhất, đóng = giá cuối, khối lượng = tổng khối lượng. Khi gom từ nến con, dùng lần lượt mở đầu tiên, cao nhất, thấp nhất và đóng cuối cùng. Chỉ tạo nhóm có dữ liệu. Nhóm đang diễn ra và nhóm ở biên lịch sử có thể thiếu một phần dữ liệu.

## 5. Cảm xúc tài chính trong 7 ngày

Với từng bài, producer nối tiêu đề và tóm tắt có sẵn, bỏ văn bản rỗng, gọi VADER và lấy điểm compound trong [−1, 1]. Mỗi mã liên quan có một bản ghi. Khóa duy nhất ở giao diện là cặp (symbol, article_id). Mỗi lần làm mới, hệ thống loại bài đăng trước T − 168 giờ và bỏ qua bài có giờ đăng sau T. T là thời điểm lấy dữ liệu hiển thị. Nguồn thời gian là created_at của bài, không phải thời điểm nạp lại lịch sử.

Flink gán nhãn tích cực khi điểm ≥ 0,05, tiêu cực khi điểm ≤ −0,05 và trung tính khi điểm nằm giữa hai ngưỡng. Streamlit sắp xếp bài theo giờ đăng giảm dần, hiển thị 10 bài đầu, mỗi lần bấm **Xem thêm** mở thêm tối đa 10 bài. Tiêu đề dẫn đến bài gốc khi có URL HTTP hoặc HTTPS hợp lệ.

Với N bài hợp lệ của mã đang chọn và nᵢ bài thuộc nhóm i, tỷ lệ nhóm là 100 × nᵢ / N. Điểm trung bình bằng tổng điểm compound chia N. Ba thanh ngang minh họa tỷ lệ và số mẫu. Bộ lọc chỉ thay đổi danh sách. Thống kê dùng toàn bộ cửa sổ, độc lập với trung bình 10 bài của Flink. Khi N = 0, điểm trung bình hiển thị dấu gạch ngang. VADER đánh giá cách diễn đạt văn bản tiếng Anh, chưa được đánh giá độ chính xác trên tập tin tài chính có gán nhãn của đề tài.

## 6. Kết quả kiểm tra và giới hạn

Kiểm tra tại máy triển khai ngày 20/12/2026 giờ Việt Nam, ngoài phiên chính Mỹ.

- Docker Compose kiểm tra cấu hình thành công. Redpanda healthy, 10 topic có mặt, 3 job RUNNING, Streamlit trả về ok. Alpaca xác nhận đăng ký giao dịch, nến phút và tin cho cả 5 mã.
- Lần chạy `eb31c0982696` có 7.669 bản ghi stock-seconds và cùng số lượng ở từng đầu ra giây, 7.500 bản ghi stock-prices và cùng số lượng ở từng đầu ra phút. Có 94 bản ghi market-news và 94 news-analytics. Đã đối chiếu ID, mã, điểm và nhãn. Các số này là lịch sử đã nạp trong lần chạy, không phải tốc độ giao dịch.
- 13/13 unit test có sẵn đạt. Kiểm tra bổ sung trên dữ liệu đã xử lý cho thấy đủ 30 tổ hợp 5 mã × 6 khung, OHLCV khung 5s và 5m khớp khi tính lại từ nến con, SMA20/50 giây mới nhất khớp trên cả 5 mã.
- Kiểm tra biệt lập bao gồm giao dịch trùng và đảo thứ tự, giây trống, cuối tuần, lễ Tạ ơn Mỹ, thiếu giá tham chiếu, hai biên ±0,05, cửa sổ 168 giờ với 81 mẫu, bài hết hạn và bài có thời gian tương lai. Dữ liệu kiểm thử chỉ tồn tại trong tiến trình kiểm tra.
- Chrome đã thử chọn 6 khung, chuyển 5 mã, kéo, thu phóng và giữ vị trí sau khi làm mới. Danh sách AAPL tăng từ 10 lên 20 liên kết khi bấm Xem thêm. Bảng giá cũ đã bỏ khỏi trang chính.

| Mã | Tổng bài | Tích cực | Trung tính | Tiêu cực | Điểm trung bình |
|---|---:|---:|---:|---:|---:|
| AAPL | 21 | 12 | 6 | 3 | +0,245 |
| MSFT | 19 | 13 | 1 | 5 | +0,269 |
| NVDA | 19 | 6 | 8 | 5 | +0,007 |
| AMZN | 21 | 17 | 2 | 2 | +0,410 |
| TSLA | 14 | 9 | 3 | 2 | +0,296 |

**Chu kỳ và độ trễ.** Streamlit yêu cầu chạy lại vùng dữ liệu mỗi giây khi trang mở. Producer chờ khoảng 1,5 giây sau cuối giây sự kiện trước khi chốt nến 1s, còn phụ thuộc vòng đọc socket. Tick có thể đến trước nến. Thời gian mạng, hàng đợi, Flink và kết xuất tiếp tục ảnh hưởng độ trễ. Chưa đo độ trễ đầu cuối khi thị trường mở. Giao dịch đến sau khi chốt giây không được dùng để sửa lại nến đã phát. REST bù khoảng ngắt kết nối trong phạm vi API cho phép. Biểu đồ gửi tối đa 360 điểm cuối mỗi khung. Khởi động lại phải chờ đọc lịch sử. Các con số thử nghiệm không chứng minh khả năng chịu tải giờ cao điểm hay khôi phục mọi sự kiện bị mất.

## 7. Chạy từ đầu bằng PowerShell

Mở Docker Desktop, đứng tại thư mục `topic3` chứa docker-compose.yml. Cần có tệp .env với APCA_API_KEY_ID, APCA_API_SECRET_KEY và ALPACA_FEED phù hợp. Giữ thông tin xác thực ở máy cục bộ.

```powershell
docker compose config --quiet
docker compose build jobmanager dashboard
docker compose up -d redpanda console jobmanager taskmanager
docker compose run --rm init-topics
Invoke-RestMethod http://localhost:8081/overview
```

Khi JobManager sẵn sàng và TaskManager đã đăng ký, chỉ gửi các job còn thiếu. Kiểm tra lại danh sách nếu SQL client in lỗi.

```powershell
$jobsUrl = 'http://localhost:8081/jobs/overview'
$jobs = [ordered]@{
    'topic3-stock-news' = 'sql-client'
    'topic3-stock-seconds' = 'sql-seconds'
    'topic3-chart-events' = 'sql-chart'
}
foreach ($name in $jobs.Keys) {
    $running = (Invoke-RestMethod $jobsUrl).jobs
    if ($running | Where-Object { $_.name -eq $name -and $_.state -in @('RUNNING','CREATED','INITIALIZING','RESTARTING') }) {
        continue
    }
    $service = $jobs[$name]
    docker compose run --rm --no-deps $service
}
(Invoke-RestMethod $jobsUrl).jobs | Select-Object name,state
docker compose up -d --no-build producer dashboard
docker compose ps
docker compose logs --tail 20 producer
docker compose exec -T redpanda rpk topic list -X brokers=localhost:9092
Invoke-RestMethod http://localhost:8501/_stcore/health
python -B -m unittest discover -s tests
```

Lệnh unit test cuối dùng Python trên máy chủ. Có thể xem [Redpanda Console](http://localhost:8080), [Flink](http://localhost:8081) và [Streamlit](http://localhost:8501). Để tạm dừng và giữ các volume, dùng `docker compose stop producer dashboard taskmanager jobmanager console redpanda`. Khi chạy lại, kiểm tra trạng thái job theo trình tự trên.
