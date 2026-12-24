# Nebula — Galaxy UI v0.2 (bản cập nhật cho Topic 3 v0.1)

## Phạm vi
- Dashboard Streamlit tại http://localhost:8501: Tổng quan, Tin tức thị trường và Giám sát hệ thống.
- Vẫn đọc output Kafka của Flink, không đổi schema, các topic, producer, SQL, logic tính SMA/VADER, dữ liệu hay xác minh.
- Giao diện mới sử dụng bảng màu Deep Space / Midnight Blue / Galaxy Purple / Nebula Violet / Cosmic Blue / Neon Cyan / Starlight.
- Trang Hệ thống truy vấn Kafka metadata và Flink REST GET /overview, /jobs/overview. Chỉ đọc, timeout ngắn, cache 10s; trạng thái lỗi hiển thị rõ ràng. Không quản lý job hay sửa topic, không giả lập tình trạng backend. Hai công cụ quản trị gốc vẫn khả dụng nếu cần.
- Demo vẫn được dán nhãn mô phỏng. Live không tự chuyển qua demo khi thiếu dữ liệu.

## Cài đặt đè lên thư mục topic3 hiện có (Windows PowerShell)

1. Lưu bản sao app/dashboard.py và Dockerfile hiện tại ra ngoài project, phòng khi muốn quay lại.
2. Giải nén ZIP cập nhật **vào đúng thư mục chứa docker-compose.yml**; chấp nhận ghi đè app/dashboard.py và Dockerfile. Kiểm tra .streamlit/config.toml và app/galaxy.css đều có mặt.
3. Docker phải đang chạy. Chỉ build và tạo lại dashboard:

```powershell
docker compose up -d --build --no-deps dashboard
docker compose ps
docker compose logs --tail 30 dashboard
```

4. Mở http://localhost:8501. Dùng sidebar chuyển trang. Nhấn Ctrl+F5 nếu trình duyệt vẫn hiển thị bản cũ.

Không chạy docker compose down -v hoặc khởi tạo lại job chỉ vì nâng cấp giao diện. Broker volumes được giữ nguyên; dashboard mới đọc lại các bản ghi còn có trong topic.
Nếu chưa có pipeline, chạy các bước README.md gốc: init-topics, sql-client (chỉ một lần nếu chưa có job RUNNING), producer demo; sau đó verify.

## File thay đổi
- app/dashboard.py – layout, chart, điều hướng, giám sát trạng thái đọc từ backend.
- app/galaxy.css – phong cách responsive Galaxy.
- .streamlit/config.toml – theme dark, cấu hình Streamlit.
- Dockerfile – thêm đúng một chỉ thị COPY để theme được đóng gói vào image.
- README_GALAXY.md – hướng dẫn này.

## Kiểm thử
- Unit tests nghiệp vụ bản gốc: 13/13 PASS.
- Streamlit AppTest với dữ liệu kiểm thử và phản hồi backend giả lập: tổng quan có dữ liệu, tin tức, giám sát, demo/live trống; không có exception.
- Kiểm tra qua Chromium kích thước 1440×1050 và 390×844 với fixture QA; không có lỗi thực thi ở các giao diện đã thử.
- Không kèm fixture/mock QA trong bản cập nhật. Chưa chạy lại Docker, Redpanda và Flink thật trên Windows của người dùng từ môi trường tạo file. Ảnh minh họa QA (nếu xem) là dữ liệu demo, không phải kết quả đầu tư hoặc vận hành thật.
