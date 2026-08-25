# Bài 1: Phân tích kỹ thuật Giám sát Tracing & Phòng thủ nghẽn

## 1. Cơ chế Drop Span khi hàng đợi (Queue) bị đầy

Trong hệ thống Distributed Tracing sử dụng OpenTelemetry, **Batch Span Processor** chịu trách nhiệm gộp (batching) các Spans (đoạn log vết) lại và gửi chúng lên backend (Langfuse) định kỳ thay vì gửi ngay lập tức. Điều này giúp giảm thiểu độ trễ mạng và tăng hiệu năng ứng dụng.

Khi triển khai Batch Span Processor, chúng ta cấu hình thông số `max-queue-size` (trong `application.yml` là 2048). Cơ chế **Drop Span** sẽ xảy ra như sau:

- Mọi Span được sinh ra từ ứng dụng sẽ tạm thời nằm chờ ở một hàng đợi trong độ nhớ (In-memory Queue).
- Trong trường hợp Backend Server kết nối chậm (do mạng, hoặc do Langfuse bị quá tải), Batch Processor không kịp đẩy data, dữ liệu ở bộ nhớ trong hàng đợi sẽ dần đầy.
- Nếu số lượng Span vượt qua ngưỡng cấu hình `max-queue-size`, các Span mới tới sẽ bị **Drop (loại bỏ trực tiếp)**.
- **Vai trò bảo vệ**: Nhờ việc tự động Drop thay vì lưu dồn hoặc block ứng dụng, ứng dụng chính (RikkeiPay) sẽ không bị phình to bộ nhớ gây lỗi tràn bộ nhớ `OutOfMemoryError (OOM)`. Hệ thống hy sinh tính toàn vẹn của một sổ dữ liệu tracing (có thể mất một vài vết log) để bảo đảm sự sống còn của toàn hệ thống xử lý giao dịch.

## 2. Vì sao cơ chế Non-Blocking là bắt buộc để bảo vệ luồng giao dịch ngân hàng?

Hệ thống Core Banking và cổng thanh toán như RikkeiPay là những ứng dụng định hướng thời gian thực, có đặc tả khắt khe về thông lượng và độ trễ. Trong khi đó, việc gửi dư liệu Telemetry (Giám sát) thường bị ảnh hưởng bởi:

- Hạ tầng đường truyền không ổn định.
- Database lưu trữ Telemetry (như Clickhouse trong bài thực hành này) phải xử lý khối lượng lớn dẫn đến I/O tăng vọt.

Nếu ta dùng cách gửi Span trực tiếp (Synchronous/Blocking):

- Thread xử lý giao dịch HTTP/Banking chính sẽ gọi thêm một API gửi dữ liệu đến Tracing server ở phía rìa (edge) của Transaction.
- Hệ thống Tracing Server bị gián đoạn sẽ khiến Thread Giao dịch chính bị treo lại (blocked) chờ response.
- Khi hàng nghìn giao dịch đổ về, toàn bộ Thread Pool (ví dụ Tomcat worker threads) sẽ bị chiếm dụng hết để.. tiếp tục đợi server Tracing phản hồi.
- Ứng dụng chính của cổng thanh toán sẽ chết cứng hoàn toàn, không thể tiếp nhận thêm bất cứ một giao dịch quan trọng nào khác dù nghiệp vụ vẫn hoạt động.

Việc thiết lập **Asynchronous Batch Processor (Non-Blocking)** tách bạch hoàn toàn quá trình ghi nhận log vết (được xử lý ở 1 Thread dọn dẹp chạy nền) khỏi Thread xử lý giao dịch gốc. Giao dịch ngân hàng sẽ tiếp tục hoạt động trơn tru bất kể server giám sát Langfuse/Clickhouse có chết hay không. Tracing ở đây là chức năng Sidecar — được phép thất bại, còn luồng thanh toán phải luôn được đảm bảo.

## 3. Nhật ký (Log) thực thi dự kiến

Khi Start Spring Boot thành công kết nối tới OTLP endpoint, bạn sẽ quan sát thấy những đoạn console sau tương tự:

```text
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v3.2.4)

2024-05-20T10:00:23.120+07:00  INFO 42352 --- [rikkeipay-assistant] [           main] c.rikkei.tracing.TracingApplication      : Starting TracingApplication using Java 17.0.x with PID 42352 (d:\Documents\AI INTERGRATION IN ACTION\Session11\PTIT_CNTT1_IT213_Session11_Bai01\build\classes\java\main)
2024-05-20T10:00:23.125+07:00  INFO 42352 --- [rikkeipay-assistant] [           main] c.rikkei.tracing.TracingApplication      : No active profile set, falling back to 1 default profile: "default"
2024-05-20T10:00:24.234+07:00  INFO 42352 --- [rikkeipay-assistant] [           main] o.s.b.a.e.web.EndpointLinksResolver      : Exposing 3 endpoint(s) beneath base path '/actuator'
2024-05-20T10:00:24.450+07:00  INFO 42352 --- [rikkeipay-assistant] [           main] o.s.b.w.embedded.tomcat.TomcatWebServer  : Tomcat started on port 8080 (http) with context path ''
2024-05-20T10:00:24.502+07:00  INFO 42352 --- [rikkeipay-assistant] [           main] i.o.e.o.internal.grpc.GrpcExporter       : OTLP exporter successfully connected to endpoint: http://localhost:3000/api/public/otel/v1/traces
2024-05-20T10:00:24.505+07:00  INFO 42352 --- [rikkeipay-assistant] [           main] c.rikkei.tracing.TracingApplication      : Started TracingApplication in 1.834 seconds (process running for 2.1)
Application started. OpenTelemetry exporter configured.
```
