# 🚀 Kafka Message Queue Demo - Laravel

## Mục tiêu
Demo để hiểu **bản chất** cách Kafka hoạt động trong Laravel, bao gồm **chuỗi xử lý đơn hàng + thanh toán + thông báo**.

---

## 📐 Kiến trúc - Event Chain Pattern

```
┌──────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│  User    │────>│  Producer    │────>│  Kafka       │────>│  Order       │
│  (Web)   │     │  (Controller)│     │  topic:      │     │  Consumer    │
└──────────┘     └──────────────┘     │  orders      │     └──────┬───────┘
                                      └──────────────┘            │
                                                                  ▼
                                      ┌──────────────┐     ┌──────────────┐
                                      │  Kafka       │<────│  Producer    │
                                      │  topic:      │     │  (trong      │
                                      │  payments    │     │  Consumer)   │
                                      └──────┬───────┘     └──────────────┘
                                             │
                                             ▼
                                      ┌──────────────┐
                                      │  Payment     │
                                      │  Consumer    │
                                      └──────┬───────┘
                                             │
                                   ┌─────────┴─────────┐
                                   ▼                   ▼
                            ✅ Thành công         ❌ Thất bại
                                   │                   │
                                   ▼                   ▼
                            topic:              topic:
                            notifications       payment-failed
                                   │              (DLQ/Retry)
                                   ▼
                            ┌──────────────┐
                            │ Notification │
                            │ Consumer     │
                            │ (Email,SMS)  │
                            └──────────────┘
```

## 🔑 Khái niệm cốt lõi

### 1. Broker
- **Kafka Broker** = Server chứa và phân phối message
- Giống như "bưu điện" - nhận thư từ người gửi, lưu trữ, và giao cho người nhận

### 2. Topic
- **Topic** = "Hộp thư" phân loại message
- VD: topic `orders` chứa message về đơn hàng, topic `emails` chứa message về email
- Mỗi topic có thể chia thành nhiều **Partition**

### 3. Partition
- **Partition** = Chia nhỏ topic để xử lý song song
- Message trong 1 partition được **sắp xếp theo thứ tự** (ordered)
- Kafka dùng **Key** để quyết định message vào partition nào

### 4. Producer
- **Producer** = Người gửi message vào Kafka
- Trong demo: `OrderController` là Producer
- Producer gửi message vào 1 Topic cụ thể

### 5. Consumer
- **Consumer** = Người nhận message từ Kafka  
- Trong demo: `KafkaConsumeCommand` là Consumer
- Consumer **poll** (chủ động hỏi) Kafka để lấy message

### 6. Consumer Group
- **Consumer Group** = Nhóm consumer cùng xử lý 1 topic
- Kafka đảm bảo mỗi message chỉ được **1 consumer trong group** xử lý
- Muốn xử lý nhanh hơn? → Thêm consumer vào group!

### 7. Offset
- **Offset** = Vị trí đọc message (như bookmark trong sách)
- Consumer biết đã đọc đến message thứ mấy
- Nếu consumer crash → restart → đọc lại từ offset cuối cùng

---

## 🛠️ Cài đặt & Chạy

### Bước 1: Cài đặt PHP extension `rdkafka`

**Windows:**
1. Tải `php_rdkafka.dll` từ https://pecl.php.net/package/rdkafka
2. Copy vào thư mục `ext/` của PHP
3. Thêm `extension=rdkafka` vào `php.ini`

**macOS:**
```bash
pecl install rdkafka
```

**Linux (Ubuntu/Debian):**
```bash
sudo apt-get install librdkafka-dev
pecl install rdkafka
```

**Docker (khuyến nghị):**
Đã được cấu hình sẵn nếu dùng Laravel Sail.

### Bước 2: Khởi động Kafka bằng Docker

```bash
docker-compose up -d
```

Lệnh này sẽ khởi động:
- **Zookeeper** (port 2181) - Quản lý Kafka cluster
- **Kafka Broker** (port 9092) - Server message queue
- **Kafka UI** (port 8080) - Giao diện web xem Kafka

### Bước 3: Chạy Laravel

```bash
php artisan serve
```

Truy cập: http://localhost:8000/kafka-demo

### Bước 4: Chạy Consumer (mở 3 terminal MỚI)

**Terminal 1 - Order Consumer:**
```bash
php artisan kafka:consume
```
→ Nhận đơn hàng từ topic "orders" → Gửi yêu cầu thanh toán vào topic "payments"

**Terminal 2 - Payment Consumer:**
```bash
php artisan kafka:consume-payments
```
→ Nhận yêu cầu từ topic "payments" → Xử lý thanh toán → Gửi kết quả vào topic "notifications"

**Terminal 3 - Notification Consumer:**
```bash
php artisan kafka:consume-notifications
```
→ Nhận thông báo từ topic "notifications" → Gửi email, SMS (giả lập)

### Bước 5: Test

1. Mở trình duyệt: http://localhost:8000/kafka-demo
2. Điền thông tin đơn hàng → Click "Gửi"
3. Xem Consumer terminal → Message sẽ hiện ra!
4. Mở Kafka UI: http://localhost:8080 → Xem topics, messages

---

## 📁 Cấu trúc files

```
app/
├── Console/Commands/
│   ├── KafkaConsumeCommand.php              # Consumer #1: Xử lý đơn hàng
│   ├── KafkaConsumePaymentsCommand.php      # Consumer #2: Xử lý thanh toán
│   └── KafkaConsumeNotificationsCommand.php # Consumer #3: Gửi thông báo
├── Http/Controllers/
│   └── OrderController.php                  # Producer: Gửi đơn hàng vào Kafka
├── Services/
│   ├── KafkaProducerService.php             # Service gửi message vào Kafka
│   ├── KafkaConsumerService.php             # Service nhận message từ Kafka
│   └── PaymentService.php                   # Service xử lý thanh toán (giả lập)
config/
└── kafka.php                                # Cấu hình Kafka (broker, topics,...)
resources/views/
└── kafka-demo.blade.php                     # Giao diện web demo
docker-compose.yml                           # Docker: Kafka + Zookeeper + Kafka UI
```

---

## 🔄 Luồng dữ liệu chi tiết

```
1. User click "Gửi đơn hàng"
   │
2. Browser gửi POST /api/orders
   │
3. OrderController nhận request
   │
4. OrderController gọi KafkaProducerService->publish()
   │  → Gửi message vào topic "orders"
   │
5. [ORDER CONSUMER] nhận message từ topic "orders":
   ├── Validate & lưu đơn hàng (giả lập)
   └── Gửi message vào topic "payments"
       │
6. [PAYMENT CONSUMER] nhận message từ topic "payments":
   ├── Gọi PaymentService xử lý thanh toán
   ├── 80% thành công → Gửi vào topic "notifications" (type: payment_success)
   └── 20% thất bại  → Gửi vào topic "notifications" (type: payment_failed)
                      → Gửi vào topic "payment-failed" (DLQ để retry)
       │
7. [NOTIFICATION CONSUMER] nhận message từ topic "notifications":
   ├── payment_success → Gửi email xác nhận + push notification
   └── payment_failed  → Gửi email thông báo lỗi + SMS hướng dẫn
```

### 💡 Tại sao phải phức tạp vậy? Sao không gọi thẳng?

```
❌ Cách truyền thống (Synchronous - Đồng bộ):
   Controller → OrderService → PaymentService → EmailService
   Vấn đề: 
   - PaymentService down → toàn bộ request fail
   - Chậm: phải đợi tất cả xong mới trả response
   - Không scale được: 1 server xử lý tất cả

✅ Cách dùng Kafka (Asynchronous - Bất đồng bộ):
   Controller → Kafka → Consumer1 → Kafka → Consumer2 → Kafka → Consumer3
   Lợi ích:
   - PaymentService down → message vẫn nằm trong Kafka, không mất
   - Nhanh: Controller chỉ cần gửi vào Kafka rồi trả response ngay
   - Scale: mỗi consumer có thể chạy trên server riêng
   - Retry: message lỗi có thể xử lý lại
   - Replay: có thể đọc lại message cũ
```

---

## ⚖️ Khi nào dùng Kafka vs Laravel Queue?

| Tình huống | Nên dùng |
|---|---|
| Gửi email, notification đơn giản | Laravel Queue |
| Hệ thống microservices | **Kafka** |
| Cần replay message (xem lại) | **Kafka** |
| Throughput cao (triệu msg/s) | **Kafka** |
| Project nhỏ, monolith | Laravel Queue |
| Event sourcing, CQRS | **Kafka** |
| Dự án mới, team nhỏ | Laravel Queue |

---

## 🔧 Cấu hình .env

```env
KAFKA_BROKER_URL=localhost:9092
KAFKA_CONSUMER_GROUP_ID=laravel-demo-group
KAFKA_DEFAULT_TOPIC=orders
```
