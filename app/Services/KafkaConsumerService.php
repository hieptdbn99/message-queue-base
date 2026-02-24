<?php

namespace App\Services;

use longlang\phpkafka\Consumer\Consumer;
use longlang\phpkafka\Consumer\ConsumerConfig;

/**
 * ===================================================================
 * KAFKA CONSUMER SERVICE
 * ===================================================================
 * 
 * Consumer = Người nhận/đọc message từ Kafka
 * 
 * Luồng hoạt động:
 * 1. Consumer đăng ký (subscribe) vào 1 hoặc nhiều Topic
 * 2. Consumer liên tục polling (hỏi) Kafka: "Có message mới không?"
 * 3. Khi có message mới → Consumer nhận và xử lý
 * 4. Sau khi xử lý xong → Consumer commit offset (đánh dấu đã đọc)
 * 
 * KHÁI NIỆM QUAN TRỌNG:
 * 
 * - Consumer Group: Nhóm các consumer cùng xử lý 1 topic
 *   → Kafka đảm bảo mỗi message chỉ được 1 consumer trong group xử lý
 *   → Giúp scale horizontal (thêm consumer để xử lý nhanh hơn)
 * 
 * - Offset: Vị trí đọc message trong partition
 *   → Giống bookmark trong sách, biết đọc đến đâu rồi
 *   → Nếu consumer crash, nó sẽ đọc lại từ offset cuối cùng đã commit
 * 
 * - Polling: Consumer chủ động hỏi Kafka lấy message
 *   → Khác với RabbitMQ (push model - broker đẩy message xuống)
 *   → Pull model giúp consumer kiểm soát tốc độ xử lý
 * 
 * Sử dụng thư viện: longlang/phpkafka (PHP thuần, không cần C extension)
 */
class KafkaConsumerService
{
    private string $brokerUrl;
    private string $groupId;

    public function __construct()
    {
        $this->brokerUrl = config('kafka.broker_url', 'localhost:9092');
        // Consumer Group ID - các consumer cùng group sẽ chia nhau xử lý message
        $this->groupId = config('kafka.consumer_group_id', 'laravel-demo-group');
    }

    /**
     * Bắt đầu lắng nghe (consume) message từ Kafka Topic
     * 
     * @param string   $topic    - Topic cần lắng nghe
     * @param callable $handler  - Hàm xử lý khi nhận được message
     * @param callable|null $logger - Hàm để log ra console
     * @param string|null $groupId - Consumer Group ID (tùy chỉnh cho từng consumer)
     */
    public function consume(string $topic, callable $handler, ?callable $logger = null, ?string $groupId = null): void
    {
        $log = $logger ?? function ($msg) {
            echo $msg . PHP_EOL;
        };

        // Dùng groupId truyền vào hoặc mặc định
        // MỖI LOẠI CONSUMER NÊN CÓ GROUP RIÊNG:
        // - order-consumer-group: cho Order Consumer
        // - payment-consumer-group: cho Payment Consumer
        // - notification-consumer-group: cho Notification Consumer
        // Nếu cùng group → Kafka chia message giữa các consumer
        // Nếu khác group → Mỗi group nhận TOÀN BỘ message (broadcast)
        $effectiveGroupId = $groupId ?? $this->groupId;

        // =============================================
        // BƯỚC 1: Cấu hình Consumer
        // =============================================
        $config = new ConsumerConfig();
        $config->setBootstrapServer($this->brokerUrl);
        $config->setTopic($topic);
        $config->setGroupId($effectiveGroupId);
        $config->setClientId('laravel-kafka-consumer-' . getmypid());
        $config->setInterval(0.1); // Polling interval (giây)

        // =============================================
        // BƯỚC 2: Tạo Consumer instance & kết nối
        // =============================================
        $consumer = new Consumer($config);

        $log("🎧 Consumer đang lắng nghe topic: [{$topic}]");
        $log("📌 Consumer Group: {$effectiveGroupId}");
        $log("⏳ Đang chờ message...");
        $log(str_repeat('─', 50));

        // =============================================
        // BƯỚC 3: Vòng lặp polling - Liên tục hỏi Kafka lấy message
        // =============================================
        while (true) {
            try {
                // consume() sẽ đợi message
                // Nếu có message → trả về ConsumeMessage object
                // Nếu không có → trả về null
                $message = $consumer->consume();

                if ($message === null) {
                    continue;
                }

                $payload = json_decode($message->getValue(), true);
                $key = $message->getKey();

                $log("📨 Nhận được message mới!");
                $log("   Topic: {$message->getTopic()}");
                $log("   Partition: {$message->getPartition()}");
                $log("   Key: " . ($key ?? 'null'));
                $log("   Timestamp: " . date('Y-m-d H:i:s'));
                $log("   Payload: " . json_encode($payload, JSON_PRETTY_PRINT | JSON_UNESCAPED_UNICODE));

                // Gọi handler để xử lý message
                try {
                    $handler($payload, $message);
                    $log("   ✅ Xử lý thành công!");
                } catch (\Exception $e) {
                    $log("   ❌ Xử lý thất bại: " . $e->getMessage());
                }

                // Commit offset - đánh dấu đã xử lý xong message này
                $consumer->ack($message);

                $log(str_repeat('─', 50));

            } catch (\Exception $e) {
                $log("❌ Kafka Error: " . $e->getMessage());
                sleep(1); // Đợi 1s rồi thử lại
            }
        }
    }
}
