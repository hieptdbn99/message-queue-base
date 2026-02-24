<?php

namespace App\Services;

use longlang\phpkafka\Producer\Producer;
use longlang\phpkafka\Producer\ProducerConfig;

/**
 * ===================================================================
 * KAFKA PRODUCER SERVICE
 * ===================================================================
 * 
 * Producer = Người gửi message vào Kafka
 * 
 * Luồng hoạt động:
 * 1. Producer kết nối tới Kafka Broker (server)
 * 2. Producer gửi message vào 1 Topic cụ thể
 * 3. Kafka lưu message đó vào Topic
 * 4. Consumer sẽ đọc message từ Topic đó sau
 * 
 * Ví dụ thực tế:
 * - Khi user đặt hàng → Producer gửi message "order.created" vào Kafka
 * - Service khác (inventory, email, ...) sẽ lắng nghe và xử lý
 * 
 * Sử dụng thư viện: longlang/phpkafka (PHP thuần, không cần C extension)
 */
class KafkaProducerService
{
    private string $brokerUrl;

    public function __construct()
    {
        // Địa chỉ Kafka broker - nơi gửi message tới
        $this->brokerUrl = config('kafka.broker_url', 'localhost:9092');
    }

    /**
     * Gửi message vào Kafka Topic
     * 
     * @param string $topic   - Tên topic (giống "kênh" để phân loại message)
     * @param array  $message - Nội dung message (sẽ được chuyển thành JSON)
     * @param string|null $key - Key để Kafka biết gửi vào partition nào
     * 
     * GIẢI THÍCH:
     * - Topic: Giống "hộp thư", mỗi loại message có 1 topic riêng
     *   VD: "orders" cho đơn hàng, "emails" cho gửi email
     * - Key: Giúp Kafka đảm bảo message cùng key luôn vào cùng partition
     *   VD: Dùng order_id làm key → tất cả message của 1 đơn hàng được xử lý tuần tự
     * - Partition: Kafka chia topic thành nhiều partition để xử lý song song
     */
    public function publish(string $topic, array $message, ?string $key = null): bool
    {
        $producer = null;
        try {
            // =============================================
            // BƯỚC 1: Cấu hình Producer
            // =============================================
            $config = new ProducerConfig();
            $config->setBootstrapServer($this->brokerUrl);
            $config->setUpdateBrokers(true);
            $config->setAcks(-1); // Đợi tất cả replica xác nhận (an toàn nhất)

            // =============================================
            // BƯỚC 2: Tạo Producer instance & kết nối
            // =============================================
            $producer = new Producer($config);

            // =============================================
            // BƯỚC 3: Gửi (Produce) message
            // =============================================
            $producer->send(
                $topic,                   // Topic: "hộp thư" để gửi vào
                json_encode($message),    // Payload: nội dung message (JSON)
                $key                      // Key: để routing vào partition
            );

            \Log::info('Kafka Producer: Message đã được gửi', [
                'topic' => $topic,
                'message' => $message,
                'key' => $key,
            ]);

            return true;

        } catch (\Exception $e) {
            \Log::error('Kafka Producer Error: ' . $e->getMessage(), [
                'topic' => $topic,
                'message' => $message,
            ]);
            return false;
        } finally {
            // =============================================
            // BƯỚC 4: Đóng kết nối
            // =============================================
            if ($producer) {
                $producer->close();
            }
        }
    }
}
