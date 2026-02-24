<?php

namespace App\Console\Commands;

use App\Models\Order;
use App\Services\KafkaConsumerService;
use App\Services\KafkaProducerService;
use Illuminate\Console\Command;

/**
 * ===================================================================
 * KAFKA ORDER CONSUMER COMMAND
 * ===================================================================
 * 
 * Artisan command để chạy Kafka Consumer cho đơn hàng.
 * 
 * Cách chạy: php artisan kafka:consume
 * Hoặc:      php artisan kafka:consume --topic=orders --group=my-group
 * 
 * Command này sẽ chạy LIÊN TỤC (long-running process)
 * và lắng nghe message từ Kafka topic.
 * 
 * GIỐNG NHƯ:
 * - php artisan queue:work (Laravel Queue Worker)
 * - Nhưng thay vì đọc từ database/redis, nó đọc từ Kafka
 * 
 * LUỒNG XỬ LÝ (EVENT CHAIN):
 * ┌─────────────────────────────────────────────────────────────────┐
 * │                                                                 │
 * │  1. User tạo đơn hàng → Producer gửi vào topic "orders"       │
 * │                                                                 │
 * │  2. Order Consumer (COMMAND NÀY) nhận message:                 │
 * │     → Validate đơn hàng                                        │
 * │     → Lưu vào database (giả lập)                               │
 * │     → Gửi message vào topic "payments" để yêu cầu thanh toán  │
 * │                                                                 │
 * │  3. Payment Consumer nhận từ topic "payments":                 │
 * │     → Xử lý thanh toán                                         │
 * │     → Gửi kết quả vào topic "notifications"                   │
 * │                                                                 │
 * │  4. Notification Consumer nhận từ topic "notifications":       │
 * │     → Gửi email, SMS, push notification                        │
 * │                                                                 │
 * └─────────────────────────────────────────────────────────────────┘
 * 
 * TRONG THỰC TẾ:
 * - Chạy bằng Supervisor để tự restart khi crash
 * - Có thể chạy nhiều instance để xử lý song song
 */
class KafkaConsumeCommand extends Command
{
    /**
     * Tên command và các option
     */
    protected $signature = 'kafka:consume
                            {--topic= : Topic cần lắng nghe (mặc định: orders)}
                            {--group= : Consumer group ID}';

    /**
     * Mô tả command (hiện khi chạy php artisan list)
     */
    protected $description = '🎧 Lắng nghe và xử lý message từ Kafka topic (Order Consumer)';

    public function handle(KafkaConsumerService $consumer, KafkaProducerService $producer): void
    {
        $topic = $this->option('topic') ?? config('kafka.default_topic', 'orders');
        $group = $this->option('group');

        $this->info('');
        $this->info('╔══════════════════════════════════════════════╗');
        $this->info('║     🚀 KAFKA ORDER CONSUMER - LARAVEL DEMO  ║');
        $this->info('╚══════════════════════════════════════════════╝');
        $this->info('');
        $this->info("📡 Broker: " . config('kafka.broker_url'));
        $this->info("📌 Topic: {$topic}");
        $this->info("👥 Group: " . ($group ?? config('kafka.consumer_group_id')));
        $this->info("📤 Sau xử lý → Gửi vào topic: payments");
        $this->info('');
        $this->warn('⚠️  Nhấn Ctrl+C để dừng consumer');
        $this->info('');
        $this->info(str_repeat('═', 50));

        // Bắt đầu consume message
        $consumer->consume($topic, function (array $payload, $rawMessage) use ($producer) {
            // =============================================
            // BƯỚC 1: CẬP NHẬT STATUS → processing
            // =============================================
            $order = Order::where('order_id', $payload['order_id'])->first();
            if ($order) {
                $order->update([
                    'status'         => 'processing',
                    'status_message' => 'Order Consumer đang xử lý đơn hàng',
                ]);
            }

            // =============================================
            // BƯỚC 2: XỬ LÝ ĐƠN HÀNG
            // =============================================
            $this->processOrder($payload);

            // =============================================
            // BƯỚC 3: GỬI YÊU CẦU THANH TOÁN VÀO KAFKA
            // =============================================
            $paymentRequest = [
                'order_id'       => $payload['order_id'],
                'customer_name'  => $payload['customer_name'],
                'product'        => $payload['product'],
                'quantity'       => $payload['quantity'],
                'price'          => $payload['price'],
                'total'          => $payload['total'],
                'requested_at'   => now()->toISOString(),
            ];

            $success = $producer->publish('payments', $paymentRequest, $payload['order_id']);

            if ($success) {
                // CẬP NHẬT STATUS → payment_pending
                if ($order) {
                    $order->update([
                        'status'         => 'payment_pending',
                        'status_message' => 'Đã gửi yêu cầu thanh toán, đang chờ Payment Consumer xử lý',
                    ]);
                }
                $this->info("   📤 Đã gửi yêu cầu thanh toán vào topic 'payments'");
                $this->line("   ⏳ Chờ Payment Consumer xử lý...");
            } else {
                $this->error("   ❌ Không thể gửi yêu cầu thanh toán!");
            }

            $this->info(str_repeat('─', 50));

        }, function (string $message) {
            // Logger - hiện message ra console
            $this->line($message);
        }, 'order-consumer-group');
    }

    /**
     * Xử lý đơn hàng nhận được từ Kafka
     * 
     * Trong thực tế, bạn có thể:
     * - Lưu đơn hàng vào database
     * - Kiểm tra tồn kho (inventory)
     * - Validate thông tin khách hàng
     * - Áp dụng mã giảm giá
     */
    private function processOrder(array $order): void
    {
        $this->info("   🛒 Đang xử lý đơn hàng: {$order['order_id']}");
        $this->line("   👤 Khách hàng: {$order['customer_name']}");
        $this->line("   📦 Sản phẩm: {$order['product']} x {$order['quantity']}");
        $this->line("   💰 Tổng tiền: " . number_format($order['total']) . " VNĐ");

        // Giả lập thời gian xử lý (trong thực tế là lưu DB, check inventory,...)
        sleep(1);

        $this->info("   ✅ Đơn hàng {$order['order_id']} đã được lưu!");

        // Trong thực tế, bạn sẽ làm như sau:
        // Order::create($order);
        // InventoryService::reserve($order['product'], $order['quantity']);
    }
}
