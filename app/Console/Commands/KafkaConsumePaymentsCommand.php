<?php

namespace App\Console\Commands;

use App\Models\Order;
use App\Services\KafkaConsumerService;
use App\Services\KafkaProducerService;
use App\Services\PaymentService;
use Illuminate\Console\Command;

/**
 * ===================================================================
 * KAFKA PAYMENT CONSUMER COMMAND
 * ===================================================================
 * 
 * Consumer xử lý THANH TOÁN từ topic "payments".
 * 
 * Cách chạy: php artisan kafka:consume-payments
 * 
 * LUỒNG HOẠT ĐỘNG:
 * ┌─────────────────────────────────────────────────────────────────┐
 * │                                                                 │
 * │  1. Order Consumer xử lý đơn hàng xong                        │
 * │     → Gửi message vào topic "payments"                         │
 * │                                                                 │
 * │  2. Payment Consumer (command này) nhận message từ "payments"  │
 * │     → Gọi PaymentService xử lý thanh toán                     │
 * │                                                                 │
 * │  3. Sau khi thanh toán xong (thành công hoặc thất bại):       │
 * │     → Gửi message vào topic "notifications"                    │
 * │     → Nếu thất bại: gửi vào topic "payment-failed"            │
 * │       (để retry hoặc xử lý đặc biệt)                          │
 * │                                                                 │
 * └─────────────────────────────────────────────────────────────────┘
 * 
 * ĐÂY LÀ PATTERN "EVENT CHAIN" (Choreography):
 * Mỗi service tự quyết định làm gì tiếp theo, không có "ông chủ" điều phối.
 * 
 * PATTERN KHÁC: "ORCHESTRATION"
 * Có 1 service trung tâm (Orchestrator/Saga) điều phối toàn bộ luồng.
 * VD: OrderSaga sẽ gọi: tạo đơn → thanh toán → cập nhật kho → gửi email
 * 
 * TRONG THỰC TẾ:
 * - Payment Consumer chạy như 1 microservice riêng biệt
 * - Có thể viết bằng ngôn ngữ khác (Go, Java, Python,...)
 * - Scale riêng, deploy riêng, database riêng
 */
class KafkaConsumePaymentsCommand extends Command
{
    protected $signature = 'kafka:consume-payments';
    protected $description = '💳 Lắng nghe và xử lý thanh toán từ Kafka topic "payments"';

    public function handle(
        KafkaConsumerService $consumer,
        KafkaProducerService $producer,
        PaymentService $paymentService
    ): void {
        $this->info('');
        $this->info('╔══════════════════════════════════════════════╗');
        $this->info('║     💳 KAFKA PAYMENT CONSUMER - DEMO        ║');
        $this->info('╚══════════════════════════════════════════════╝');
        $this->info('');
        $this->info("📡 Broker: " . config('kafka.broker_url'));
        $this->info("📌 Lắng nghe topic: payments");
        $this->info("📤 Gửi kết quả vào: notifications");
        $this->info('');
        $this->warn('⚠️  Nhấn Ctrl+C để dừng');
        $this->info(str_repeat('═', 50));

        $consumer->consume('payments', function (array $payload, $rawMessage) use ($producer, $paymentService) {

            $this->info("   💳 Nhận yêu cầu thanh toán cho đơn: {$payload['order_id']}");
            $this->line("   👤 Khách hàng: {$payload['customer_name']}");
            $this->line("   💰 Số tiền: " . number_format($payload['total']) . " VNĐ");
            $this->line("   ⏳ Đang xử lý thanh toán...");

            // =============================================
            // GỌI PAYMENT SERVICE XỬ LÝ
            // =============================================
            $paymentResult = $paymentService->processPayment($payload);

            if ($paymentResult['status'] === 'completed') {
                // ✅ THANH TOÁN THÀNH CÔNG
                $this->info("   ✅ Thanh toán thành công!");
                $this->line("   🆔 Payment ID: {$paymentResult['payment_id']}");
                $this->line("   🔖 Transaction: {$paymentResult['transaction_id']}");
                $this->line("   💳 Phương thức: {$paymentResult['method']}");

                // CẬP NHẬT DATABASE → paid
                $order = Order::where('order_id', $payload['order_id'])->first();
                if ($order) {
                    $order->update([
                        'status'         => 'paid',
                        'status_message' => 'Thanh toán thành công via ' . $paymentResult['method'],
                        'payment_id'     => $paymentResult['payment_id'],
                        'transaction_id' => $paymentResult['transaction_id'],
                        'paid_at'        => now(),
                    ]);
                }

                // Gửi notification thành công vào topic "notifications"
                $notification = [
                    'type'           => 'payment_success',
                    'order_id'       => $payload['order_id'],
                    'customer_name'  => $payload['customer_name'],
                    'product'        => $payload['product'],
                    'payment'        => $paymentResult,
                    'message'        => "Đơn hàng {$payload['order_id']} đã thanh toán thành công!",
                    'created_at'     => now()->toISOString(),
                ];
                $producer->publish('notifications', $notification, $payload['order_id']);
                $this->info("   📤 Đã gửi notification thành công vào topic 'notifications'");

            } else {
                // ❌ THANH TOÁN THẤT BẠI
                $this->error("   ❌ Thanh toán thất bại!");
                $this->line("   📛 Lý do: {$paymentResult['message']}");

                // CẬP NHẬT DATABASE → payment_failed
                $order = Order::where('order_id', $payload['order_id'])->first();
                if ($order) {
                    $order->update([
                        'status'         => 'payment_failed',
                        'status_message' => 'Thanh toán thất bại: ' . $paymentResult['message'],
                        'payment_id'     => $paymentResult['payment_id'],
                    ]);
                }

                // Gửi notification thất bại
                $notification = [
                    'type'           => 'payment_failed',
                    'order_id'       => $payload['order_id'],
                    'customer_name'  => $payload['customer_name'],
                    'product'        => $payload['product'],
                    'payment'        => $paymentResult,
                    'message'        => "Thanh toán đơn {$payload['order_id']} thất bại: {$paymentResult['message']}",
                    'created_at'     => now()->toISOString(),
                ];
                $producer->publish('notifications', $notification, $payload['order_id']);
                $this->warn("   📤 Đã gửi notification thất bại vào topic 'notifications'");

                // =============================================
                // GỬI VÀO TOPIC "payment-failed" ĐỂ XỬ LÝ LẠI
                // =============================================
                // Trong thực tế, bạn có thể:
                // 1. Retry tự động sau N giây
                // 2. Gửi vào Dead Letter Queue (DLQ) sau N lần retry
                // 3. Cập nhật trạng thái đơn hàng thành "payment_failed"
                // 4. Gửi email thông báo cho admin
                $failedData = array_merge($payload, [
                    'payment_result' => $paymentResult,
                    'failed_at'      => now()->toISOString(),
                    'retry_count'    => ($payload['retry_count'] ?? 0) + 1,
                ]);
                $producer->publish('payment-failed', $failedData, $payload['order_id']);
                $this->warn("   📤 Đã gửi vào topic 'payment-failed' để retry/DLQ");
            }

            $this->info(str_repeat('─', 50));

        }, function (string $message) {
            $this->line($message);
        }, 'payment-consumer-group');
    }
}
