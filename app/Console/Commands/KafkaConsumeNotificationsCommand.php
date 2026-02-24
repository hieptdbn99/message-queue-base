<?php

namespace App\Console\Commands;

use App\Models\Order;
use App\Services\KafkaConsumerService;
use Illuminate\Console\Command;

/**
 * ===================================================================
 * KAFKA NOTIFICATION CONSUMER COMMAND
 * ===================================================================
 * 
 * Consumer xử lý THÔNG BÁO từ topic "notifications".
 * Đây là bước CUỐI CÙNG trong chuỗi event.
 * 
 * Cách chạy: php artisan kafka:consume-notifications
 * 
 * LUỒNG HOÀN CHỈNH:
 * ┌────────────────────────────────────────────────────────────────────┐
 * │                                                                    │
 * │  [User] → topic:orders → [Order Consumer] → topic:payments        │
 * │                                                │                   │
 * │                                    [Payment Consumer]              │
 * │                                         │                          │
 * │                              ┌──────────┴──────────┐               │
 * │                              ▼                     ▼               │
 * │                    topic:notifications    topic:payment-failed      │
 * │                         │                     (retry/DLQ)          │
 * │                         ▼                                          │
 * │              [Notification Consumer] ← CHÚNG TA Ở ĐÂY             │
 * │                    │                                               │
 * │              ┌─────┴─────┐                                         │
 * │              ▼           ▼                                         │
 * │         Gửi Email   Push Notification                              │
 * │                                                                    │
 * └────────────────────────────────────────────────────────────────────┘
 * 
 * TRONG THỰC TẾ:
 * Notification Service có thể gửi qua nhiều kênh:
 * - Email (SendGrid, SES, Mailgun)
 * - SMS (Twilio, Nexmo)
 * - Push Notification (Firebase, OneSignal)
 * - Slack, Telegram
 * - In-app notification
 */
class KafkaConsumeNotificationsCommand extends Command
{
    protected $signature = 'kafka:consume-notifications';
    protected $description = '🔔 Lắng nghe và gửi thông báo từ Kafka topic "notifications"';

    public function handle(KafkaConsumerService $consumer): void
    {
        $this->info('');
        $this->info('╔══════════════════════════════════════════════╗');
        $this->info('║   🔔 KAFKA NOTIFICATION CONSUMER - DEMO     ║');
        $this->info('╚══════════════════════════════════════════════╝');
        $this->info('');
        $this->info("📡 Broker: " . config('kafka.broker_url'));
        $this->info("📌 Lắng nghe topic: notifications");
        $this->info('');
        $this->warn('⚠️  Nhấn Ctrl+C để dừng');
        $this->info(str_repeat('═', 50));

        $consumer->consume('notifications', function (array $payload, $rawMessage) {

            $type = $payload['type'] ?? 'unknown';

            if ($type === 'payment_success') {
                $this->info("   🔔 THÔNG BÁO: Thanh toán thành công!");
                $this->line("   📦 Đơn hàng: {$payload['order_id']}");
                $this->line("   👤 Khách hàng: {$payload['customer_name']}");
                $this->line("   🛒 Sản phẩm: {$payload['product']}");
                $this->line("   💰 Số tiền: " . number_format($payload['payment']['amount']) . " VNĐ");
                $this->line("   💳 Phương thức: {$payload['payment']['method']}");
                $this->line("   🔖 Transaction: {$payload['payment']['transaction_id']}");
                $this->info("   ✉️  [GIẢ LẬP] Gửi email xác nhận cho khách hàng...");
                $this->info("   📱 [GIẢ LẬP] Gửi push notification...");
                $this->info("   ✅ Thông báo đã được gửi!");

                // CẬP NHẬT DATABASE → completed
                $order = Order::where('order_id', $payload['order_id'])->first();
                if ($order) {
                    $order->update([
                        'status'         => 'completed',
                        'status_message' => 'Hoàn thành! Email & push notification đã gửi',
                    ]);
                }

                // Trong thực tế:
                // Mail::to($customer->email)->send(new PaymentSuccessMail($payload));
                // $customer->notify(new PaymentSuccessNotification($payload));

            } elseif ($type === 'payment_failed') {
                $this->error("   🔔 THÔNG BÁO: Thanh toán thất bại!");
                $this->line("   📦 Đơn hàng: {$payload['order_id']}");
                $this->line("   👤 Khách hàng: {$payload['customer_name']}");
                $this->line("   📛 Lý do: {$payload['payment']['message']}");
                $this->warn("   ✉️  [GIẢ LẬP] Gửi email thông báo thất bại...");
                $this->warn("   📱 [GIẢ LẬP] Gửi SMS hướng dẫn thanh toán lại...");
                $this->info("   ✅ Thông báo đã được gửi!");

                // CẬP NHẬT DATABASE status_message (status giữ payment_failed)
                $order = Order::where('order_id', $payload['order_id'])->first();
                if ($order) {
                    $order->update([
                        'status_message' => 'Đã gửi thông báo thất bại cho khách hàng',
                    ]);
                }

                // Trong thực tế:
                // Mail::to($customer->email)->send(new PaymentFailedMail($payload));
                // SmsService::send($customer->phone, "Thanh toán thất bại...");

            } else {
                $this->line("   📨 Nhận notification không xác định: {$type}");
            }

            $this->info(str_repeat('─', 50));

        }, function (string $message) {
            $this->line($message);
        }, 'notification-consumer-group');
    }
}
