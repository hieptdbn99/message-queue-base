<?php

namespace App\Services;

/**
 * ===================================================================
 * PAYMENT SERVICE
 * ===================================================================
 * 
 * Service xử lý thanh toán. Trong thực tế, đây sẽ gọi tới
 * cổng thanh toán (VNPay, Momo, Stripe,...).
 * 
 * Trong demo này, service sẽ GIẢ LẬP việc thanh toán:
 * - 80% thành công
 * - 20% thất bại (để bạn thấy cách xử lý lỗi)
 * 
 * BẢN CHẤT:
 * Trong kiến trúc microservices, Payment Service là 1 service RIÊNG BIỆT.
 * Nó KHÔNG gọi trực tiếp từ Order Service, mà giao tiếp qua Kafka:
 * 
 *   Order Service → [topic: payments] → Payment Service
 *                                              │
 *                                    ┌─────────┴──────────┐
 *                                    ▼                    ▼
 *                          [topic: notifications]  [topic: notifications]
 *                          (thành công)            (thất bại)
 * 
 * TẠI SAO KHÔNG GỌI TRỰC TIẾP?
 * 1. Loose coupling: Order Service không cần biết Payment Service ở đâu
 * 2. Resilience: Payment Service down → message vẫn nằm trong Kafka, không mất
 * 3. Scalability: Có thể chạy nhiều Payment Consumer song song
 * 4. Retry: Message thất bại có thể được xử lý lại
 */
class PaymentService
{
    /**
     * Xử lý thanh toán cho đơn hàng
     * 
     * @param array $order - Thông tin đơn hàng từ Kafka message
     * @return array - Kết quả thanh toán
     */
    public function processPayment(array $order): array
    {
        // Giả lập thời gian xử lý thanh toán (gọi API cổng thanh toán)
        // Trong thực tế: gọi VNPay, Momo, Stripe API,...
        sleep(2);

        // Giả lập kết quả: 80% thành công, 20% thất bại
        $isSuccess = rand(1, 100) <= 80;

        if ($isSuccess) {
            return [
                'payment_id'     => 'PAY-' . strtoupper(\Illuminate\Support\Str::random(8)),
                'order_id'       => $order['order_id'],
                'amount'         => $order['total'],
                'currency'       => 'VND',
                'method'         => $this->randomPaymentMethod(),
                'status'         => 'completed',
                'transaction_id' => 'TXN-' . strtoupper(\Illuminate\Support\Str::random(12)),
                'paid_at'        => now()->toISOString(),
                'message'        => 'Thanh toán thành công',
            ];
        }

        // Thanh toán thất bại
        $failReasons = [
            'Số dư không đủ',
            'Thẻ bị từ chối',
            'Timeout kết nối cổng thanh toán',
            'OTP không hợp lệ',
        ];

        return [
            'payment_id'     => 'PAY-' . strtoupper(\Illuminate\Support\Str::random(8)),
            'order_id'       => $order['order_id'],
            'amount'         => $order['total'],
            'currency'       => 'VND',
            'method'         => $this->randomPaymentMethod(),
            'status'         => 'failed',
            'transaction_id' => null,
            'paid_at'        => null,
            'message'        => $failReasons[array_rand($failReasons)],
        ];
    }

    /**
     * Random phương thức thanh toán
     */
    private function randomPaymentMethod(): string
    {
        $methods = ['VNPay', 'Momo', 'ZaloPay', 'Visa *4242', 'Mastercard *8888', 'Chuyển khoản ngân hàng'];
        return $methods[array_rand($methods)];
    }
}
