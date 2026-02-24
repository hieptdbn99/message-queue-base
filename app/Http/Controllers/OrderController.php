<?php

namespace App\Http\Controllers;

use App\Models\Order;
use App\Services\KafkaProducerService;
use Illuminate\Http\Request;
use Illuminate\Support\Str;

/**
 * ===================================================================
 * ORDER CONTROLLER
 * ===================================================================
 * 
 * Controller này demo việc sử dụng Kafka Producer trong Laravel.
 * 
 * Khi user tạo đơn hàng:
 * 1. Controller nhận request từ user
 * 2. Lưu đơn hàng vào Database (status: pending)
 * 3. Gửi message vào Kafka topic "orders"
 * 4. Trả kết quả cho user
 * 
 * → Consumer (chạy riêng) sẽ nhận message và xử lý,
 *   đồng thời CẬP NHẬT STATUS trong database
 * → Giao diện sẽ polling để hiển thị status realtime
 */
class OrderController extends Controller
{
    public function __construct(
        private KafkaProducerService $kafkaProducer
    ) {}

    /**
     * Hiển thị trang demo
     */
    public function index()
    {
        $orders = Order::orderByDesc('created_at')->limit(50)->get();
        return view('kafka-demo', compact('orders'));
    }

    /**
     * Tạo đơn hàng mới → Lưu DB → Gửi Kafka
     */
    public function store(Request $request)
    {
        $validated = $request->validate([
            'customer_name'  => 'required|string|max:255',
            'product'        => 'required|string|max:255',
            'quantity'       => 'required|integer|min:1|max:100',
            'price'          => 'required|numeric|min:0',
            'payment_method' => 'nullable|string|max:50',
        ]);

        // Tạo dữ liệu đơn hàng
        $orderId = 'ORD-' . strtoupper(Str::random(8));
        $total = (float) $validated['price'] * (int) $validated['quantity'];

        // =============================================
        // BƯỚC 1: LƯU VÀO DATABASE (status: pending)
        // =============================================
        $order = Order::create([
            'order_id'       => $orderId,
            'customer_name'  => $validated['customer_name'],
            'product'        => $validated['product'],
            'quantity'       => (int) $validated['quantity'],
            'price'          => (float) $validated['price'],
            'total'          => $total,
            'payment_method' => $validated['payment_method'] ?? 'VNPay',
            'status'         => 'pending',
            'status_message' => 'Đơn hàng vừa được tạo, đang chờ gửi vào Kafka',
        ]);

        // =============================================
        // BƯỚC 2: GỬI MESSAGE VÀO KAFKA
        // =============================================
        $kafkaMessage = [
            'order_id'       => $order->order_id,
            'customer_name'  => $order->customer_name,
            'product'        => $order->product,
            'quantity'       => $order->quantity,
            'price'          => $order->price,
            'total'          => $order->total,
            'payment_method' => $order->payment_method,
            'status'         => 'pending',
            'created_at'     => now()->toISOString(),
        ];

        $topic = config('kafka.default_topic', 'orders');
        $success = $this->kafkaProducer->publish($topic, $kafkaMessage, $orderId);

        if ($success) {
            $order->update([
                'kafka_topic'   => $topic,
                'kafka_sent_at' => now(),
                'status_message' => 'Đã gửi vào Kafka, đang chờ Consumer xử lý',
            ]);

            return response()->json([
                'success' => true,
                'message' => '✅ Đơn hàng đã được lưu & gửi vào Kafka!',
                'data'    => $order->fresh(),
                'kafka'   => [
                    'topic' => $topic,
                    'key'   => $orderId,
                    'note'  => 'Message đang chờ Consumer xử lý...',
                ],
            ]);
        }

        $order->update([
            'status_message' => 'Lỗi: Không thể gửi message vào Kafka',
        ]);

        return response()->json([
            'success' => false,
            'message' => '❌ Đã lưu DB nhưng không thể gửi vào Kafka!',
            'data'    => $order->fresh(),
        ], 500);
    }

    /**
     * Gửi nhiều đơn hàng cùng lúc (demo batch processing)
     */
    public function storeBatch(Request $request)
    {
        $count = min($request->input('count', 5), 20);
        $products = ['Laptop', 'iPhone', 'iPad', 'AirPods', 'MacBook', 'Samsung TV', 'PS5', 'Xbox'];
        $names = ['Nguyễn Văn A', 'Trần Thị B', 'Lê Văn C', 'Phạm Thị D', 'Hoàng Văn E'];

        $orders = [];
        $topic = config('kafka.default_topic', 'orders');

        for ($i = 0; $i < $count; $i++) {
            $orderId = 'ORD-' . strtoupper(Str::random(8));
            $price = rand(100, 5000) * 1000;
            $quantity = rand(1, 5);

            $order = Order::create([
                'order_id'       => $orderId,
                'customer_name'  => $names[array_rand($names)],
                'product'        => $products[array_rand($products)],
                'quantity'       => $quantity,
                'price'          => $price,
                'total'          => $price * $quantity,
                'payment_method' => ['VNPay', 'Momo', 'ZaloPay', 'Visa'][array_rand(['VNPay', 'Momo', 'ZaloPay', 'Visa'])],
                'status'         => 'pending',
                'status_message' => 'Đơn hàng vừa được tạo',
            ]);

            $kafkaMessage = $order->only([
                'order_id', 'customer_name', 'product', 
                'quantity', 'price', 'total', 'payment_method', 'status'
            ]);
            $kafkaMessage['created_at'] = now()->toISOString();

            $success = $this->kafkaProducer->publish($topic, $kafkaMessage, $orderId);
            if ($success) {
                $order->update([
                    'kafka_topic'   => $topic,
                    'kafka_sent_at' => now(),
                    'status_message' => 'Đã gửi vào Kafka',
                ]);
            }
            $orders[] = $order->fresh();
        }

        return response()->json([
            'success'    => true,
            'message'    => "✅ Đã tạo {$count} đơn hàng & gửi vào Kafka!",
            'total_sent' => count($orders),
            'orders'     => $orders,
        ]);
    }

    /**
     * API: Lấy danh sách đơn hàng (cho polling từ giao diện)
     */
    public function list(Request $request)
    {
        $orders = Order::orderByDesc('created_at')
            ->limit($request->input('limit', 50))
            ->get()
            ->map(function ($order) {
                $statusInfo = $order->status_info;
                return [
                    'id'             => $order->id,
                    'order_id'       => $order->order_id,
                    'customer_name'  => $order->customer_name,
                    'product'        => $order->product,
                    'quantity'       => $order->quantity,
                    'price'          => $order->price,
                    'total'          => $order->total,
                    'payment_method' => $order->payment_method,
                    'status'         => $order->status,
                    'status_label'   => $statusInfo['label'],
                    'status_color'   => $statusInfo['color'],
                    'status_icon'    => $statusInfo['icon'],
                    'status_message' => $order->status_message,
                    'payment_id'     => $order->payment_id,
                    'transaction_id' => $order->transaction_id,
                    'paid_at'        => $order->paid_at?->toISOString(),
                    'created_at'     => $order->created_at->toISOString(),
                    'updated_at'     => $order->updated_at->toISOString(),
                ];
            });

        return response()->json([
            'success' => true,
            'orders'  => $orders,
        ]);
    }
}
