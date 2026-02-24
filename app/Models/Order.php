<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

/**
 * ===================================================================
 * ORDER MODEL
 * ===================================================================
 * 
 * Đại diện cho đơn hàng trong database.
 * 
 * STATUS FLOW (theo Event Chain):
 * ┌──────────┐    ┌────────────┐    ┌─────────────────┐    ┌──────────────┐    ┌───────────┐
 * │ pending  │ →  │ processing │ →  │ payment_pending │ →  │ paid         │ →  │ completed │
 * └──────────┘    └────────────┘    └─────────────────┘    │ payment_failed│    └───────────┘
 *   Vừa tạo     Order Consumer     Đã gửi sang           Payment Consumer   Notification
 *   đơn hàng     nhận & xử lý      topic payments        xử lý xong         đã gửi
 */
class Order extends Model
{
    protected $fillable = [
        'order_id',
        'customer_name',
        'product',
        'quantity',
        'price',
        'total',
        'payment_method',
        'status',
        'status_message',
        'payment_id',
        'transaction_id',
        'paid_at',
        'kafka_topic',
        'kafka_sent_at',
    ];

    protected $casts = [
        'price'         => 'decimal:2',
        'total'         => 'decimal:2',
        'quantity'      => 'integer',
        'paid_at'       => 'datetime',
        'kafka_sent_at' => 'datetime',
    ];

    /**
     * Status labels for display
     */
    public const STATUS_LABELS = [
        'pending'         => ['label' => 'Chờ xử lý',        'color' => 'gray',   'icon' => '⏳'],
        'processing'      => ['label' => 'Đang xử lý',       'color' => 'blue',   'icon' => '🔄'],
        'payment_pending' => ['label' => 'Chờ thanh toán',    'color' => 'yellow', 'icon' => '💳'],
        'paid'            => ['label' => 'Đã thanh toán',     'color' => 'green',  'icon' => '✅'],
        'payment_failed'  => ['label' => 'Thanh toán lỗi',    'color' => 'red',    'icon' => '❌'],
        'completed'       => ['label' => 'Hoàn thành',        'color' => 'emerald','icon' => '🎉'],
    ];

    /**
     * Get status display info
     */
    public function getStatusInfoAttribute(): array
    {
        return self::STATUS_LABELS[$this->status] ?? [
            'label' => $this->status,
            'color' => 'gray',
            'icon'  => '❓',
        ];
    }
}
