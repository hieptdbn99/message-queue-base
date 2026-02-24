<?php

/**
 * ===================================================================
 * CẤU HÌNH KAFKA
 * ===================================================================
 * 
 * File này chứa các cấu hình kết nối tới Kafka broker.
 * Các giá trị được đọc từ file .env để dễ dàng thay đổi
 * theo từng môi trường (local, staging, production).
 */

return [

    /*
    |--------------------------------------------------------------------------
    | Kafka Broker URL
    |--------------------------------------------------------------------------
    | Địa chỉ của Kafka broker. Mặc định là localhost:9092
    | Trong Docker, các container khác dùng: kafka:29092
    | Từ máy host (local), dùng: localhost:9092
    */
    'broker_url' => env('KAFKA_BROKER_URL', 'localhost:9092'),

    /*
    |--------------------------------------------------------------------------
    | Consumer Group ID
    |--------------------------------------------------------------------------
    | Tên nhóm consumer. Các consumer cùng group sẽ chia nhau xử lý message.
    | Nếu bạn có 3 partition và 3 consumer cùng group → mỗi consumer xử lý 1 partition.
    | Nếu đổi group_id → consumer sẽ đọc lại từ đầu (vì offset mới).
    */
    'consumer_group_id' => env('KAFKA_CONSUMER_GROUP_ID', 'laravel-demo-group'),

    /*
    |--------------------------------------------------------------------------
    | Default Topic
    |--------------------------------------------------------------------------
    | Topic mặc định cho demo. Topic giống như "kênh" hay "hộp thư".
    | Mỗi loại event nên có topic riêng.
    | VD: orders, payments, notifications, emails
    */
    'default_topic' => env('KAFKA_DEFAULT_TOPIC', 'orders'),

    /*
    |--------------------------------------------------------------------------
    | Topics - Danh sách các topic trong hệ thống
    |--------------------------------------------------------------------------
    | Mỗi topic phục vụ 1 mục đích riêng:
    | - orders: Đơn hàng mới được tạo
    | - payments: Yêu cầu thanh toán
    | - notifications: Thông báo kết quả (email, SMS,...)
    | - payment-failed: Thanh toán thất bại (Dead Letter Queue)
    */
    'topics' => [
        'orders'         => env('KAFKA_TOPIC_ORDERS', 'orders'),
        'payments'       => env('KAFKA_TOPIC_PAYMENTS', 'payments'),
        'notifications'  => env('KAFKA_TOPIC_NOTIFICATIONS', 'notifications'),
        'payment_failed' => env('KAFKA_TOPIC_PAYMENT_FAILED', 'payment-failed'),
    ],
];
