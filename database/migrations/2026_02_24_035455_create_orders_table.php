<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('orders', function (Blueprint $table) {
            $table->id();
            $table->string('order_id')->unique()->index();
            $table->string('customer_name');
            $table->string('product');
            $table->integer('quantity');
            $table->decimal('price', 15, 2);
            $table->decimal('total', 15, 2);
            $table->string('payment_method')->nullable();

            // Status flow: pending → processing → payment_pending → paid/payment_failed → completed
            $table->string('status')->default('pending');
            $table->string('status_message')->nullable();

            // Payment info (filled after payment processed)
            $table->string('payment_id')->nullable();
            $table->string('transaction_id')->nullable();
            $table->timestamp('paid_at')->nullable();

            // Kafka tracking
            $table->string('kafka_topic')->nullable();
            $table->timestamp('kafka_sent_at')->nullable();

            $table->timestamps();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('orders');
    }
};
