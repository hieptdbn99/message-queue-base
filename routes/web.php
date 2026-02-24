<?php

use App\Http\Controllers\OrderController;
use Illuminate\Support\Facades\Route;

Route::get('/', function () {
    return view('welcome');
});

// ===================================================
// KAFKA DEMO ROUTES
// ===================================================
Route::get('/kafka-demo', [OrderController::class, 'index']);

// API routes đã chuyển sang routes/api.php
// Endpoints: POST /api/orders, POST /api/orders/batch
