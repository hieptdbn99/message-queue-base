<?php

use App\Http\Controllers\OrderController;
use Illuminate\Support\Facades\Route;

// ===================================================
// KAFKA DEMO API ROUTES (không cần CSRF token)
// ===================================================
Route::post('/orders', [OrderController::class, 'store']);
Route::post('/orders/batch', [OrderController::class, 'storeBatch']);
Route::get('/orders', [OrderController::class, 'list']);
