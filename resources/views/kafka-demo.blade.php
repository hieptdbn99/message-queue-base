<!DOCTYPE html>
<html lang="vi">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <meta name="csrf-token" content="{{ csrf_token() }}">
    <title>Kafka Demo - Laravel Message Queue</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <style>
        @keyframes fadeIn { from { opacity: 0; transform: translateY(10px); } to { opacity: 1; transform: translateY(0); } }
        .fade-in { animation: fadeIn 0.3s ease-out; }
        @keyframes pulse-dot { 0%, 100% { opacity: 1; } 50% { opacity: 0.3; } }
        .pulse-dot { animation: pulse-dot 1.5s infinite; }
        @keyframes shimmer { 0% { background-position: -200% 0; } 100% { background-position: 200% 0; } }
        .shimmer { background: linear-gradient(90deg, transparent 25%, rgba(255,255,255,0.08) 50%, transparent 75%); background-size: 200% 100%; animation: shimmer 1.5s infinite; }
        @keyframes statusPulse { 0%, 100% { transform: scale(1); } 50% { transform: scale(1.05); } }
        .status-updating { animation: statusPulse 0.5s ease-out; }
    </style>
</head>
<body class="bg-gray-950 text-gray-100 min-h-screen">
    <!-- Header -->
    <div class="bg-gradient-to-r from-purple-900/50 to-blue-900/50 border-b border-gray-800">
        <div class="max-w-7xl mx-auto px-6 py-6">
            <div class="flex items-center justify-between">
                <div>
                    <h1 class="text-3xl font-bold bg-gradient-to-r from-purple-400 to-blue-400 bg-clip-text text-transparent">
                        🚀 Kafka Message Queue Demo
                    </h1>
                    <p class="text-gray-400 mt-1">Laravel + Apache Kafka — Event Chain Pattern với Database tracking</p>
                </div>
                <div class="flex items-center gap-3">
                    <div class="flex items-center gap-2 text-sm">
                        <div class="w-2 h-2 rounded-full bg-green-500 pulse-dot"></div>
                        <span class="text-gray-400" id="pollingStatus">Auto-refresh: ON</span>
                    </div>
                    <a href="http://localhost:8080" target="_blank" 
                       class="text-sm bg-gray-800 hover:bg-gray-700 border border-gray-700 px-3 py-1.5 rounded-lg text-gray-300 transition">
                        🖥️ Kafka UI
                    </a>
                </div>
            </div>
        </div>
    </div>

    <div class="max-w-7xl mx-auto px-6 py-6">
        <!-- Architecture Diagram -->
        <div class="bg-gray-900 rounded-xl border border-gray-800 p-5 mb-6">
            <h2 class="text-sm font-semibold text-purple-400 mb-3">📐 Event Chain — Status Flow qua từng Consumer</h2>
            <div class="flex items-center justify-center gap-2 text-xs flex-wrap">
                <div class="bg-gray-800 border border-gray-600 rounded-lg px-3 py-2 text-center">
                    <div class="text-gray-300 font-semibold">⏳ pending</div>
                    <div class="text-gray-500">Tạo đơn</div>
                </div>
                <div class="text-gray-600">→</div>
                <div class="bg-blue-900/30 border border-blue-700 rounded-lg px-3 py-2 text-center">
                    <div class="text-blue-400 font-semibold">🔄 processing</div>
                    <div class="text-gray-500">Order Consumer</div>
                </div>
                <div class="text-gray-600">→</div>
                <div class="bg-yellow-900/30 border border-yellow-700 rounded-lg px-3 py-2 text-center">
                    <div class="text-yellow-400 font-semibold">💳 payment_pending</div>
                    <div class="text-gray-500">→ topic: payments</div>
                </div>
                <div class="text-gray-600">→</div>
                <div class="flex flex-col gap-1">
                    <div class="bg-green-900/30 border border-green-700 rounded-lg px-3 py-1.5 text-center">
                        <div class="text-green-400 font-semibold">✅ paid</div>
                    </div>
                    <div class="bg-red-900/30 border border-red-700 rounded-lg px-3 py-1.5 text-center">
                        <div class="text-red-400 font-semibold">❌ payment_failed</div>
                    </div>
                </div>
                <div class="text-gray-600">→</div>
                <div class="bg-emerald-900/30 border border-emerald-700 rounded-lg px-3 py-2 text-center">
                    <div class="text-emerald-400 font-semibold">🎉 completed</div>
                    <div class="text-gray-500">Notification sent</div>
                </div>
            </div>
        </div>

        <div class="grid grid-cols-1 lg:grid-cols-3 gap-6">
            <!-- Left Column: Form + Info -->
            <div class="lg:col-span-1 space-y-6">
                <!-- Form tạo đơn hàng -->
                <div class="bg-gray-900 rounded-xl border border-gray-800 p-5">
                    <h2 class="text-lg font-semibold text-blue-400 mb-4">📤 Tạo đơn hàng</h2>
                    <form id="orderForm" class="space-y-3">
                        <div>
                            <label class="block text-xs text-gray-400 mb-1">Tên khách hàng</label>
                            <input type="text" name="customer_name" value="Nguyễn Văn A"
                                class="w-full bg-gray-800 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 focus:border-purple-500 focus:outline-none">
                        </div>
                        <div>
                            <label class="block text-xs text-gray-400 mb-1">Sản phẩm</label>
                            <select name="product" class="w-full bg-gray-800 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 focus:border-purple-500 focus:outline-none">
                                <option value="iPhone 16 Pro">iPhone 16 Pro - 28.990.000đ</option>
                                <option value="MacBook Pro M4">MacBook Pro M4 - 45.990.000đ</option>
                                <option value="iPad Air">iPad Air - 16.990.000đ</option>
                                <option value="AirPods Pro">AirPods Pro - 6.199.000đ</option>
                                <option value="Samsung Galaxy S25">Samsung Galaxy S25 - 22.990.000đ</option>
                            </select>
                        </div>
                        <div class="grid grid-cols-2 gap-3">
                            <div>
                                <label class="block text-xs text-gray-400 mb-1">Số lượng</label>
                                <input type="number" name="quantity" value="1" min="1" max="100"
                                    class="w-full bg-gray-800 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 focus:border-purple-500 focus:outline-none">
                            </div>
                            <div>
                                <label class="block text-xs text-gray-400 mb-1">Giá (VNĐ)</label>
                                <input type="number" name="price" value="25000000" min="0"
                                    class="w-full bg-gray-800 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 focus:border-purple-500 focus:outline-none">
                            </div>
                        </div>
                        <div>
                            <label class="block text-xs text-gray-400 mb-1">💳 Thanh toán</label>
                            <select name="payment_method" class="w-full bg-gray-800 border border-gray-700 rounded-lg px-3 py-2 text-sm text-gray-100 focus:border-purple-500 focus:outline-none">
                                <option value="VNPay">VNPay</option>
                                <option value="Momo">Momo</option>
                                <option value="ZaloPay">ZaloPay</option>
                                <option value="Visa">Visa *4242</option>
                                <option value="Bank Transfer">Chuyển khoản</option>
                            </select>
                        </div>
                        <button type="submit" id="btnSubmit"
                            class="w-full bg-gradient-to-r from-purple-600 to-blue-600 hover:from-purple-500 hover:to-blue-500 text-white font-semibold py-2.5 rounded-lg transition-all text-sm">
                            📤 Gửi đơn hàng vào Kafka
                        </button>
                    </form>
                    <div class="mt-3 pt-3 border-t border-gray-800">
                        <button onclick="sendBatch()" id="btnBatch"
                            class="w-full bg-gradient-to-r from-orange-600 to-red-600 hover:from-orange-500 hover:to-red-500 text-white font-semibold py-2.5 rounded-lg transition-all text-sm">
                            ⚡ Gửi 5 đơn hàng random
                        </button>
                    </div>
                </div>

                <!-- Stats -->
                <div class="bg-gray-900 rounded-xl border border-gray-800 p-5">
                    <h2 class="text-sm font-semibold text-cyan-400 mb-3">📊 Thống kê</h2>
                    <div class="grid grid-cols-3 gap-2" id="statsContainer">
                        <div class="bg-gray-800 rounded-lg p-3 text-center">
                            <div class="text-xl font-bold text-white" id="statTotal">0</div>
                            <div class="text-xs text-gray-500">Tổng</div>
                        </div>
                        <div class="bg-green-900/20 rounded-lg p-3 text-center">
                            <div class="text-xl font-bold text-green-400" id="statCompleted">0</div>
                            <div class="text-xs text-gray-500">Hoàn thành</div>
                        </div>
                        <div class="bg-red-900/20 rounded-lg p-3 text-center">
                            <div class="text-xl font-bold text-red-400" id="statFailed">0</div>
                            <div class="text-xs text-gray-500">Thất bại</div>
                        </div>
                    </div>
                    <div class="grid grid-cols-3 gap-2 mt-2">
                        <div class="bg-gray-800/50 rounded-lg p-2 text-center">
                            <div class="text-lg font-bold text-gray-400" id="statPending">0</div>
                            <div class="text-xs text-gray-500">Pending</div>
                        </div>
                        <div class="bg-blue-900/20 rounded-lg p-2 text-center">
                            <div class="text-lg font-bold text-blue-400" id="statProcessing">0</div>
                            <div class="text-xs text-gray-500">Processing</div>
                        </div>
                        <div class="bg-yellow-900/20 rounded-lg p-2 text-center">
                            <div class="text-lg font-bold text-yellow-400" id="statPayment">0</div>
                            <div class="text-xs text-gray-500">Payment</div>
                        </div>
                    </div>
                </div>

                <!-- Consumer Commands -->
                <div class="bg-gray-900 rounded-xl border border-gray-800 p-5">
                    <h2 class="text-sm font-semibold text-cyan-400 mb-3">📥 Consumer Commands</h2>
                    <div class="space-y-2 font-mono text-xs">
                        <div class="bg-gray-800 rounded-lg p-3">
                            <div class="text-gray-500"># Terminal 1:</div>
                            <div class="text-green-400">php artisan kafka:consume</div>
                        </div>
                        <div class="bg-gray-800 rounded-lg p-3">
                            <div class="text-gray-500"># Terminal 2:</div>
                            <div class="text-yellow-400">php artisan kafka:consume-payments</div>
                        </div>
                        <div class="bg-gray-800 rounded-lg p-3">
                            <div class="text-gray-500"># Terminal 3:</div>
                            <div class="text-cyan-400">php artisan kafka:consume-notifications</div>
                        </div>
                    </div>
                </div>
            </div>

            <!-- Right Column: Orders Table -->
            <div class="lg:col-span-2">
                <div class="bg-gray-900 rounded-xl border border-gray-800 p-5">
                    <div class="flex items-center justify-between mb-4">
                        <h2 class="text-lg font-semibold text-green-400">📋 Danh sách đơn hàng</h2>
                        <div class="flex items-center gap-3">
                            <span class="text-xs text-gray-500" id="lastUpdate">Chưa cập nhật</span>
                            <button onclick="refreshOrders()" class="text-xs bg-gray-800 hover:bg-gray-700 border border-gray-700 px-3 py-1.5 rounded-lg text-gray-300 transition">
                                🔄 Refresh
                            </button>
                        </div>
                    </div>

                    <!-- Filter -->
                    <div class="flex gap-2 mb-4 flex-wrap">
                        <button onclick="filterOrders('all')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="all">
                            Tất cả
                        </button>
                        <button onclick="filterOrders('pending')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="pending">
                            ⏳ Pending
                        </button>
                        <button onclick="filterOrders('processing')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="processing">
                            🔄 Processing
                        </button>
                        <button onclick="filterOrders('payment_pending')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="payment_pending">
                            💳 Payment
                        </button>
                        <button onclick="filterOrders('paid')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="paid">
                            ✅ Paid
                        </button>
                        <button onclick="filterOrders('completed')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="completed">
                            🎉 Completed
                        </button>
                        <button onclick="filterOrders('payment_failed')" class="filter-btn text-xs px-3 py-1.5 rounded-full border transition" data-filter="payment_failed">
                            ❌ Failed
                        </button>
                    </div>

                    <!-- Orders Table -->
                    <div class="overflow-x-auto">
                        <table class="w-full text-sm">
                            <thead>
                                <tr class="text-left text-gray-400 border-b border-gray-800 text-xs">
                                    <th class="py-2 px-3">Order ID</th>
                                    <th class="py-2 px-3">Khách hàng</th>
                                    <th class="py-2 px-3">Sản phẩm</th>
                                    <th class="py-2 px-3 text-right">Tổng tiền</th>
                                    <th class="py-2 px-3 text-center">Trạng thái</th>
                                    <th class="py-2 px-3">Chi tiết</th>
                                </tr>
                            </thead>
                            <tbody id="ordersTableBody">
                                <tr>
                                    <td colspan="6" class="py-12 text-center text-gray-600">
                                        <div class="text-3xl mb-2">📦</div>
                                        Chưa có đơn hàng nào. Hãy tạo đơn hàng ở bên trái!
                                    </td>
                                </tr>
                            </tbody>
                        </table>
                    </div>
                </div>

                <!-- Concepts -->
                <div class="bg-gray-900 rounded-xl border border-gray-800 p-5 mt-6">
                    <h2 class="text-sm font-semibold text-yellow-400 mb-3">📚 Tại sao cần Database + Kafka?</h2>
                    <div class="grid grid-cols-1 md:grid-cols-2 gap-3 text-xs text-gray-400">
                        <div class="bg-gray-800/50 rounded-lg p-3">
                            <span class="text-yellow-400 font-semibold">Eventual Consistency</span>
                            <p class="mt-1">Đơn hàng tạo xong (DB) nhưng chưa thanh toán (Kafka chưa xử lý). Sau vài giây mới đồng bộ. Giao diện polling để theo dõi.</p>
                        </div>
                        <div class="bg-gray-800/50 rounded-lg p-3">
                            <span class="text-blue-400 font-semibold">CQRS Pattern</span>
                            <p class="mt-1">Ghi (Write) qua Kafka → Consumer cập nhật DB. Đọc (Read) trực tiếp từ DB → API polling. Tách biệt read/write.</p>
                        </div>
                        <div class="bg-gray-800/50 rounded-lg p-3">
                            <span class="text-green-400 font-semibold">Saga Pattern</span>
                            <p class="mt-1">Chuỗi: pending → processing → payment_pending → paid → completed. Mỗi bước do 1 consumer xử lý, DB tracking toàn bộ.</p>
                        </div>
                        <div class="bg-gray-800/50 rounded-lg p-3">
                            <span class="text-red-400 font-semibold">Idempotency</span>
                            <p class="mt-1">Consumer dùng order_id để tìm record. Nếu Kafka retry gửi lại message, DB chỉ update — không tạo trùng.</p>
                        </div>
                    </div>
                </div>
            </div>
        </div>
    </div>

    <script>
        const csrfToken = document.querySelector('meta[name="csrf-token"]').content;
        let currentFilter = 'all';
        let allOrders = [];
        let previousStatuses = {};

        // =============================================
        // STATUS BADGE HELPER
        // =============================================
        const statusConfig = {
            pending:         { label: 'Chờ xử lý',      bg: 'bg-gray-700',           text: 'text-gray-300',    icon: '⏳' },
            processing:      { label: 'Đang xử lý',     bg: 'bg-blue-900/50',        text: 'text-blue-400',    icon: '🔄' },
            payment_pending: { label: 'Chờ thanh toán',  bg: 'bg-yellow-900/50',      text: 'text-yellow-400',  icon: '💳' },
            paid:            { label: 'Đã thanh toán',   bg: 'bg-green-900/50',       text: 'text-green-400',   icon: '✅' },
            payment_failed:  { label: 'TT thất bại',     bg: 'bg-red-900/50',         text: 'text-red-400',     icon: '❌' },
            completed:       { label: 'Hoàn thành',      bg: 'bg-emerald-900/50',     text: 'text-emerald-400', icon: '🎉' },
        };

        function getStatusBadge(status, animated = false) {
            const config = statusConfig[status] || statusConfig.pending;
            const animClass = animated ? 'status-updating' : '';
            return `<span class="inline-flex items-center gap-1 px-2 py-1 rounded-full text-xs font-medium ${config.bg} ${config.text} ${animClass}">
                ${config.icon} ${config.label}
            </span>`;
        }

        function formatVND(amount) {
            return new Intl.NumberFormat('vi-VN').format(amount) + 'đ';
        }

        function timeAgo(dateStr) {
            const now = new Date();
            const date = new Date(dateStr);
            const seconds = Math.floor((now - date) / 1000);
            if (seconds < 10) return 'vừa xong';
            if (seconds < 60) return seconds + 's trước';
            const minutes = Math.floor(seconds / 60);
            if (minutes < 60) return minutes + 'p trước';
            return date.toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit' });
        }

        // =============================================
        // RENDER ORDERS TABLE
        // =============================================
        function renderOrders(orders) {
            const tbody = document.getElementById('ordersTableBody');
            
            const filtered = currentFilter === 'all' 
                ? orders 
                : orders.filter(o => o.status === currentFilter);

            if (filtered.length === 0) {
                tbody.innerHTML = `<tr><td colspan="6" class="py-12 text-center text-gray-600">
                    <div class="text-3xl mb-2">📦</div>
                    ${currentFilter === 'all' ? 'Chưa có đơn hàng nào.' : 'Không có đơn hàng nào với trạng thái này.'}
                </td></tr>`;
                return;
            }

            tbody.innerHTML = filtered.map(order => {
                const wasChanged = previousStatuses[order.order_id] && previousStatuses[order.order_id] !== order.status;
                const badge = getStatusBadge(order.status, wasChanged);
                
                let detail = order.status_message || '';
                if (order.transaction_id) {
                    detail = `🔖 ${order.transaction_id}`;
                }

                return `<tr class="border-b border-gray-800/50 hover:bg-gray-800/30 transition ${wasChanged ? 'fade-in' : ''}" data-order-id="${order.order_id}">
                    <td class="py-3 px-3">
                        <div class="font-mono text-xs text-purple-400">${order.order_id}</div>
                        <div class="text-xs text-gray-600 mt-0.5">${timeAgo(order.created_at)}</div>
                    </td>
                    <td class="py-3 px-3">
                        <div class="text-gray-300 text-xs">${order.customer_name}</div>
                    </td>
                    <td class="py-3 px-3">
                        <div class="text-gray-300 text-xs">${order.product}</div>
                        <div class="text-gray-600 text-xs">x${order.quantity}</div>
                    </td>
                    <td class="py-3 px-3 text-right">
                        <div class="text-gray-200 text-xs font-semibold">${formatVND(order.total)}</div>
                    </td>
                    <td class="py-3 px-3 text-center">${badge}</td>
                    <td class="py-3 px-3">
                        <div class="text-gray-500 text-xs max-w-[180px] truncate" title="${detail}">${detail}</div>
                    </td>
                </tr>`;
            }).join('');

            // Save current statuses for next comparison
            orders.forEach(o => { previousStatuses[o.order_id] = o.status; });
        }

        // =============================================
        // UPDATE STATS
        // =============================================
        function updateStats(orders) {
            const counts = { total: orders.length, pending: 0, processing: 0, payment_pending: 0, paid: 0, payment_failed: 0, completed: 0 };
            orders.forEach(o => { if (counts[o.status] !== undefined) counts[o.status]++; });

            document.getElementById('statTotal').textContent = counts.total;
            document.getElementById('statCompleted').textContent = counts.completed;
            document.getElementById('statFailed').textContent = counts.payment_failed;
            document.getElementById('statPending').textContent = counts.pending;
            document.getElementById('statProcessing').textContent = counts.processing;
            document.getElementById('statPayment').textContent = counts.payment_pending + counts.paid;
        }

        // =============================================
        // FILTER ORDERS
        // =============================================
        function filterOrders(filter) {
            currentFilter = filter;
            document.querySelectorAll('.filter-btn').forEach(btn => {
                btn.classList.toggle('bg-purple-600', btn.dataset.filter === filter);
                btn.classList.toggle('border-purple-500', btn.dataset.filter === filter);
                btn.classList.toggle('text-white', btn.dataset.filter === filter);
                btn.classList.toggle('bg-gray-800', btn.dataset.filter !== filter);
                btn.classList.toggle('border-gray-700', btn.dataset.filter !== filter);
                btn.classList.toggle('text-gray-400', btn.dataset.filter !== filter);
            });
            renderOrders(allOrders);
        }

        // =============================================
        // FETCH ORDERS (POLLING)
        // =============================================
        async function refreshOrders() {
            try {
                const res = await fetch('/api/orders', {
                    headers: { 'Accept': 'application/json' }
                });
                const data = await res.json();
                if (data.success) {
                    allOrders = data.orders;
                    renderOrders(allOrders);
                    updateStats(allOrders);
                    document.getElementById('lastUpdate').textContent = 
                        'Cập nhật: ' + new Date().toLocaleTimeString('vi-VN');
                }
            } catch (err) {
                console.error('Polling error:', err);
            }
        }

        // =============================================
        // CREATE ORDER
        // =============================================
        document.getElementById('orderForm').addEventListener('submit', async (e) => {
            e.preventDefault();
            const btn = document.getElementById('btnSubmit');
            btn.disabled = true;
            btn.textContent = '⏳ Đang gửi...';

            const formData = new FormData(e.target);
            const data = Object.fromEntries(formData);

            try {
                const res = await fetch('/api/orders', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Accept': 'application/json',
                    },
                    body: JSON.stringify(data),
                });
                const result = await res.json();
                if (result.success) {
                    await refreshOrders();
                }
            } catch (err) {
                console.error('Error:', err);
            }

            btn.disabled = false;
            btn.textContent = '📤 Gửi đơn hàng vào Kafka';
        });

        // =============================================
        // BATCH ORDERS
        // =============================================
        async function sendBatch() {
            const btn = document.getElementById('btnBatch');
            btn.disabled = true;
            btn.textContent = '⏳ Đang gửi batch...';

            try {
                const res = await fetch('/api/orders/batch', {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        'Accept': 'application/json',
                    },
                    body: JSON.stringify({ count: 5 }),
                });
                const result = await res.json();
                if (result.success) {
                    await refreshOrders();
                }
            } catch (err) {
                console.error('Error:', err);
            }

            btn.disabled = false;
            btn.textContent = '⚡ Gửi 5 đơn hàng random';
        }

        // =============================================
        // INIT & POLLING
        // =============================================
        filterOrders('all');
        refreshOrders();
        setInterval(refreshOrders, 2000);
    </script>
</body>
</html>
