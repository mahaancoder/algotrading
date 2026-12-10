package com.satyam.trading2.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.opencsv.bean.CsvToBeanBuilder;
import com.satyam.trading2.config.KiteConfig;
import com.satyam.trading2.datamodel.*;
import com.satyam.trading2.domain.service.OrderSanitizer;
import com.satyam.trading2.infrastructure.ratelimit.RateLimiter;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.repository.HoldingMetadataRepository;
import com.zerodhatech.kiteconnect.KiteConnect;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.Margin;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.io.StringReader;
import java.lang.reflect.Field;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.*;

@Service
@RequiredArgsConstructor
public class OrderServiceV2 {

    private final KiteConfig kiteConfig;
    private final RateLimiter rateLimiter;
    private final OrderSanitizer orderSanitizer;
    private final HoldingMetadataRepository holdingMetadataRepository;
    private final CashFlowModeService cashFlowModeService;
    private final PendingOrderRepository pendingOrderRepository;

    // ===== PERFORMANCE OPTIMIZATION: HTTP Client with connection pooling and timeouts =====
    // Connection pooling dramatically reduces latency for order placement
    // Aggressive timeouts ensure we don't wait too long for slow responses
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(java.time.Duration.ofMillis(500))  // Fast connection timeout
            .version(HttpClient.Version.HTTP_1_1)              // HTTP/1.1 for better broker compatibility
            .build();

    private final ObjectMapper objectMapper = new ObjectMapper();

    // ================= EXIT =================
    @Deprecated
    public String exitPosition(String symbol, int qty, boolean isHolding, String strategy) {
        System.err.println("🛑 [exitPosition] Refusing unguarded direct SELL for " + symbol
                + "; use the Position-aware BrokerOrderRouter.");
        return null;
    }

    // ================= CANCEL =================
    public void cancelOrder(String orderId) {
        try {
            // 🚦 Rate limiting
            rateLimiter.acquire("cancelOrder");

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/orders/regular/" + orderId))
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .DELETE()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteCancel] HTTP 429 for orderId=" + orderId + "; cancel was not retried.");
                return;
            }

            // Check for rate limit error
            try {
                JsonNode json = objectMapper.readTree(response.body());
                if (!"success".equals(json.get("status").asText())) {
                    String errorMsg = json.has("message") ? json.get("message").asText() : "Unknown error";

                    if (errorMsg.contains("Maximum allowed order requests exceeded") ||
                        errorMsg.contains("Too many requests") ||
                        errorMsg.contains("Rate limit exceeded")) {
                        System.err.println("🚨🚨🚨 KITE RATE LIMIT ERROR DETECTED in cancelOrder! Triggering circuit breaker");
                        rateLimiter.tripCircuitBreaker();
                    }
                }
            } catch (Exception parseEx) {
                // Ignore JSON parsing errors for cancel - not critical
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    // ================= CORE =================
    /**
     * General legacy entry point is BUY-only. SELLs require a Position-aware
     * reservation in BrokerOrderRouter; callers cannot bypass it with symbol/qty.
     */
    public String placeOrder(String symbol, String side, String type, int qty, double price, double trigger, String product, String strategy) {
        if ("SELL".equalsIgnoreCase(side)) {
            System.err.println("🛑 [placeOrder] Refusing direct SELL for " + symbol
                    + "; use BrokerOrderRouter so long inventory and pending SELLs are checked.");
            return null;
        }
        return placeOrderInternal(symbol, side, type, qty, price, trigger, product, strategy);
    }

    public String placeRoutedSell(Position position, String symbol, int qty, double price,
                                  boolean isHolding, String strategy) {
        return placeRoutedSell(position, symbol, qty, price, 0, "LIMIT", isHolding, strategy);
    }

    /** Position-aware Kite SELL entry point for LIMIT and broker-native SL-LIMIT. */
    public String placeRoutedSell(Position position, String symbol, int qty, double price,
                                  double triggerPrice, String orderType,
                                  boolean isHolding, String strategy) {
        if (!com.satyam.trading2.order.SellOrderAuthorizationContext.isAuthorized()) return null;
        if (position == null || symbol == null || qty <= 0 || strategy == null
                || !symbol.equalsIgnoreCase(position.getSymbol())
                || !Double.isFinite(price) || price <= 0
                || !("LIMIT".equalsIgnoreCase(orderType) || "SL".equalsIgnoreCase(orderType))
                || ("SL".equalsIgnoreCase(orderType)
                    && (!Double.isFinite(triggerPrice) || triggerPrice <= price))) {
            System.err.println("[placeRoutedSell] Invalid Position-aware SELL request for " + symbol);
            return null;
        }
        String product = isHolding ? "CNC" : "MIS";
        return placeOrderInternal(symbol, "SELL", orderType.toUpperCase(Locale.ROOT),
                qty, price, triggerPrice, product, strategy);
    }

    private String placeOrderInternal(String symbol, String side, String type, int qty, double price, double trigger, String product, String strategy) {
        try {
            OrderRequest orderRequest = orderSanitizer.sanitize(OrderRequest.builder()
                    .symbol(symbol).side(TradeSide.valueOf(side)).orderType(type)
                    .quantity(qty).price(price).triggerPrice(trigger).product(product)
                    .strategy(strategy).build());
            // Submit every sanitized field, including trigger price. Previously only
            // the limit price was copied back, leaving the SL trigger unsanitized.
            symbol = orderRequest.getSymbol();
            side = orderRequest.getSide().name();
            type = orderRequest.getOrderType();
            qty = orderRequest.getQuantity();
            price = orderRequest.getPrice();
            trigger = orderRequest.getTriggerPrice() != null ? orderRequest.getTriggerPrice() : 0;
            product = orderRequest.getProduct();

            // Reserve part of the shared order-write budget for broker-authorized
            // SELLs. BUY bursts may use at most seven of the application's nine
            // conservative writes/second; protective SELLs can use the remaining
            // capacity without bypassing the global broker limit.
            String orderWriteClass = "BUY".equalsIgnoreCase(side)
                    ? "placeOrderBuy"
                    : com.satyam.trading2.order.SellOrderAuthorizationContext.isAuthorized()
                        ? "placeOrderSell" : "placeOrder";
            rateLimiter.acquire(orderWriteClass);

            // ===== OPTIMIZATION: Pre-build orderRequest body and URI to reduce processing time =====
            String body = "tradingsymbol=" + encodeKiteFormValue(symbol) + "&exchange=NSE" + "&transaction_type=" + side + "&order_type=" + type + "&quantity=" + qty + "&product=" + product + "&validity=DAY" + (price > 0 ? "&price=" + price : "") + (trigger > 0 ? "&trigger_price=" + trigger : "");

            // ===== OPTIMIZATION: Request with timeout to prevent hanging =====
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/orders/regular"))
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .timeout(java.time.Duration.ofMillis(2000))  // 2 second timeout for order placement
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteOrder] HTTP 429 for " + symbol + " " + side
                        + "; submission not retried. Reconcile order book before retrying.");
                return null;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) return null;
            JsonNode json = objectMapper.readTree(response.body());

            // Check for API errors
            if (!"success".equals(json.get("status").asText())) {
                String errorMsg = json.has("message") ? json.get("message").asText() : "Unknown error";

                // ===== CIRCUIT BREAKER: Detect rate limit error from Kite =====
                if (errorMsg.contains("Maximum allowed order requests exceeded") ||
                    errorMsg.contains("Too many requests") ||
                    errorMsg.contains("Rate limit exceeded")) {
                    System.err.println("🚨🚨🚨 KITE RATE LIMIT ERROR DETECTED! Triggering circuit breaker for 12 seconds");
                    rateLimiter.tripCircuitBreaker();
                }

                System.err.println("❌ Kite API Error for " + symbol + " " + side + " " + type + ": " + errorMsg);
                System.err.println("   Full response: " + response.body());
                return null;
            }

            rateLimiter.recordSuccessfulResponse();
            return json.get("data").get("order_id").asText();

        } catch (Exception e) {
            System.err.println("❌ Exception placing order for " + symbol + " " + side + " " + type + ": " + e.getMessage());
            e.printStackTrace();
            return null;
        }
    }

    /**
     * Result of an in-place Kite order modification. UNKNOWN is deliberately
     * distinct from IMPOSSIBLE: network/API ambiguity must never trigger a replacement.
     */
    public enum KiteModificationResult { MODIFIED, IMPOSSIBLE, UNKNOWN }

    /**
     * Modify an existing, router-authorized Kite SELL SL-LIMIT in place.
     * The same broker order ID and pending-order reservation are retained.
     * MODIFIED is returned only after a fresh order-book snapshot confirms every
     * requested field and zero fills. No automatic retry is performed.
     */
    public KiteModificationResult modifyRoutedStopLossSell(String orderId, String symbol,
                                                             double triggerPrice, double limitPrice,
                                                             int quantity, boolean isHolding,
                                                             String strategy) {
        if (!com.satyam.trading2.order.SellOrderAuthorizationContext.isAuthorized()
                || orderId == null || orderId.trim().isEmpty()
                || symbol == null || symbol.trim().isEmpty() || quantity <= 0
                || strategy == null || !Double.isFinite(triggerPrice)
                || !Double.isFinite(limitPrice) || triggerPrice <= limitPrice || limitPrice <= 0) {
            return KiteModificationResult.UNKNOWN;
        }
        try {
            OrderRequest sanitized = orderSanitizer.sanitize(OrderRequest.builder()
                    .symbol(symbol).side(TradeSide.SELL).orderType("SL")
                    .quantity(quantity).price(limitPrice).triggerPrice(triggerPrice)
                    .product(isHolding ? "CNC" : "MIS").strategy(strategy).build());
            if (sanitized == null || sanitized.getQuantity() != quantity
                    || !"SL".equalsIgnoreCase(sanitized.getOrderType())
                    || sanitized.getTriggerPrice() == null
                    || sanitized.getTriggerPrice() <= sanitized.getPrice()) {
                return KiteModificationResult.UNKNOWN;
            }

            String body = "order_type=SL&quantity=" + sanitized.getQuantity()
                    + "&price=" + sanitized.getPrice()
                    + "&trigger_price=" + sanitized.getTriggerPrice()
                    + "&validity=DAY";
            rateLimiter.acquire("modifyOrderSell");
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/orders/regular/" + orderId))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .timeout(java.time.Duration.ofSeconds(3))
                    .PUT(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteModify] HTTP 429 for orderId=" + orderId
                        + "; modification outcome is unknown; no retry/replacement.");
                return KiteModificationResult.UNKNOWN;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                System.err.println("[KiteModify] HTTP " + response.statusCode()
                        + " for orderId=" + orderId + "; outcome is not treated as impossible.");
                return KiteModificationResult.UNKNOWN;
            }

            JsonNode json = objectMapper.readTree(response.body());
            if (json == null || !"success".equals(json.path("status").asText())
                    || !orderId.equals(json.path("data").path("order_id").asText())) {
                String message = json == null ? "" : json.path("message").asText("");
                String normalized = message.toLowerCase(Locale.ROOT);
                if (normalized.contains("maximum allowed modifications")
                        || normalized.contains("modification limit")
                        || normalized.contains("maximum modifications")) {
                    return KiteModificationResult.IMPOSSIBLE;
                }
                System.err.println("[KiteModify] Rejected/ambiguous modification for " + orderId
                        + ": " + message + "; keeping existing order and reservation.");
                return KiteModificationResult.UNKNOWN;
            }

            rateLimiter.recordSuccessfulResponse();
            long confirmDeadline = System.currentTimeMillis() + 2000L;
            do {
                List<Order> snapshot = fetchOrdersSnapshot();
                if (snapshot == null) return KiteModificationResult.UNKNOWN;
                Order confirmed = snapshot.stream().filter(Objects::nonNull)
                        .filter(order -> orderId.equals(order.getOrderId())).findFirst().orElse(null);
                if (confirmed == null || confirmed.getFilledQuantity() == null
                        || confirmed.getFilledQuantity() != 0) {
                    return KiteModificationResult.UNKNOWN;
                }
                boolean identityMatches = "SELL".equalsIgnoreCase(confirmed.getTransactionType())
                        && "SL".equalsIgnoreCase(confirmed.getOrderType())
                        && symbol.equalsIgnoreCase(confirmed.getTradingSymbol())
                        && (isHolding ? "CNC" : "MIS").equalsIgnoreCase(confirmed.getProduct())
                        && confirmed.getQuantity() != null && confirmed.getQuantity() == quantity;
                boolean pricesMatch = confirmed.getPrice() != null
                        && Math.abs(confirmed.getPrice() - sanitized.getPrice()) <= 1.0e-8
                        && confirmed.getTriggerPrice() != null
                        && Math.abs(confirmed.getTriggerPrice() - sanitized.getTriggerPrice()) <= 1.0e-8;
                boolean exchangeWorking = "OPEN".equalsIgnoreCase(confirmed.getStatus())
                        || "TRIGGER PENDING".equalsIgnoreCase(confirmed.getStatus())
                        || "UPDATE".equalsIgnoreCase(confirmed.getStatus());
                if (identityMatches && pricesMatch && exchangeWorking) {
                    return KiteModificationResult.MODIFIED;
                }
                // Kite exposes intermediate MODIFY/VALIDATION pending statuses.
                // Wait briefly for exchange confirmation; never infer success from
                // the HTTP acknowledgement alone.
                if (System.currentTimeMillis() >= confirmDeadline) break;
                Thread.sleep(200L);
            } while (System.currentTimeMillis() <= confirmDeadline);
            System.err.println("[KiteModify] Exchange confirmation timed out for " + orderId
                    + "; existing reservation retained and replacement blocked.");
            return KiteModificationResult.UNKNOWN;
        } catch (Exception e) {
            System.err.println("[KiteModify] Ambiguous failure modifying " + orderId
                    + "; keep existing order and reconcile before any further action: " + e.getMessage());
            return KiteModificationResult.UNKNOWN;
        }
    }

    /**
     * Legacy API lacks the position inventory required to reserve SELL quantity.
     * Fail closed; callers must use the Position-aware overload below.
     */
    @Deprecated
    public String updateTargetOrder(String symbol, double target, int qty, String oldOrderId,
                                    boolean isHolding, String strategy) {
        System.err.println("🛑 [updateTargetOrder] Refusing unguarded target SELL for " + symbol
                + "; use the Position-aware BrokerOrderRouter.");
        return null;
    }

    public String updateTargetOrder(Position position, String symbol, double target, int qty,
                                    String oldOrderId, boolean isHolding, String strategy) {
        if (!com.satyam.trading2.order.SellOrderAuthorizationContext.isAuthorized()) {
            System.err.println("🛑 [updateTargetOrder] Refusing target SELL without BrokerOrderRouter authorization.");
            return null;
        }
        if (position == null) return null;
        synchronized (com.satyam.trading2.order.SellLifecycleLockRegistry.lockFor(position)) {
            return updateTargetOrderLocked(symbol, target, qty, oldOrderId, isHolding, strategy);
        }
    }

    private String updateTargetOrderLocked(String symbol, double target, int qty, String oldOrderId,
                                           boolean isHolding, String strategy) {
        if (qty <= 0) {
            System.err.println("🛑 [updateTargetOrder] Refusing SELL with non-positive quantity for " + symbol);
            return null;
        }
        String product = isHolding ? "CNC" : "MIS";
        try {
            // Do not replace an order until the broker confirms cancellation and
            // proves that the old order had zero fills. Cancellation requests can
            // race with exchange fills; a terminal CANCELLED status alone is not enough.
            List<Order> snapshot = fetchOrders();
            if (snapshot == null) {
                System.err.println("🛑 [updateTargetOrder] Kite order book unavailable; refusing SELL replacement for " + symbol);
                return null;
            }
            List<Order> activeSymbolSells = snapshot.stream()
                    .filter(Objects::nonNull)
                    .filter(o -> symbol.equalsIgnoreCase(o.getTradingSymbol()))
                    .filter(o -> "SELL".equalsIgnoreCase(o.getTransactionType()))
                    .filter(o -> product.equalsIgnoreCase(o.getProduct()))
                    .filter(o -> isActiveOrderStatus(o.getStatus()))
                    .collect(java.util.stream.Collectors.toList());

            // Do not cancel unrelated SELLs merely because they share a symbol.
            // Multiple strategy allocations can coexist locally, but the broker
            // executes against one physical symbol position. Unknown active orders
            // must be reconciled rather than silently cancelled or overlapped.
            boolean untrackedActiveSell = activeSymbolSells.stream()
                    .filter(o -> oldOrderId == null || !oldOrderId.equals(o.getOrderId()))
                    .anyMatch(o -> pendingOrderRepository
                            .findByBrokerAndBrokerOrderId("KITE", o.getOrderId())
                            .map(pending -> !pending.isOpen()
                                    || pending.getRequestQty() != o.getQuantity())
                            .orElse(true));
            if (untrackedActiveSell) {
                System.err.println("🛑 [updateTargetOrder] An active " + product + " SELL for " + symbol
                        + " has no matching open KITE pending record; refusing replacement until reconciliation.");
                return null;
            }

            List<Order> candidates = oldOrderId == null
                    ? Collections.emptyList()
                    : snapshot.stream()
                        .filter(Objects::nonNull)
                        .filter(o -> oldOrderId.equals(o.getOrderId()))
                        .collect(java.util.stream.Collectors.toList());

            if (oldOrderId != null && candidates.isEmpty()) {
                System.err.println("🛑 [updateTargetOrder] Existing SELL " + oldOrderId
                        + " is missing from Kite order book; refusing replacement for " + symbol);
                return null;
            }
            for (Order candidate : candidates) {
                if (!symbol.equalsIgnoreCase(candidate.getTradingSymbol())
                        || !"SELL".equalsIgnoreCase(candidate.getTransactionType())
                        || !product.equalsIgnoreCase(candidate.getProduct())) {
                    System.err.println("🛑 [updateTargetOrder] Order " + oldOrderId
                            + " does not match expected SELL symbol/product; refusing replacement.");
                    return null;
                }
            }

            Set<String> toCancel = new LinkedHashSet<>();
            for (Order order : candidates) {
                if (order == null || order.getOrderId() == null) {
                    System.err.println("🛑 [updateTargetOrder] Incomplete order snapshot for " + symbol
                            + "; refusing replacement.");
                    return null;
                }
                String status = order.getStatus();
                if ("COMPLETE".equalsIgnoreCase(status)) {
                    System.err.println("🛑 [updateTargetOrder] Existing SELL " + order.getOrderId()
                            + " already completed; reconcile position before another SELL.");
                    return null;
                }
                if (isActiveOrderStatus(status)) {
                    toCancel.add(order.getOrderId());
                } else if (("CANCELLED".equalsIgnoreCase(status) || "REJECTED".equalsIgnoreCase(status))
                        && (order.getFilledQuantity() == null || order.getFilledQuantity() != 0)) {
                    System.err.println("🛑 [updateTargetOrder] Terminal SELL " + order.getOrderId()
                            + " has unknown/non-zero filled quantity; refusing replacement.");
                    return null;
                }
            }

            for (String existingOrderId : toCancel) {
                cancelOrder(existingOrderId);
                if (!awaitKiteSellCancellationWithZeroFills(existingOrderId, 2500L)) {
                    System.err.println("🛑 [updateTargetOrder] Cancellation/fill state for SELL "
                            + existingOrderId + " is not safely confirmed; refusing replacement for " + symbol);
                    return null;
                }
            }

            // For an explicit intraday target id, also verify terminal zero-fill
            // state even if it was already terminal in the first snapshot.
            if (!isHolding && oldOrderId != null && !toCancel.contains(oldOrderId)) {
                if (!awaitKiteSellCancellationWithZeroFills(oldOrderId, 0L)) {
                    System.err.println("🛑 [updateTargetOrder] Existing SELL " + oldOrderId
                            + " is not confirmed zero-fill/terminal; refusing replacement.");
                    return null;
                }
            }

            return placeOrderInternal(symbol, "SELL", "LIMIT", qty, target, 0, product, strategy);
        } catch (Exception e) {
            System.err.println("❌ Failed to update target SELL for " + symbol
                    + "; replacement blocked to avoid overselling: " + e.getMessage());
            return null;
        }
    }

    private boolean isActiveOrderStatus(String status) {
        return "OPEN".equalsIgnoreCase(status)
                || "TRIGGER PENDING".equalsIgnoreCase(status)
                || "UPDATE".equalsIgnoreCase(status)
                || "PARTIALLY FILLED".equalsIgnoreCase(status);
    }

    /**
     * Poll Kite until the order is terminal and explicitly has zero fills.
     * Missing orders, API failures, partial fills and COMPLETE orders all fail closed.
     */
    private boolean awaitKiteSellCancellationWithZeroFills(String orderId, long timeoutMillis) {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        long lastCancelAttempt = System.currentTimeMillis();
        do {
            List<Order> snapshot = fetchOrders();
            Order order = snapshot == null ? null : snapshot.stream()
                    .filter(Objects::nonNull)
                    .filter(o -> orderId.equals(o.getOrderId()))
                    .findFirst()
                    .orElse(null);
            if (order == null || order.getStatus() == null || order.getFilledQuantity() == null) {
                return false;
            }
            String status = order.getStatus();
            if ("COMPLETE".equalsIgnoreCase(status)) {
                return false;
            }
            if ("CANCELLED".equalsIgnoreCase(status) || "REJECTED".equalsIgnoreCase(status)) {
                return order.getFilledQuantity() == 0;
            }
            long now = System.currentTimeMillis();
            if (timeoutMillis == 0L || now >= deadline) {
                return false;
            }
            if (now - lastCancelAttempt >= 1000L) {
                // The previous cancel request may have been rate-limited or lost.
                // Retry while the order remains active, but never replace until
                // the order book confirms terminal status and zero fills.
                cancelOrder(orderId);
                lastCancelAttempt = now;
            }
            try {
                Thread.sleep(200L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        } while (System.currentTimeMillis() <= deadline);
        return false;
    }

    /**
     * Check if an order is still active (OPEN or TRIGGER PENDING)
     */
    private boolean isOrderStillActive(String orderId) {
        try {
            List<Order> allOrders = fetchOrders();
            return allOrders.stream()
                    .anyMatch(o -> orderId.equals(o.getOrderId()) &&
                                 ("OPEN".equalsIgnoreCase(o.getStatus()) ||
                                  "TRIGGER PENDING".equalsIgnoreCase(o.getStatus())));
        } catch (Exception e) {
            System.err.println("⚠️ Failed to check order status for " + orderId + ": " + e.getMessage());
            return true; // Assume it's active if we can't verify (safer to prevent duplicates)
        }
    }

    /**
     * Kite-confirmed sellable inventory. CNC quantities use settled, T1 and
     * collateral buckets consistent with the holdings sync; malformed fields fail closed.
     */
    /**
     * Fetch one complete broker-confirmed inventory snapshot for a product.
     * Null means unavailable/malformed; an absent symbol in a valid snapshot is zero.
     */
    public Map<String, Integer> getNetSellableQuantities(boolean holding) {
        try {
            rateLimiter.acquire(holding ? "fetchSellableHoldings" : "fetchSellablePositions");
            String endpoint = holding ? "/portfolio/holdings" : "/portfolio/positions";
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + endpoint))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .timeout(java.time.Duration.ofSeconds(3))
                    .GET().build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteInventory] HTTP 429 on " + endpoint + "; snapshot unavailable.");
                return null;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) return null;
            JsonNode root = objectMapper.readTree(response.body());
            if (root == null || !"success".equals(root.path("status").asText())) return null;
            rateLimiter.recordSuccessfulResponse();
            JsonNode rows = holding ? root.path("data") : root.path("data").path("net");
            if (!rows.isArray()) return null;
            Map<String, Integer> quantities = new HashMap<>();
            for (JsonNode row : rows) {
                if (!holding && !"MIS".equalsIgnoreCase(row.path("product").asText())) continue;
                String symbol = row.path("tradingsymbol").asText(null);
                if (symbol == null || symbol.trim().isEmpty()) return null;
                int quantity;
                if (holding) {
                    Integer sellable = calculateKiteSellableHoldingQuantity(row);
                    if (sellable == null) return null;
                    quantity = sellable;
                } else {
                    if (!"MIS".equalsIgnoreCase(row.path("product").asText())) continue;
                    JsonNode qty = row.get("quantity");
                    if (qty == null || !qty.canConvertToInt()) return null;
                    quantity = Math.max(0, qty.asInt());
                }
                String key = symbol.trim().toUpperCase(Locale.ROOT);
                Integer previous = quantities.putIfAbsent(key, quantity);
                if (previous != null) {
                    long combined = (long) previous + quantity;
                    if (combined > Integer.MAX_VALUE) return null;
                    quantities.put(key, (int) combined);
                }
            }
            return quantities;
        } catch (Exception e) {
            System.err.println("[KiteInventory] Authoritative snapshot failed ("
                    + (holding ? "CNC" : "MIS") + "): " + e.getMessage());
            return null;
        }
    }

    /** Fresh per-symbol confirmation used by SELL authorization; never uses audit cache. */
    public Integer getNetSellableQuantity(String symbol, boolean holding) {
        if (symbol == null || symbol.trim().isEmpty()) return null;
        Map<String, Integer> snapshot = getNetSellableQuantities(holding);
        return snapshot == null ? null
                : snapshot.getOrDefault(symbol.trim().toUpperCase(Locale.ROOT), 0);
    }

    /**
     * Fetch previous-close prices from Kite quote API in bounded batches.
     *
     * The returned map may be partial when Kite omits symbols or a batch fails.
     * Callers must compare its keys with the requested symbols and retry missing
     * symbols; invalid prices are never represented as zero.
     */
    public Map<String, Double> getPreviousClosePrices(List<String> symbols) {
        Map<String, Double> result = new HashMap<>();
        if (symbols == null || symbols.isEmpty()) {
            System.err.println("⚠️ getPreviousClosePrices called with empty symbols list");
            return result;
        }

        final int batchSize = 100;
        int invalidPriceCount = 0;
        int missingSymbolCount = 0;
        int failedBatchCount = 0;

        for (int start = 0; start < symbols.size(); start += batchSize) {
            int end = Math.min(start + batchSize, symbols.size());
            List<String> batch = symbols.subList(start, end);

            try {
                StringBuilder query = new StringBuilder();
                for (String symbol : batch) {
                    if (symbol == null || symbol.trim().isEmpty()) {
                        continue;
                    }
                    if (query.length() > 0) {
                        query.append("&");
                    }
                    query.append("i=")
                            .append(encodeKiteQueryValue(symbol));
                }

                if (query.length() == 0) {
                    missingSymbolCount += batch.size();
                    System.err.println("⚠️ Previous-close batch " + (start / batchSize + 1)
                            + " contained no valid symbols");
                    continue;
                }

                String url = kiteConfig.getBaseUrl() + "/quote?" + query;
                rateLimiter.acquire("getPreviousClosePrices");

                HttpRequest request = HttpRequest.newBuilder()
                        .uri(URI.create(url))
                        .header("X-Kite-Version", "3")
                        .header("Authorization", kiteConfig.getAuthHeader())
                        .timeout(java.time.Duration.ofSeconds(10))
                        .GET()
                        .build();

                HttpResponse<String> response = httpClient.send(
                        request, HttpResponse.BodyHandlers.ofString());

                if (response.statusCode() < 200 || response.statusCode() >= 300) {
                    failedBatchCount++;
                    System.err.println("❌ Kite quote batch " + (start / batchSize + 1)
                            + " failed with HTTP " + response.statusCode()
                            + "; response=" + abbreviate(response.body(), 500));
                    if (response.statusCode() == 429) {
                        rateLimiter.tripCircuitBreaker();
                    }
                    missingSymbolCount += batch.size();
                    continue;
                }

                JsonNode json = objectMapper.readTree(response.body());
                if (json == null || !"success".equals(json.path("status").asText())) {
                    failedBatchCount++;
                    String message = json == null ? "empty JSON response"
                            : json.path("message").asText("unknown Kite API error");
                    System.err.println("❌ Kite quote batch " + (start / batchSize + 1)
                            + " returned unsuccessful status: " + message);
                    missingSymbolCount += batch.size();
                    continue;
                }

                JsonNode data = json.get("data");
                if (data == null || !data.isObject()) {
                    failedBatchCount++;
                    System.err.println("❌ Kite quote batch " + (start / batchSize + 1)
                            + " has no valid data object");
                    missingSymbolCount += batch.size();
                    continue;
                }

                int validInBatch = 0;
                for (String symbol : batch) {
                    if (symbol == null || symbol.trim().isEmpty()) {
                        missingSymbolCount++;
                        continue;
                    }

                    JsonNode quote = data.get(symbol);
                    JsonNode closeNode = quote == null ? null : quote.path("ohlc").get("close");
                    if (closeNode == null || !closeNode.isNumber()) {
                        missingSymbolCount++;
                        continue;
                    }

                    double previousClose = closeNode.asDouble();
                    if (!Double.isFinite(previousClose) || previousClose <= 0) {
                        invalidPriceCount++;
                        continue;
                    }
                    result.put(symbol, previousClose);
                    validInBatch++;
                }

                System.out.println("📊 Previous-close batch " + (start / batchSize + 1)
                        + ": requested=" + batch.size()
                        + ", validInBatch=" + validInBatch
                        + ", accumulatedValid=" + result.size());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failedBatchCount++;
                missingSymbolCount += batch.size();
                System.err.println("❌ Interrupted while fetching previous-close batch "
                        + (start / batchSize + 1));
                break;
            } catch (Exception e) {
                failedBatchCount++;
                missingSymbolCount += batch.size();
                System.err.println("❌ Exception fetching previous-close batch "
                        + (start / batchSize + 1) + ": " + e.getMessage());
            }
        }

        System.out.println("📊 getPreviousClosePrices summary: requested=" + symbols.size()
                + ", valid=" + result.size()
                + ", missingOrUnavailable=" + missingSymbolCount
                + ", invalidPrices=" + invalidPriceCount
                + ", failedBatches=" + failedBatchCount);
        return result;
    }

    /**
     * Encode a raw instrument identifier as one Kite HTTP parameter value.
     * Keep symbols unencoded everywhere inside the application; encode only at
     * the HTTP boundary so '&' is transmitted as %26 rather than a separator.
     */
    private String encodeKiteFormValue(String value) {
        return java.net.URLEncoder.encode(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    private String encodeKiteQueryValue(String value) {
        return java.net.URLEncoder.encode(value, java.nio.charset.StandardCharsets.UTF_8);
    }

    private String abbreviate(String value, int maxLength) {
        if (value == null) return "null";
        return value.length() <= maxLength ? value : value.substring(0, maxLength) + "...";
    }

    /**
     * Get yesterday's high prices for symbols
     */
    public Map<String, Double> getYesterdayHighPrices(List<String> symbols) {
        Map<String, Double> result = new HashMap<>();
        try {
            if (symbols == null || symbols.isEmpty()) {
                return result;
            }

            // Build query string: i=NSE:INFY&i=NSE:TCS...
            StringBuilder query = new StringBuilder();
            for (int i = 0; i < symbols.size(); i++) {
                if (i > 0) query.append("&");
                query.append("i=").append(encodeKiteQueryValue(symbols.get(i)));
            }
            String url = kiteConfig.getBaseUrl() + "/quote?" + query;
            rateLimiter.acquire("quote.yesterdayHigh");
            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).header("X-Kite-Version", "3").header("Authorization", kiteConfig.getAuthHeader()).GET().build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) { rateLimiter.tripCircuitBreaker(15000L); return result; }
            if (response.statusCode() < 200 || response.statusCode() >= 300) return result;

            JsonNode json = objectMapper.readTree(response.body());
            if (!"success".equals(json.get("status").asText())) {
                return result;
            }
            rateLimiter.recordSuccessfulResponse();
            JsonNode data = json.get("data");
            for (String symbol : symbols) {
                JsonNode sNode = data.get(symbol);
                if (sNode == null) continue;
                JsonNode ohlc = sNode.get("ohlc");
                if (ohlc == null) continue;
                // OHLC contains high from yesterday
                double yesterdayHigh = ohlc.get("high").asDouble();
                result.put(symbol, yesterdayHigh);
            }
        } catch (Exception e) {
        }
        return result;
    }

    /**
     * Fetch complete quote data including circuit limits and OHLC for given symbols
     * Returns map of symbol -> Instrument with populated circuit limits and OHLC data
     */
    public Map<String, Instrument> getQuoteData(List<String> symbols) {
        Map<String, Instrument> result = new HashMap<>();
        try {
            if (symbols == null || symbols.isEmpty()) {
                return result;
            }

            // Build query string: i=NSE:INFY&i=NSE:TCS...
            StringBuilder query = new StringBuilder();
            for (int i = 0; i < symbols.size(); i++) {
                if (i > 0) query.append("&");
                query.append("i=").append(encodeKiteQueryValue(symbols.get(i)));
            }

            String url = kiteConfig.getBaseUrl() + "/quote?" + query;
            rateLimiter.acquire("quote.instrumentData");
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) { rateLimiter.tripCircuitBreaker(15000L); return result; }
            if (response.statusCode() < 200 || response.statusCode() >= 300) return result;
            JsonNode json = objectMapper.readTree(response.body());

            if (!"success".equals(json.get("status").asText())) {
                return result;
            }
            rateLimiter.recordSuccessfulResponse();

            JsonNode data = json.get("data");
            for (String symbol : symbols) {
                JsonNode sNode = data.get(symbol);
                if (sNode == null) continue;

                Instrument instrument = new Instrument();
                instrument.setTradingSymbol(symbol.replace("NSE:", ""));

                // Parse circuit limits
                JsonNode upperCircuit = sNode.get("upper_circuit_limit");
                JsonNode lowerCircuit = sNode.get("lower_circuit_limit");
                if (upperCircuit != null && !upperCircuit.isNull()) {
                    instrument.setUpperCircuitLimit(upperCircuit.asDouble());
                }
                if (lowerCircuit != null && !lowerCircuit.isNull()) {
                    instrument.setLowerCircuitLimit(lowerCircuit.asDouble());
                }

                // Parse OHLC data
                JsonNode ohlc = sNode.get("ohlc");
                if (ohlc != null) {
                    JsonNode open = ohlc.get("open");
                    JsonNode high = ohlc.get("high");
                    JsonNode low = ohlc.get("low");
                    JsonNode close = ohlc.get("close");

                    if (open != null && !open.isNull()) {
                        instrument.setTodayOpenPrice(open.asDouble());
                    }
                }

                result.put(instrument.getTradingSymbol(), instrument);
            }
        } catch (Exception e) {
            System.err.println("❌ Error fetching quote data: " + e.getMessage());
            e.printStackTrace();
        }
        return result;
    }


    /**
     * Calculate current Kite CNC sellable inventory from the separate holding buckets.
     *
     * Kite reports settled quantity, T1 quantity and pledged collateral quantity
     * separately. All three can be sold using CNC subject to the broker/exchange's
     * normal RMS and depository authorisation checks. used_quantity is not subtracted
     * again because the quantity fields already represent the current holdings state;
     * subtracting it again would double-count a sale.
     *
     * Missing or malformed quantity fields fail closed (null).
     */
    private Integer calculateKiteSellableHoldingQuantity(JsonNode holdingNode) {
        if (holdingNode == null) return null;

        JsonNode settledNode = holdingNode.get("quantity");
        JsonNode t1Node = holdingNode.get("t1_quantity");
        JsonNode collateralNode = holdingNode.get("collateral_quantity");
        JsonNode usedNode = holdingNode.get("used_quantity");

        if (settledNode == null || !settledNode.canConvertToInt()
                || t1Node == null || !t1Node.canConvertToInt()
                || collateralNode == null || !collateralNode.canConvertToInt()) {
            return null;
        }

        long settledQuantity = settledNode.asLong();
        long t1Quantity = t1Node.asLong();
        long collateralQuantity = collateralNode.asLong();
        if (settledQuantity < 0 || t1Quantity < 0 || collateralQuantity < 0) {
            return null;
        }
        if (usedNode != null && usedNode.canConvertToInt() && usedNode.asLong() < 0) {
            return null;
        }

        long sellableQuantity = settledQuantity + t1Quantity + collateralQuantity;
        if (sellableQuantity > Integer.MAX_VALUE) return null;
        return (int) sellableQuantity;
    }

    public List<Position> getHoldings() {
        List<Position> holdings = new ArrayList<>();

        try {
            // 🚦 Rate limiting
            rateLimiter.acquire("getHoldings");

            // Call Kite API: GET /portfolio/holdings
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/portfolio/holdings"))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteHoldings] HTTP 429; authoritative snapshot unavailable.");
                return null;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                System.err.println("❌ Kite holdings request failed with HTTP " + response.statusCode());
                return null;
            }

            JsonNode json = objectMapper.readTree(response.body());

            // Check if API call was successful
            if (json == null || !"success".equals(json.path("status").asText())) {
                System.err.println("❌ [KiteSnapshot][CNC] /portfolio/holdings returned unsuccessful status: "
                        + (json == null ? "empty JSON response" : json.path("message").asText("missing/unsuccessful status"))
                        + "; rejecting snapshot.");
                return null;
            }

            rateLimiter.recordSuccessfulResponse();
            // Parse the data array
            JsonNode data = json.get("data");

            // 🔍 DEBUG: Check data node
            if (data == null || !data.isArray()) {
                System.err.println("❌ [KiteSnapshot][CNC] /portfolio/holdings response is missing data array; rejecting snapshot.");
                return null;
            }

            if (data.isArray()) {
                for (JsonNode holdingNode : data) {
                    try {
                        String symbol = holdingNode.path("tradingsymbol").asText(null);
                        JsonNode averageNode = holdingNode.get("average_price");
                        Integer quantityValue = calculateKiteSellableHoldingQuantity(holdingNode);
                        if (symbol == null || symbol.trim().isEmpty() || quantityValue == null) {
                            System.err.println("❌ [KiteSnapshot][CNC] Malformed holding row (symbol or quantity buckets missing/invalid); rejecting entire snapshot: "
                                    + holdingNode);
                            return null;
                        }
                        int quantity = quantityValue;
                        // A zero-sellable row is valid broker evidence even when the broker
                        // omits average_price after a fully sold holding.
                        if (quantity <= 0) continue;
                        if (averageNode == null || !averageNode.isNumber() || averageNode.asDouble() <= 0) {
                            System.err.println("❌ [KiteSnapshot][CNC] Positive holding inventory for " + symbol
                                    + " has no valid average_price; rejecting entire snapshot.");
                            return null;
                        }
                        double avgPrice = averageNode.asDouble();

                        // Create Position object with HOLDING type
                        // Strategy will be set later when reconciling with existing positions
                        Position position = new Position(
                                symbol,
                                quantity,
                                avgPrice,
                                0, // target will be calculated later
                                true, // open
                                "Dip-Accumulator-Momentum", // strategy placeholder - will be updated during reconciliation
                                null, // entryOrderId
                                null, // stopLossOrderId
                                null, // targetOrderId
                                Position.PositionType.HOLDING
                        );

                        // ===== ENRICHMENT: Restore entryType from local metadata store =====
                        // Try to find metadata for this holding with default strategy first
                        HoldingMetadata metadata = holdingMetadataRepository.get(symbol, "Dip-Accumulator-Momentum");
                        if (metadata == null) metadata = holdingMetadataRepository.findUniqueBySymbol(symbol);
                        if (metadata != null) {
                            metadata.enrichPosition(position);
                            // When the symbol has one unambiguous metadata row, restore its
                            // original strategy as well as entry attribution.
                            if (metadata.getStrategy() != null && !metadata.getStrategy().trim().isEmpty()) {
                                position.setStrategy(metadata.getStrategy());
                            }
                            //System.out.println("✅ Enriched holding with metadata: " + symbol +
                                         //    " | EntryType: " + position.getEntryType() +
                                          //   " | Strategy: " + metadata.getStrategy());
                        }

                        holdings.add(position);
                    } catch (Exception e) {
                        System.err.println("❌ Invalid row in Kite holdings snapshot; rejecting snapshot: " + e.getMessage());
                        return null;
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("❌ Error fetching holdings: " + e.getMessage());
            e.printStackTrace();
            return null;
        }
        return holdings;
    }

    /**
     * Fetch current positions (both MIS intraday and net positions) from Kite API
     * Returns only day positions with positive quantity
     *
     * @return List of Position objects representing today's intraday positions
     */
    public List<Position> getPositions() {
        List<Position> positions = new ArrayList<>();

        try {
            // 🚦 Rate limiting
            rateLimiter.acquire("getPositions");

            // Call Kite API: GET /portfolio/positions
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/portfolio/positions"))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KitePositions] HTTP 429; authoritative snapshot unavailable.");
                return null;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                System.err.println("❌ [KiteSnapshot][MIS] /portfolio/positions failed: HTTP " + response.statusCode()
                        + ", body=" + abbreviate(response.body(), 500));
                return null;
            }
            JsonNode json = objectMapper.readTree(response.body());
            if (json == null || !"success".equals(json.path("status").asText())) {
                System.err.println("❌ [KiteSnapshot][MIS] /portfolio/positions returned unsuccessful status: "
                        + (json == null ? "empty JSON response" : json.path("message").asText("missing/unsuccessful status")));
                return null;
            }
            rateLimiter.recordSuccessfulResponse();
            JsonNode data = json.get("data");
            if (data == null || !data.isObject() || !data.has("day") || !data.get("day").isArray()) {
                System.err.println("❌ [KiteSnapshot][MIS] /portfolio/positions response is missing data.day array; rejecting snapshot.");
                return null;
            }

            // Get "day" positions (MIS intraday positions)
            JsonNode dayPositions = data.get("day");
            if (dayPositions != null && dayPositions.isArray()) {
                for (JsonNode posNode : dayPositions) {
                    try {
                        String symbol = posNode.path("tradingsymbol").asText(null);
                        JsonNode quantityNode = posNode.get("quantity");
                        JsonNode averageNode = posNode.get("average_price");
                        String product = posNode.path("product").asText(null);

                        if (symbol == null || symbol.trim().isEmpty()
                                || quantityNode == null || !quantityNode.canConvertToInt()
                                || (!"MIS".equalsIgnoreCase(product) && !"CNC".equalsIgnoreCase(product))) {
                            System.err.println("❌ [KiteSnapshot][MIS] Invalid position row (symbol/quantity/product); rejecting entire snapshot: "
                                    + posNode);
                            return null;
                        }
                        // The day array can contain CNC activity, but CNC net inventory
                        // is sourced only from /portfolio/holdings to avoid double-counting.
                        if (!"MIS".equalsIgnoreCase(product)) continue;
                        int quantity = quantityNode.asInt();
                        if (quantity < 0) {
                            System.err.println("🚨 [KiteSnapshot][MIS] Negative net quantity for " + symbol + ": "
                                    + quantity + "; rejecting snapshot to avoid masking a short position.");
                            return null;
                        }
                        if (quantity == 0) continue;
                        if (averageNode == null || !averageNode.isNumber()
                                || !Double.isFinite(averageNode.asDouble()) || averageNode.asDouble() <= 0) {
                            System.err.println("❌ [KiteSnapshot][MIS] Positive inventory for " + symbol
                                    + " has invalid average_price; rejecting entire snapshot.");
                            return null;
                        }
                        double avgPrice = averageNode.asDouble();

                        // Create Position object with INTRADAY type
                        Position position = new Position(
                                symbol,
                                quantity,
                                avgPrice,
                                0, // target will be set during reconciliation
                                true, // open
                                "Dip-Accumulator-Momentum", // default strategy - will be updated during reconciliation
                                null, // entryOrderId
                                null, // stopLossOrderId
                                null, // targetOrderId
                                Position.PositionType.INTRADAY
                        );

                        positions.add(position);
                    } catch (Exception rowException) {
                        System.err.println("❌ Invalid row in Kite positions snapshot; rejecting snapshot: " + rowException.getMessage());
                        return null;
                    }
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
            return null;
        }

        return positions;
    }

    public void convertToHolding(String symbol, int qty) {

        try {
            // 🚦 Rate limiting
            rateLimiter.acquire("convertToHolding");

            String body = "tradingsymbol=" + encodeKiteFormValue(symbol) +
                    "&exchange=NSE" +
                    "&position_type=day" +        // MIS position
                    "&transaction_type=BUY" +
                    "&quantity=" + qty +
                    "&old_product=MIS" +
                    "&new_product=CNC";

            // ===== OPTIMIZATION: Request with timeout to prevent hanging =====
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/portfolio/positions"))
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .timeout(java.time.Duration.ofMillis(3000))  // 3 second timeout for position conversion
                    .PUT(HttpRequest.BodyPublishers.ofString(body))
                    .build();

            HttpResponse<String> response =
                    httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                throw new RuntimeException("Kite HTTP 429 while converting " + symbol + "; no retry was attempted.");
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new RuntimeException("Kite HTTP " + response.statusCode() + " while converting " + symbol);
            }

            // Validate response
            JsonNode json = objectMapper.readTree(response.body());

            // Check for API errors
            if (!"success".equals(json.get("status").asText())) {
                String errorMsg = json.has("message") ? json.get("message").asText() : "Unknown error";

                // ===== CIRCUIT BREAKER: Detect rate limit error from Kite =====
                if (errorMsg.contains("Maximum allowed order requests exceeded") ||
                    errorMsg.contains("Too many requests") ||
                    errorMsg.contains("Rate limit exceeded")) {
                    System.err.println("🚨🚨🚨 KITE RATE LIMIT ERROR DETECTED in convertToHolding! Triggering circuit breaker");
                    rateLimiter.tripCircuitBreaker();
                }

                System.err.println("❌ Kite API Error converting " + symbol + " to holding: " + errorMsg);
                System.err.println("   Full response: " + response.body());
                throw new RuntimeException("Failed to convert to holding: " + errorMsg);
            }

            System.out.println("✅ Successfully converted " + symbol + " (qty=" + qty + ") from MIS to CNC");

        } catch (Exception e) {
            System.err.println("❌ Exception converting " + symbol + " to holding: " + e.getMessage());
            e.printStackTrace();
            throw new RuntimeException("Failed to convert to holding", e);
        }
    }


    /**
     * Fetch one authoritative Kite order-book snapshot.
     *
     * @return parsed order book, including an empty list when the broker
     *         successfully reports no orders; null when the request/response
     *         cannot be trusted. Safety-critical reconciliation must fail
     *         closed on null rather than treating an API failure as an empty book.
     */
    public List<Order> fetchOrdersSnapshot() {
        List<Order> orders = new ArrayList<>();
        try {
            rateLimiter.acquire("getAllOrders");
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/orders"))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteOrders] HTTP 429; order-book snapshot unavailable.");
                return null;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                System.err.println("❌ Kite order-book request failed with HTTP " + response.statusCode());
                return null;
            }

            JsonNode json = objectMapper.readTree(response.body());
            if (json == null || !"success".equals(json.path("status").asText())) {
                System.err.println("❌ Kite order-book response was not successful: "
                        + (json == null ? "empty response" : json.path("message").asText("unknown error")));
                return null;
            }

            rateLimiter.recordSuccessfulResponse();
            JsonNode data = json.get("data");
            if (data == null || !data.isArray()) {
                System.err.println("❌ Kite order-book response has no valid data array");
                return null;
            }

            for (JsonNode orderNode : data) {
                try {
                    orders.add(objectMapper.treeToValue(orderNode, Order.class));
                } catch (Exception parseException) {
                    System.err.println("❌ Failed to parse Kite order-book row; rejecting snapshot: "
                            + parseException.getMessage());
                    return null;
                }
            }
            return orders;
        } catch (Exception e) {
            System.err.println("❌ Failed to fetch authoritative Kite order-book snapshot: " + e.getMessage());
            return null;
        }
    }

    /**
     * Legacy-compatible order-book fetch. Existing callers retain the original
     * partial-parse/empty-on-error behavior; safety-critical recovery uses the
     * strict fetchOrdersSnapshot() method above.
     */
    public List<Order> fetchOrders() {
        List<Order> orders = new ArrayList<>();
        try {
            rateLimiter.acquire("getAllOrders");
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/orders"))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) {
                rateLimiter.tripCircuitBreaker(15000L);
                System.err.println("[KiteOrders] Legacy order-book request received HTTP 429.");
                return orders;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) return orders;
            JsonNode json = objectMapper.readTree(response.body());
            if (!"success".equals(json.get("status").asText())) {
                return orders;
            }

            JsonNode data = json.get("data");
            if (data != null && data.isArray()) {
                for (JsonNode orderNode : data) {
                    try {
                        orders.add(objectMapper.treeToValue(orderNode, Order.class));
                    } catch (Exception e) {
                        System.err.println("Failed to parse order: " + e.getMessage());
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
        return orders;
    }

    public List<Instrument> populateInstrumentsData() {
        List<Instrument> instruments = new ArrayList<>();
        try {

            rateLimiter.acquire("instruments.download");
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(kiteConfig.getBaseUrl() + "/instruments"))
                    .header("X-Kite-Version", "3")
                    .header("Authorization", kiteConfig.getAuthHeader())
                    .GET()
                    .build();

            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 429) { rateLimiter.tripCircuitBreaker(15000L); return instruments; }
            if (response.statusCode() < 200 || response.statusCode() >= 300) return instruments;

            rateLimiter.recordSuccessfulResponse();
            // The response is in CSV format, not JSON
            // Parse CSV using OpenCSV library
            instruments = new CsvToBeanBuilder<Instrument>(new StringReader(response.body()))
                    .withType(Instrument.class)
                    .withIgnoreLeadingWhiteSpace(true)
                    .withFilter(line -> Objects.equals(line[9], "EQ"))
                    .build()
                    .parse();

        } catch (Exception e) {
            System.err.println("❌ Error fetching instruments: " + e.getMessage());
            e.printStackTrace();
        }
        return instruments;
    }

    public Double getMargin(){
        rateLimiter.acquire("getMargin");
        KiteConnect kiteConnect = new KiteConnect(kiteConfig.getApiKey());
        kiteConnect.setAccessToken(kiteConfig.getAccessToken());
        try {
            Margin equityMargin =  kiteConnect.getMargins().get("equity");

            // Get 'net' field
            Field netField =  equityMargin.getClass().getDeclaredField("net");
            netField.setAccessible(true);
            String netValue = (String) netField.get(equityMargin);
            double net = Double.parseDouble(netValue);

            // Get 'available' nested object
            Field availableField =  equityMargin.getClass().getDeclaredField("available");
            availableField.setAccessible(true);
            Object available = availableField.get(equityMargin);

            // Get 'collateral' field from 'available' object
            Field collateralField = available.getClass().getDeclaredField("collateral");
            collateralField.setAccessible(true);
            String collateralValue = (String) collateralField.get(available);
            double collateral = Double.parseDouble(collateralValue);

            // Logic: If (net - collateral) >= 3 lakhs, return net; otherwise return (net - collateral).
            // In LOW cash-flow mode the 3L "return net" rule is skipped entirely —
            // we always return the (net - collateral) difference.
            double difference = net - collateral;
            if (!cashFlowModeService.isSkipNetThreshold() && difference >= 300000) {
                System.out.println("💰 Margin: net=" + net + ", collateral=" + collateral + " → returning net (difference >= 3L)");
                return net;
            } else {
                System.out.println("💰 Margin: net=" + net + ", collateral=" + collateral + " → returning difference=" + difference);
                return difference;
            }
        } catch (Exception | KiteException e) {
            e.printStackTrace();
        }
        return null;
    }
}