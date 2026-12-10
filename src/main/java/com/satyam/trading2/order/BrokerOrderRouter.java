package com.satyam.trading2.order;

import com.satyam.trading2.broker.Broker;
import com.satyam.trading2.broker.KiteBrokerProvider;
import com.satyam.trading2.broker.ExecutionRoute;
import com.satyam.trading2.broker.model.BrokerOrderResponse;
import com.satyam.trading2.broker.model.BrokerOrderStatus;
import com.satyam.trading2.broker.model.OrderRequest;
import com.satyam.trading2.broker.model.OrderType;
import com.satyam.trading2.broker.model.ProductType;
import com.satyam.trading2.broker.model.TransactionType;
import com.satyam.trading2.datamodel.Order;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.PendingOrderState;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.TradeSide;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.service.OrderServiceV2;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Kite-only order placement/cancellation guard used by trailing and target
 * schedulers. Every SELL is authorized against fresh Kite inventory and the
 * broker order book. Non-Kite SELL execution intentionally fails closed in this
 * phase; other broker integrations are out of scope.
 */
@Component
@RequiredArgsConstructor
public class BrokerOrderRouter {

    private final OrderServiceV2 orderServiceV2;
    private final KiteBrokerProvider kiteBrokerProvider;
    private final PendingOrderRepository pendingOrderRepository;
    private final PositionManager positionManager;

    /** The ExecutionRoute that owns this position (defaults to KITE). */
    public ExecutionRoute routeOf(Position position) {
        if (position == null) return null;
        if (position.getExecutionRoute() != null) return position.getExecutionRoute();
        String broker = position.getBroker();
        if (broker == null || broker.trim().isEmpty()) return ExecutionRoute.KITE;
        try {
            return ExecutionRoute.valueOf(broker.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException ignored) {
            // An explicit unknown broker label is not a legacy Kite row: fail closed.
            return null;
        }
    }

    /** Stable broker key for position-scoped locks and pending-order lookups.
     * Unknown explicit labels are preserved as keys but are never executable.
     */
    public String brokerOf(Position position) {
        if (position == null) return null;
        String broker = position.getBroker();
        if (broker != null && !broker.trim().isEmpty()) {
            return broker.trim().toUpperCase(java.util.Locale.ROOT);
        }
        ExecutionRoute route = routeOf(position);
        return route != null ? route.name() : null;
    }

    /** True if this position is owned by Kite (uses OrderServiceV2). */
    public boolean isKite(Position position) {
        return routeOf(position) == ExecutionRoute.KITE;
    }

    /** Cancel an order at the broker that owns the position. */
    public void cancelViaBroker(Position position, String orderId) {
        if (orderId == null) return;
        if (isKite(position)) {
            orderServiceV2.cancelOrder(orderId);
        } else {
            Broker broker = kiteBrokerProvider.getBroker(routeOf(position));
            if (broker == null) {
                System.err.println("🛑 [BrokerOrderRouter] Cannot cancel " + orderId + ": owning broker "
                        + routeOf(position) + " is unavailable; refusing fallback to another broker.");
                return;
            }
            broker.cancelOrder(orderId);
        }
    }

    /**
     * Current status of an order at the broker that owns the position. Works for
     * KITE too (KiteBroker.getOrderStatus reads from OrderServiceV2). Returns null
     * if the order can't be found or the lookup fails.
     */
    public BrokerOrderStatus getOrderStatus(Position position, String orderId) {
        if (orderId == null) return null;
        try {
            Broker broker = kiteBrokerProvider.getBroker(routeOf(position));
            if (broker == null) {
                System.err.println("🛑 [BrokerOrderRouter] Cannot verify " + orderId + ": owning broker "
                        + routeOf(position) + " is unavailable.");
                return null;
            }
            return broker.getOrderStatus(orderId);
        } catch (Exception e) {
            System.err.println("⚠️ [BrokerOrderRouter] Failed to fetch status for order "
                    + orderId + ": " + e.getMessage());
            return null;
        }
    }

    /**
     * Snapshot-aware status lookup. For KITE positions the status is resolved from
     * a pre-fetched orders snapshot (one GET /orders shared across the whole cycle)
     * instead of re-fetching per order. Non-KITE positions (or a null snapshot)
     * fall back to the per-order broker lookup above.
     */
    public BrokerOrderStatus getOrderStatus(Position position, String orderId, List<Order> kiteOrdersSnapshot) {
        if (orderId == null) return null;
        if (!isKite(position) || kiteOrdersSnapshot == null) {
            return getOrderStatus(position, orderId);
        }
        Order match = kiteOrdersSnapshot.stream()
                .filter(o -> orderId.equals(o.getOrderId()))
                .findFirst()
                .orElse(null);
        if (match == null) return null; // not in order book → treat as gone
        return mapKiteStatus(match.getStatus(), match.getFilledQuantity(), match.getQuantity());
    }

    /** Mirrors KiteBroker.mapKiteStatus so snapshot lookups map identically. */
    private long parseKiteOrderTimestampMillis(String timestamp) {
        if (timestamp == null || timestamp.trim().isEmpty()) return -1L;
        java.time.format.DateTimeFormatter[] formats = {
                java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"),
                java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")
        };
        for (java.time.format.DateTimeFormatter format : formats) {
            try {
                return java.time.LocalDateTime.parse(timestamp, format)
                        .atZone(java.time.ZoneId.of("Asia/Kolkata")).toInstant().toEpochMilli();
            } catch (java.time.format.DateTimeParseException ignored) {
                // Try Kite's alternate timestamp format.
            }
        }
        return -1L;
    }

    private BrokerOrderStatus mapKiteStatus(String kiteStatus, Integer filledQty, Integer totalQty) {
        if (kiteStatus == null) return null;
        switch (kiteStatus) {
            case "COMPLETE":  return BrokerOrderStatus.COMPLETE;
            case "REJECTED":  return BrokerOrderStatus.REJECTED;
            case "CANCELLED": return BrokerOrderStatus.CANCELLED;
            case "TRIGGER PENDING": return BrokerOrderStatus.TRIGGER_PENDING;
            case "OPEN":
            case "UPDATE":
                int filled = filledQty != null ? filledQty : 0;
                int total = totalQty != null ? totalQty : 0;
                if (filled > 0 && filled < total) {
                    return BrokerOrderStatus.PARTIALLY_FILLED;
                }
                return BrokerOrderStatus.OPEN;
            // Unknown broker statuses must fail closed. Treating an unfamiliar
            // terminal/working state as OPEN could make cancellation logic act on
            // stale assumptions about remaining inventory.
            default:
                return null;
        }
    }

    /**
     * Place/replace a TARGET sell. KITE keeps updateTargetOrder (which cancels the
     * prior target and dedups holdings); non-KITE cancels the prior target then
     * places a fresh LIMIT SELL at the owning broker.
     * @return broker order id, or null on failure.
     */
    public String placeTargetSell(Position position, String symbol, double price, int qty,
                                  String oldTargetOrderId, boolean isHolding, String strategy) {
        if (position == null || qty <= 0 || symbol == null || strategy == null) {
            System.err.println("🛑 [BrokerOrderRouter] Refusing invalid target SELL request.");
            return null;
        }
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (!hasSellCapacity(position, symbol, qty, oldTargetOrderId)) {
                System.err.println("🛑 [BrokerOrderRouter] Refusing target SELL for " + symbol
                        + ": requested quantity exceeds broker long quantity after reservations.");
                return null;
            }
            if (isKite(position)) {
                // OrderServiceV2 performs the Kite order-book scan, cancellation
                // confirmation and zero-fill check under the same broker+symbol lock.
                String replacementId = SellOrderAuthorizationContext.withAuthorization(
                        () -> orderServiceV2.updateTargetOrder(
                                position, symbol, price, qty, oldTargetOrderId, isHolding, strategy));
                if (replacementId != null && oldTargetOrderId != null
                        && !retirePendingSell(position, oldTargetOrderId)) {
                    // Keep the accepted replacement ID flowing back to the caller so
                    // it can be persisted; reconciliation must repair the old local
                    // pending record before any further replacement is attempted.
                    System.err.println("🚨 [BrokerOrderRouter] Replacement SELL " + replacementId
                            + " accepted but old pending record " + oldTargetOrderId
                            + " could not be retired; reconcile immediately.");
                }
                return replacementId;
            }
            if (oldTargetOrderId != null) {
                if (!cancelAndConfirmSell(position, oldTargetOrderId, 2500L)) {
                    System.err.println("🛑 [BrokerOrderRouter] Refusing replacement SELL for " + symbol
                            + ": previous order " + oldTargetOrderId
                            + " is not confirmed terminal with zero fills.");
                    return null;
                }
                if (!retirePendingSell(position, oldTargetOrderId)) {
                    System.err.println("🛑 [BrokerOrderRouter] Refusing replacement SELL for " + symbol
                            + ": confirmed cancellation could not be persisted locally for " + oldTargetOrderId);
                    return null;
                }
            }
            return placeLimitSellViaBroker(position, symbol, price, qty, isHolding, strategy);
        }
    }

    /**
     * Cancel an existing SELL and confirm it is terminal with exactly zero fills.
     * A CANCELLED status by itself is insufficient because an order may have
     * partially filled before cancellation. Missing status/fill data fails closed.
     */
    public boolean cancelAndConfirmSell(Position position, String orderId, long timeoutMillis) {
        if (orderId == null) return true;
        if (position == null) return false;

        Order kiteOrder = isKite(position) ? findKiteOrder(orderId) : null;
        BrokerOrderStatus status = isKite(position)
                ? (kiteOrder == null ? null : mapKiteStatus(
                        kiteOrder.getStatus(), kiteOrder.getFilledQuantity(), kiteOrder.getQuantity()))
                : getOrderStatus(position, orderId);
        Integer filled = isKite(position)
                ? (kiteOrder == null ? null : kiteOrder.getFilledQuantity())
                : getFilledQuantity(position, orderId);

        if (status == BrokerOrderStatus.COMPLETE) {
            return false;
        }
        if (status == BrokerOrderStatus.CANCELLED || status == BrokerOrderStatus.REJECTED) {
            return Integer.valueOf(0).equals(filled) && retirePendingSell(position, orderId);
        }

        // Even if the order has partial fills, request cancellation of its still-live
        // remainder. We will refuse replacement afterward unless the terminal broker
        // snapshot proves zero fills; the caller must reconcile any observed fills.
        cancelViaBroker(position, orderId);
        long lastCancelAttempt = System.currentTimeMillis();
        long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMillis);
        do {
            try {
                Thread.sleep(250L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }

            if (isKite(position)) {
                kiteOrder = findKiteOrder(orderId);
                status = kiteOrder == null ? null : mapKiteStatus(
                        kiteOrder.getStatus(), kiteOrder.getFilledQuantity(), kiteOrder.getQuantity());
                filled = kiteOrder == null ? null : kiteOrder.getFilledQuantity();
            } else {
                status = getOrderStatus(position, orderId);
                filled = getFilledQuantity(position, orderId);
            }

            if (status == BrokerOrderStatus.COMPLETE) {
                return false;
            }
            if (status == BrokerOrderStatus.CANCELLED || status == BrokerOrderStatus.REJECTED) {
                return Integer.valueOf(0).equals(filled) && retirePendingSell(position, orderId);
            }

            // If the broker still reports a live/unknown order after the first
            // cancellation request, retry once per second while holding the
            // broker-symbol lock. Never place a replacement merely because a
            // cancel request was sent.
            long now = System.currentTimeMillis();
            if (now - lastCancelAttempt >= 1000L && now < deadline) {
                cancelViaBroker(position, orderId);
                lastCancelAttempt = now;
            }
        } while (System.currentTimeMillis() < deadline);
        return false;
    }

    /** Mark the matching local SELL record terminal only after broker-confirmed zero-fill cancellation. */
    private boolean retirePendingSell(Position position, String orderId) {
        try {
            pendingOrderRepository.findByBrokerAndBrokerOrderId(brokerOf(position), orderId)
                    .ifPresent(pending -> {
                        PendingOrderState previousState = pending.getState();
                        long previousUpdatedTime = pending.getUpdatedTime();
                        pending.markCancelled();
                        try {
                            pendingOrderRepository.save(pending);
                        } catch (java.io.IOException e) {
                            // Repository maps hold the same object reference, so roll
                            // the in-memory state back as well as refusing replacement.
                            pending.setState(previousState);
                            pending.setUpdatedTime(previousUpdatedTime);
                            throw new IllegalStateException("Failed to persist cancelled SELL " + orderId, e);
                        }
                    });
            return true;
        } catch (RuntimeException e) {
            System.err.println("🛑 [BrokerOrderRouter] Cancellation was confirmed but local state could not be retired for "
                    + orderId + ": " + e.getMessage());
            return false;
        }
    }

    /** Fetch one Kite order-book snapshot and resolve the requested order from it. */
    private Order findKiteOrder(String orderId) {
        List<Order> snapshot = orderServiceV2.fetchOrdersSnapshot();
        if (snapshot == null) return null;
        return snapshot.stream()
                .filter(java.util.Objects::nonNull)
                .filter(o -> orderId.equals(o.getOrderId()))
                .findFirst()
                .orElse(null);
    }

    private Integer getFilledQuantity(Position position, String orderId) {
        try {
            Broker broker = kiteBrokerProvider.getBroker(routeOf(position));
            if (broker == null) {
                System.err.println("🛑 [BrokerOrderRouter] Cannot verify fills for " + orderId
                        + ": owning broker " + routeOf(position) + " is unavailable.");
                return null;
            }
            return broker.getOrderFilledQuantity(orderId);
        } catch (Exception e) {
            System.err.println("⚠️ [BrokerOrderRouter] Unable to verify fills for " + orderId
                    + ": " + e.getMessage());
            return null;
        }
    }

    /**
     * Place a plain LIMIT SELL (no cancel-and-replace). KITE uses OrderServiceV2;
     * non-KITE routes to the owning broker.
     * @return broker order id, or null on failure.
     */
    public String placeLimitSell(Position position, String symbol, double price, int qty,
                                 boolean isHolding, String strategy) {
        if (position == null || symbol == null || qty <= 0 || strategy == null) {
            System.err.println("🛑 [BrokerOrderRouter] Refusing invalid plain SELL request.");
            return null;
        }
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (!hasSellCapacity(position, symbol, qty, null)) {
                System.err.println("🛑 [BrokerOrderRouter] Refusing plain SELL for " + symbol
                        + ": requested quantity exceeds broker long quantity after reservations.");
                return null;
            }
            if (isKite(position)) {
                return SellOrderAuthorizationContext.withAuthorization(
                        () -> orderServiceV2.placeRoutedSell(position, symbol, qty, price, isHolding, strategy));
            }
            return placeLimitSellViaBroker(position, symbol, price, qty, isHolding, strategy);
        }
    }

    /**
     * Request cancellation of a BUY order at its owning broker. EOD exit code must
     * still wait for the order event/reconciliation path to make the terminal fill
     * quantity durable before submitting any SELL.
     */
    public boolean requestBuyCancellation(PendingOrder pendingOrder) {
        if (pendingOrder == null || pendingOrder.getSide() != TradeSide.BUY) return false;
        String orderId = pendingOrder.getBrokerOrderId() != null
                ? pendingOrder.getBrokerOrderId() : pendingOrder.getOrderId();
        if (orderId == null) return false;
        ExecutionRoute route = pendingOrder.getExecutionRoute();
        if (route == null && "KITE".equalsIgnoreCase(pendingOrder.getBroker())) {
            route = ExecutionRoute.KITE;
        }
        // Never guess a non-Kite route from a missing persisted execution route.
        if (route == null) return false;
        Broker broker = kiteBrokerProvider.getBroker(route);
        if (broker == null) return false;
        broker.cancelOrder(orderId);
        return true;
    }

    /** True only when the owning broker adapter explicitly supports SELL SL-LIMIT. */
    public boolean supportsSellStopLossLimit(Position position) {
        // This trailing protection is intentionally enabled for Kite only.
        if (position == null || !isKite(position)) return false;
        Broker broker = kiteBrokerProvider.getBroker(ExecutionRoute.KITE);
        return broker != null && broker.supportsSellStopLossLimit();
    }

    /**
     * Place a broker-native SELL SL-LIMIT order after the same inventory and
     * outstanding-order checks used by ordinary SELLs. This is deliberately
     * routed through the owning broker and the SELL authorization context.
     */
    public String placeStopLossSell(Position position, String symbol, double triggerPrice,
                                    double limitPrice, int qty, String strategy) {
        if (position == null || symbol == null || qty <= 0 || strategy == null
                || !Double.isFinite(triggerPrice) || !Double.isFinite(limitPrice)
                || triggerPrice <= limitPrice || limitPrice <= 0) {
            System.err.println("[BrokerOrderRouter] Refusing invalid SELL SL-LIMIT request for " + symbol);
            return null;
        }
        if (!isKite(position)) {
            System.err.println("[BrokerOrderRouter] Refusing non-Kite trailing SL-LIMIT request for " + symbol);
            return null;
        }
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (!hasSellCapacity(position, symbol, qty, null)) {
                System.err.println("[BrokerOrderRouter] Refusing SELL SL-LIMIT for " + symbol
                        + ": broker-confirmed inventory/reservations do not authorize quantity " + qty);
                return null;
            }
            Broker broker = kiteBrokerProvider.getBroker(routeOf(position));
            if (broker == null) return null;
            if (!broker.supportsSellStopLossLimit()) {
                System.err.println("[BrokerOrderRouter] " + routeOf(position)
                        + " has no verified SELL SL-LIMIT adapter; refusing protective stop for " + symbol);
                return null;
            }
            // Keep the router authorization capability through the position-aware
            // Kite execution path. The generic KiteBroker.placeOrder entry point is
            // intentionally BUY-only and must not be weakened for SELLs.
            String orderId = SellOrderAuthorizationContext.withAuthorization(
                    () -> orderServiceV2.placeRoutedSell(position, symbol, qty,
                            limitPrice, triggerPrice, "SL",
                            position.getPositionType() == Position.PositionType.HOLDING, strategy));
            if (orderId != null) return orderId;
            System.err.println("[BrokerOrderRouter] Kite SL-LIMIT rejected/failed internally for " + symbol);
            return null;
        }
    }

    /** Read-only restart/timeout recovery for a previously submitted SL modification. */
    public boolean isStopLossModificationConfirmed(Position position, String orderId,
                                                    double triggerPrice, double limitPrice,
                                                    int quantity) {
        if (position == null || orderId == null || !isKite(position)) return false;
        List<Order> snapshot = orderServiceV2.fetchOrdersSnapshot();
        if (snapshot == null) return false;
        Order order = snapshot.stream().filter(java.util.Objects::nonNull)
                .filter(candidate -> orderId.equals(candidate.getOrderId())).findFirst().orElse(null);
        boolean holding = position.getPositionType() == Position.PositionType.HOLDING;
        boolean confirmed = order != null
                && position.getSymbol().equalsIgnoreCase(order.getTradingSymbol())
                && "SELL".equalsIgnoreCase(order.getTransactionType())
                && "SL".equalsIgnoreCase(order.getOrderType())
                && (holding ? "CNC" : "MIS").equalsIgnoreCase(order.getProduct())
                && order.getFilledQuantity() != null && order.getFilledQuantity() == 0
                && order.getQuantity() != null && order.getQuantity() == quantity
                && order.getPrice() != null && Math.abs(order.getPrice() - limitPrice) <= 1.0e-8
                && order.getTriggerPrice() != null && Math.abs(order.getTriggerPrice() - triggerPrice) <= 1.0e-8
                && ("OPEN".equalsIgnoreCase(order.getStatus())
                    || "TRIGGER PENDING".equalsIgnoreCase(order.getStatus())
                    || "UPDATE".equalsIgnoreCase(order.getStatus()));
        if (!confirmed) return false;
        PendingOrder pending = pendingOrderRepository
                .findByBrokerAndBrokerOrderId("KITE", orderId).orElse(null);
        if (pending == null || pending.getFilledQty() != 0 || !pending.isOpen()) return false;
        int previousQuantity = pending.getRequestQty();
        if (previousQuantity != quantity) {
            pending.setRequestQty(quantity);
            try {
                pendingOrderRepository.save(pending);
            } catch (java.io.IOException e) {
                pending.setRequestQty(previousQuantity);
                return false;
            }
        }
        return true;
    }

    /**
     * Modify a live Kite protective SL-LIMIT without releasing its SELL reservation.
     * The existing order must be unfilled and its quantity must remain unchanged.
     * Quantity changes deliberately use the guarded cancel/reconcile/replace path.
     */
    public OrderServiceV2.KiteModificationResult modifyStopLossSell(
            Position position, String orderId, double triggerPrice, double limitPrice,
            int quantity, String strategy) {
        if (position == null || orderId == null || !isKite(position)
                || !position.isOpen() || position.isExitProcessed()
                || quantity <= 0 || quantity != position.getTotalQuantity()
                || !Double.isFinite(triggerPrice) || !Double.isFinite(limitPrice)
                || triggerPrice <= limitPrice || limitPrice <= 0) {
            return OrderServiceV2.KiteModificationResult.UNKNOWN;
        }
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            String brokerName = "KITE";
            boolean holding = position.getPositionType() == Position.PositionType.HOLDING;
            String product = holding ? "CNC" : "MIS";
            PendingOrder pending = pendingOrderRepository
                    .findByBrokerAndBrokerOrderId(brokerName, orderId).orElse(null);
            if (pending == null || pending.getSide() != TradeSide.SELL || !pending.isOpen()
                    || pending.getFilledQty() != 0 || pending.isCompletionProcessed()) {
                return OrderServiceV2.KiteModificationResult.UNKNOWN;
            }

            List<Order> snapshot = orderServiceV2.fetchOrdersSnapshot();
            if (snapshot == null) return OrderServiceV2.KiteModificationResult.UNKNOWN;
            Order current = snapshot.stream().filter(java.util.Objects::nonNull)
                    .filter(order -> orderId.equals(order.getOrderId())).findFirst().orElse(null);
            if (current == null || !position.getSymbol().equalsIgnoreCase(current.getTradingSymbol())
                    || !"SELL".equalsIgnoreCase(current.getTransactionType())
                    || !"SL".equalsIgnoreCase(current.getOrderType())
                    || !product.equalsIgnoreCase(current.getProduct())
                    || current.getQuantity() == null || current.getQuantity() != pending.getRequestQty()
                    || current.getFilledQuantity() == null || current.getFilledQuantity() != 0
                    || !("OPEN".equalsIgnoreCase(current.getStatus())
                        || "TRIGGER PENDING".equalsIgnoreCase(current.getStatus())
                        || "UPDATE".equalsIgnoreCase(current.getStatus()))) {
                return OrderServiceV2.KiteModificationResult.UNKNOWN;
            }

            Broker broker = kiteBrokerProvider.getBroker(ExecutionRoute.KITE);
            if (broker == null) return OrderServiceV2.KiteModificationResult.UNKNOWN;
            Integer inventory;
            try {
                inventory = broker.getNetSellableQuantity(position.getSymbol(), holding);
            } catch (Exception e) {
                return OrderServiceV2.KiteModificationResult.UNKNOWN;
            }
            if (inventory == null || inventory < 0) return OrderServiceV2.KiteModificationResult.UNKNOWN;

            long localInventory = positionManager.getPositionsForSymbol(position.getSymbol()).values().stream()
                    .filter(java.util.Objects::nonNull)
                    .filter(Position::isOpen)
                    .filter(p -> !p.isExitProcessed())
                    .filter(p -> brokerName.equalsIgnoreCase(p.getBroker() == null ? "KITE" : p.getBroker()))
                    .filter(p -> p.getPositionType() == position.getPositionType())
                    .mapToLong(p -> Math.max(0, p.getTotalQuantity())).sum();
            if (localInventory != inventory) return OrderServiceV2.KiteModificationResult.UNKNOWN;

            long otherLiveReservations = 0L;
            for (Order brokerOrder : snapshot) {
                if (brokerOrder == null || !position.getSymbol().equalsIgnoreCase(brokerOrder.getTradingSymbol())
                        || !"SELL".equalsIgnoreCase(brokerOrder.getTransactionType())
                        || !product.equalsIgnoreCase(brokerOrder.getProduct())
                        || orderId.equals(brokerOrder.getOrderId())) continue;
                String otherId = brokerOrder.getOrderId();
                if (otherId == null || brokerOrder.getFilledQuantity() == null
                        || brokerOrder.getQuantity() == null
                        || brokerOrder.getFilledQuantity() < 0
                        || brokerOrder.getFilledQuantity() > brokerOrder.getQuantity()) {
                    return OrderServiceV2.KiteModificationResult.UNKNOWN;
                }
                String status = brokerOrder.getStatus();
                boolean live = "OPEN".equalsIgnoreCase(status) || "UPDATE".equalsIgnoreCase(status)
                        || "TRIGGER PENDING".equalsIgnoreCase(status)
                        || "PARTIALLY FILLED".equalsIgnoreCase(status);
                if (live) {
                    PendingOrder other = pendingOrderRepository
                            .findByBrokerAndBrokerOrderId(brokerName, otherId).orElse(null);
                    if (other == null || !other.isOpen() || other.getSide() != TradeSide.SELL
                            || other.getRequestQty() != brokerOrder.getQuantity()
                            || other.getFilledQty() != brokerOrder.getFilledQuantity()
                            || (other.getFilledQty() > 0 && !other.isCompletionProcessed())) {
                        return OrderServiceV2.KiteModificationResult.UNKNOWN;
                    }
                    otherLiveReservations += Math.max(0,
                            brokerOrder.getQuantity() - brokerOrder.getFilledQuantity());
                } else if (!("CANCELLED".equalsIgnoreCase(status)
                        || "REJECTED".equalsIgnoreCase(status) || "COMPLETE".equalsIgnoreCase(status))) {
                    return OrderServiceV2.KiteModificationResult.UNKNOWN;
                }
            }
            if ((long) inventory - otherLiveReservations < quantity) {
                return OrderServiceV2.KiteModificationResult.UNKNOWN;
            }

            OrderServiceV2.KiteModificationResult result = SellOrderAuthorizationContext.withAuthorization(() ->
                    orderServiceV2.modifyRoutedStopLossSell(orderId, position.getSymbol(),
                            triggerPrice, limitPrice, quantity, holding, strategy));
            if (result == OrderServiceV2.KiteModificationResult.MODIFIED
                    && pending.getRequestQty() != quantity) {
                int previousQuantity = pending.getRequestQty();
                pending.setRequestQty(quantity);
                try {
                    pendingOrderRepository.save(pending);
                } catch (java.io.IOException e) {
                    pending.setRequestQty(previousQuantity);
                    return OrderServiceV2.KiteModificationResult.UNKNOWN;
                }
            }
            return result;
        }
    }

    /**
     * Cancel an exit order and permit replacement only after broker-terminal state
     * AND any cumulative partial fills have been durably applied to the local
     * position. This is stricter than cancelAndConfirmSell(), which intentionally
     * accepts only zero-fill cancellations.
     */
    public boolean cancelAndConfirmSellForReplacement(Position position, String orderId, long timeoutMillis) {
        if (orderId == null) return true;
        if (position == null) return false;
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            long deadline = System.currentTimeMillis() + Math.max(0L, timeoutMillis);
            long lastCancelAttempt = 0L;
            do {
                BrokerOrderStatus status;
                Integer filled;
                if (isKite(position)) {
                    Order kiteOrder = findKiteOrder(orderId);
                    status = kiteOrder == null ? null : mapKiteStatus(
                            kiteOrder.getStatus(), kiteOrder.getFilledQuantity(), kiteOrder.getQuantity());
                    filled = kiteOrder == null ? null : kiteOrder.getFilledQuantity();
                } else {
                    status = getOrderStatus(position, orderId);
                    filled = getFilledQuantity(position, orderId);
                }
                if (status == BrokerOrderStatus.CANCELLED || status == BrokerOrderStatus.REJECTED
                        || status == BrokerOrderStatus.COMPLETE) {
                    return retireAfterReconciledFill(position, orderId, status, filled);
                }
                long now = System.currentTimeMillis();
                if (lastCancelAttempt == 0L || now - lastCancelAttempt >= 1000L) {
                    cancelViaBroker(position, orderId);
                    lastCancelAttempt = now;
                }
                try {
                    Thread.sleep(250L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            } while (System.currentTimeMillis() < deadline);
            return false;
        }
    }

    private boolean retireAfterReconciledFill(Position position, String orderId,
                                               BrokerOrderStatus status, Integer filled) {
        if (filled == null || filled < 0) return false;
        String brokerName = brokerOf(position);
        PendingOrder pending = pendingOrderRepository
                .findByBrokerAndBrokerOrderId(brokerName, orderId).orElse(null);
        if (pending == null) return false;
        if (filled == 0) {
            return status != BrokerOrderStatus.COMPLETE && retirePendingSell(position, orderId);
        }
        if (!pending.isCompletionProcessed() || pending.getFilledQty() != filled) {
            System.err.println("[BrokerOrderRouter] SELL " + orderId
                    + " has fills not yet reconciled into position accounting; replacement blocked.");
            return false;
        }
        if (status == BrokerOrderStatus.COMPLETE) {
            if (filled != pending.getRequestQty()) return false;
            if (position.isOpen() && !position.isExitProcessed() && position.getTotalQuantity() > 0
                    && !hasSellCapacity(position, position.getSymbol(), 1, orderId)) {
                return false;
            }
            return retirePendingSell(position, orderId);
        }
        if (position.isOpen() && !position.isExitProcessed() && position.getTotalQuantity() > 0) {
            // This verifies broker inventory == all locally tracked sellable inventory,
            // while excluding the now-terminal order being replaced.
            if (!hasSellCapacity(position, position.getSymbol(), 1, orderId)) return false;
        }
        return retirePendingSell(position, orderId);
    }

    /**
     * Authorize a SELL against a fresh broker inventory snapshot and reserve only
     * each other live SELL's remaining unfilled quantity. Missing inventory/fill
     * data fails closed. Filled shares are already reflected in broker inventory,
     * so only the unfilled order remainder is reserved.
     */
    private boolean hasSellCapacity(Position requestedPosition, String symbol, int requestedQty,
                                    String replacedOrderId) {
        if (requestedPosition == null || symbol == null || requestedQty <= 0
                || !isKite(requestedPosition)) return false;
        if (!requestedPosition.isOpen() || requestedPosition.isExitProcessed()
                || requestedQty > Math.max(0, requestedPosition.getTotalQuantity())) {
            System.err.println("[BrokerOrderRouter] Refusing SELL for " + symbol
                    + ": requested quantity exceeds this position's remaining allocation.");
            return false;
        }
        String brokerName = "KITE";
        Broker broker = kiteBrokerProvider.getBroker(ExecutionRoute.KITE);
        if (broker == null) return false;

        boolean holding = requestedPosition.getPositionType() == Position.PositionType.HOLDING;
        Integer brokerInventory;
        try {
            // Always fresh for this authorization transaction. Audit snapshots are
            // intentionally not reused for order authorization.
            brokerInventory = broker.getNetSellableQuantity(symbol, holding);
        } catch (Exception e) {
            System.err.println("[BrokerOrderRouter] Kite inventory verification failed for "
                    + symbol + ": " + e.getMessage());
            return false;
        }
        if (brokerInventory == null || brokerInventory < 0) {
            System.err.println("[BrokerOrderRouter] Refusing SELL for " + symbol
                    + ": fresh Kite sellable inventory is unavailable.");
            return false;
        }

        long locallyTrackedSellable = positionManager.getPositionsForSymbol(symbol).values().stream()
                .filter(java.util.Objects::nonNull)
                .filter(Position::isOpen)
                .filter(position -> !position.isExitProcessed())
                .filter(position -> brokerName.equalsIgnoreCase(
                        position.getBroker() != null ? position.getBroker() : "KITE"))
                .filter(position -> position.getPositionType() == requestedPosition.getPositionType())
                .mapToLong(position -> Math.max(0, position.getTotalQuantity()))
                .sum();
        if (locallyTrackedSellable != brokerInventory) {
            System.err.println("[BrokerOrderRouter] Refusing SELL for " + symbol
                    + ": local sellable inventory=" + locallyTrackedSellable
                    + ", Kite-confirmed sellable inventory=" + brokerInventory
                    + "; reconcile before trading.");
            return false;
        }

        boolean orphanedSellReference = positionManager.getPositionsForSymbol(symbol).values().stream()
                .filter(java.util.Objects::nonNull)
                .filter(p -> brokerName.equalsIgnoreCase(p.getBroker() != null ? p.getBroker() : "KITE"))
                .flatMap(p -> java.util.stream.Stream.of(
                        p.getTargetOrderId(), p.getSecondaryTargetOrderId(), p.getStopLossOrderId()))
                .filter(id -> id != null && !id.equals(replacedOrderId))
                .anyMatch(id -> pendingOrderRepository.findByBrokerAndBrokerOrderId(brokerName, id)
                        .map(pending -> pending.getFilledQty() > 0
                                && (pending.isClosed()
                                || pending.getState() == PendingOrderState.PARTIALLY_FILLED))
                        .orElse(true));
        if (orphanedSellReference) {
            System.err.println("[BrokerOrderRouter] Unresolved SELL reference exists for "
                    + symbol + "; refusing another SELL until reconciliation.");
            return false;
        }

        List<PendingOrder> openOrders = pendingOrderRepository.findOpenOrders();
        List<PendingOrder> otherSells = openOrders.stream()
                .filter(java.util.Objects::nonNull)
                .filter(p -> p.getSide() == TradeSide.SELL)
                .filter(p -> symbol.equalsIgnoreCase(p.getSymbol()))
                .filter(p -> p.getPositionType() == requestedPosition.getPositionType())
                .filter(p -> brokerName.equalsIgnoreCase(p.getBroker() != null ? p.getBroker() : "KITE"))
                .filter(p -> {
                    String id = p.getBrokerOrderId() != null ? p.getBrokerOrderId() : p.getOrderId();
                    return replacedOrderId == null || !replacedOrderId.equals(id);
                })
                .collect(java.util.stream.Collectors.toList());

        // Always obtain one fresh order-book snapshot. Besides resolving tracked
        // reservations, it detects manual/untracked SELLs that could race the
        // inventory snapshot and otherwise bypass the local reservation ledger.
        List<Order> orderSnapshot = orderServiceV2.fetchOrdersSnapshot();
        if (orderSnapshot == null) {
            System.err.println("[BrokerOrderRouter] Kite order book unavailable; SELL reservations cannot be verified.");
            return false;
        }
        String product = holding ? "CNC" : "MIS";
        for (Order brokerOrder : orderSnapshot) {
            if (brokerOrder == null
                    || !symbol.equalsIgnoreCase(brokerOrder.getTradingSymbol())
                    || !"SELL".equalsIgnoreCase(brokerOrder.getTransactionType())
                    || !product.equalsIgnoreCase(brokerOrder.getProduct())) continue;
            String brokerOrderId = brokerOrder.getOrderId();
            if (brokerOrderId == null) return false;
            Integer brokerFilled = brokerOrder.getFilledQuantity();
            if (brokerFilled == null || brokerFilled < 0) return false;
            BrokerOrderStatus status = mapKiteStatus(brokerOrder.getStatus(),
                    brokerFilled, brokerOrder.getQuantity());
            PendingOrder tracked = pendingOrderRepository
                    .findByBrokerAndBrokerOrderId("KITE", brokerOrderId).orElse(null);
            if (tracked != null && (tracked.getSide() != TradeSide.SELL
                    || tracked.getPositionType() != requestedPosition.getPositionType())) {
                System.err.println("[BrokerOrderRouter] Broker SELL ledger side/product mismatch for " + brokerOrderId);
                return false;
            }

            boolean active = status == BrokerOrderStatus.OPEN
                    || status == BrokerOrderStatus.PARTIALLY_FILLED
                    || status == BrokerOrderStatus.TRIGGER_PENDING;
            boolean terminal = status == BrokerOrderStatus.CANCELLED
                    || status == BrokerOrderStatus.REJECTED
                    || status == BrokerOrderStatus.COMPLETE;

            if (tracked != null && tracked.getFilledQty() != brokerFilled) {
                System.err.println("[BrokerOrderRouter] Broker/local fill quantity mismatch for SELL "
                        + brokerOrderId + "; refusing another SELL until reconciliation.");
                return false;
            }
            if (tracked != null && brokerFilled > 0 && !tracked.isCompletionProcessed()) {
                System.err.println("[BrokerOrderRouter] SELL " + brokerOrderId
                        + " has partial fills not yet durably reconciled; refusing another SELL.");
                return false;
            }
            if (active && (tracked == null || !tracked.isOpen()
                    || brokerOrderId.equals(replacedOrderId))) {
                System.err.println("[BrokerOrderRouter] Untracked/overlapping active Kite SELL "
                        + brokerOrderId + " for " + symbol + "; refusing another SELL.");
                return false;
            }
            if (terminal && brokerFilled > 0) {
                if (tracked != null && !tracked.isCompletionProcessed()) {
                    System.err.println("[BrokerOrderRouter] Filled terminal SELL " + brokerOrderId
                            + " is not durably reconciled; refusing another SELL.");
                    return false;
                }
                if (tracked == null) {
                    long orderTimeMillis = parseKiteOrderTimestampMillis(brokerOrder.getOrderTimestamp());
                    long positionCreatedAt = requestedPosition.getCreatedAt();
                    long lastLocalUpdate = requestedPosition.getUpdatedAt();
                    if (orderTimeMillis <= 0 || positionCreatedAt <= 0 || lastLocalUpdate <= 0
                            || (orderTimeMillis >= positionCreatedAt
                                && orderTimeMillis > lastLocalUpdate)) {
                        System.err.println("[BrokerOrderRouter] Manual/untracked SELL " + brokerOrderId
                                + " may not be reconciled into " + symbol + " position state; refusing another SELL.");
                        return false;
                    }
                }
            }
            if (status == null && (tracked == null || !tracked.isOpen())) {
                System.err.println("[BrokerOrderRouter] Unknown broker SELL status for " + brokerOrderId
                        + "; refusing another SELL.");
                return false;
            }
        }

        long reservedByOtherSells = 0L;
        for (PendingOrder pending : otherSells) {
            String orderId = pending.getBrokerOrderId() != null
                    ? pending.getBrokerOrderId() : pending.getOrderId();
            int requested = pending.getRequestQty();
            if (orderId == null || requested <= 0 || pending.getFilledQty() < 0
                    || pending.getFilledQty() > requested) return false;

            Order brokerOrder = orderSnapshot.stream()
                    .filter(java.util.Objects::nonNull)
                    .filter(o -> orderId.equals(o.getOrderId()))
                    .findFirst().orElse(null);
            if (brokerOrder == null || brokerOrder.getFilledQuantity() == null
                    || brokerOrder.getFilledQuantity() < 0
                    || brokerOrder.getFilledQuantity() > requested) {
                System.err.println("[BrokerOrderRouter] Cannot resolve broker order/fill data for SELL "
                        + orderId + "; refusing additional SELL.");
                return false;
            }
            BrokerOrderStatus orderStatus = mapKiteStatus(brokerOrder.getStatus(),
                    brokerOrder.getFilledQuantity(), brokerOrder.getQuantity());
            Integer confirmedFilled = brokerOrder.getFilledQuantity();
            if (orderStatus == null) return false;

            boolean terminal = orderStatus == BrokerOrderStatus.CANCELLED
                    || orderStatus == BrokerOrderStatus.REJECTED
                    || orderStatus == BrokerOrderStatus.COMPLETE;
            if (terminal && confirmedFilled > 0 && !pending.isCompletionProcessed()) {
                System.err.println("[BrokerOrderRouter] Terminal SELL " + orderId
                        + " has fills not durably applied; refusing another SELL.");
                return false;
            }
            boolean live = orderStatus == BrokerOrderStatus.OPEN
                    || orderStatus == BrokerOrderStatus.PARTIALLY_FILLED
                    || orderStatus == BrokerOrderStatus.TRIGGER_PENDING;
            if (live) reservedByOtherSells += Math.max(0L, (long) requested - confirmedFilled);
        }
        return (long) brokerInventory - reservedByOtherSells >= requestedQty;
    }

    private String placeLimitSellViaBroker(Position position, String symbol, double price, int qty,
                                           boolean isHolding, String strategy) {
        ExecutionRoute route = routeOf(position);
        Broker broker = kiteBrokerProvider.getBroker(route);
        if (broker == null) {
            System.err.println("🛑 [BrokerOrderRouter] Refusing SELL for " + symbol
                    + ": owning broker " + route + " is unavailable; no fallback order will be placed.");
            return null;
        }
        OrderRequest req = OrderRequest.builder()
                .symbol(symbol)
                .exchange("NSE")
                .transactionType(TransactionType.SELL)
                .orderType(OrderType.LIMIT)
                .quantity(qty)
                .price(price)
                .productType(isHolding ? ProductType.DELIVERY : ProductType.INTRADAY)
                .strategyId(strategy)
                .build();
        System.out.println("🎯 [BrokerOrderRouter] Placing " + (isHolding ? "DELIVERY" : "INTRADAY")
                + " SELL via " + route + " for " + symbol + " qty=" + qty + " @ ₹" + String.format("%.2f", price));
        BrokerOrderResponse resp = SellOrderAuthorizationContext.withAuthorization(
                () -> broker.placeOrder(req));
        if (resp != null && resp.isAccepted() && resp.getBrokerOrderId() != null) {
            System.out.println("🎯 [BrokerOrderRouter] " + route + " sell placed for " + symbol
                    + " @ ₹" + String.format("%.2f", price) + " (qty=" + qty + ", id=" + resp.getBrokerOrderId() + ")");
            return resp.getBrokerOrderId();
        }
        System.out.println("❌ [BrokerOrderRouter] " + route + " sell REJECTED for " + symbol
                + ": " + (resp != null ? resp.getRejectionReason() : "null response"));
        return null;
    }

    /**
     * Create a SELL PendingOrder tagged with the position's broker + route so the
     * fill event is matched by (broker, brokerOrderId). KITE positions record KITE.
     */
    public PendingOrder createSellPending(Position position, String orderId, String symbol,
                                          String strategy, int qty, double price, boolean isHolding) {
        ExecutionRoute route = routeOf(position);
        String broker = brokerOf(position);
        return pendingOrderRepository.create(orderId, symbol, TradeSide.SELL, strategy,
                qty, price, isHolding, broker, route, null);
    }
}
