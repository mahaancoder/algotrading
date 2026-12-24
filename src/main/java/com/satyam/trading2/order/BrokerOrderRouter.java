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
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            Order current = isKite(position) ? findKiteOrder(orderId) : null;
            BrokerOrderStatus status = isKite(position)
                    ? (current == null ? null : mapKiteStatus(
                            current.getStatus(), current.getFilledQuantity(), current.getQuantity()))
                    : getOrderStatus(position, orderId);
            Integer filled = isKite(position)
                    ? (current == null ? null : current.getFilledQuantity())
                    : getFilledQuantity(position, orderId);
            if (status == BrokerOrderStatus.CANCELLED || status == BrokerOrderStatus.REJECTED) {
                return Integer.valueOf(0).equals(filled) && retirePendingSell(position, orderId);
            }
            if (status == BrokerOrderStatus.COMPLETE || status == BrokerOrderStatus.PARTIALLY_FILLED
                    || (filled != null && filled > 0)) return false;

            // One cancel request, then one authoritative status read. Never block
            // a trading worker in a sleep/poll loop. If the order is not confirmed
            // terminal with zero fills immediately, keep its reservation and let
            // the next reconciliation cycle retry; no replacement is permitted.
            cancelViaBroker(position, orderId);
            Order afterCancel = isKite(position) ? findKiteOrder(orderId) : null;
            BrokerOrderStatus afterStatus = isKite(position)
                    ? (afterCancel == null ? null : mapKiteStatus(
                            afterCancel.getStatus(), afterCancel.getFilledQuantity(), afterCancel.getQuantity()))
                    : getOrderStatus(position, orderId);
            Integer afterFilled = isKite(position)
                    ? (afterCancel == null ? null : afterCancel.getFilledQuantity())
                    : getFilledQuantity(position, orderId);
            return (afterStatus == BrokerOrderStatus.CANCELLED || afterStatus == BrokerOrderStatus.REJECTED)
                    && Integer.valueOf(0).equals(afterFilled)
                    && retirePendingSell(position, orderId);
        }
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

    /**
     * Amend the existing Kite protective SL-LIMIT order in place. The existing
     * broker order is excluded from SELL reservations; all other live SELLs and
     * broker-confirmed inventory are still checked before the PUT request.
     */
    public boolean modifyStopLossSell(Position position, String orderId, double triggerPrice,
                                      double limitPrice, int quantity) {
        if (position == null || orderId == null || !isKite(position)
                || quantity <= 0 || !Double.isFinite(triggerPrice)
                || !Double.isFinite(limitPrice) || triggerPrice <= limitPrice || limitPrice <= 0) {
            return false;
        }
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            // This is a price/trigger amendment to an already-authorized order,
            // not a new SELL reservation. Reuse the durable local order ownership
            // record rather than making inventory + full-order-book REST calls.
            // Quantity changes and any known fills remain fail-closed.
            PendingOrder tracked = pendingOrderRepository
                    .findByBrokerAndBrokerOrderId("KITE", orderId).orElse(null);
            String expectedPositionOrderId = position.getStopLossOrderId();
            if (tracked == null || expectedPositionOrderId == null
                    || !orderId.equals(expectedPositionOrderId)
                    || tracked.getSide() != TradeSide.SELL
                    || !position.getSymbol().equalsIgnoreCase(tracked.getSymbol())
                    || tracked.getPositionType() != position.getPositionType()
                    || !tracked.isOpen()
                    || tracked.getFilledQty() != 0
                    || tracked.getRequestQty() != quantity
                    || tracked.isCompletionProcessed()
                    || quantity != position.getTotalQuantity()) {
                System.err.println("[BrokerOrderRouter] Refusing unsafe/inconsistent in-place SL amendment "
                        + "symbol=" + position.getSymbol() + " orderId=" + orderId
                        + " localQty=" + (tracked == null ? "MISSING" : tracked.getRequestQty())
                        + " filledQty=" + (tracked == null ? "UNKNOWN" : tracked.getFilledQty())
                        + " requestedQty=" + quantity);
                return false;
            }
            return SellOrderAuthorizationContext.withAuthorization(() ->
                    orderServiceV2.modifyRoutedSellOrder(orderId, position.getSymbol(),
                            position.getPositionType() == Position.PositionType.HOLDING ? "CNC" : "MIS",
                            "SL", quantity, limitPrice, triggerPrice));
        }
    }

    /** Fetch one authoritative Kite order snapshot for a position-owned SL order. */
    public Order getStopLossOrderSnapshot(Position position, String orderId) {
        if (position == null || orderId == null || !isKite(position)) return null;
        List<Order> snapshot = orderServiceV2.fetchOrdersSnapshot();
        if (snapshot == null) return null;
        return snapshot.stream().filter(java.util.Objects::nonNull)
                .filter(order -> orderId.equals(order.getOrderId()))
                .findFirst().orElse(null);
    }

    /**
     * Amend a holding SL only when the broker's current working trigger AND limit
     * are both lower than the requested values. This enforces monotonic protection
     * even for positions created before persisted trailing metadata existed.
     */
    public boolean modifyStopLossSellIfHigher(Position position, String orderId,
                                               double triggerPrice, double limitPrice, int quantity) {
        Order current = getStopLossOrderSnapshot(position, orderId);
        if (current == null || current.getTriggerPrice() == null || current.getPrice() == null
                || current.getFilledQuantity() == null || current.getFilledQuantity() != 0
                || current.getQuantity() == null || current.getQuantity() != quantity
                || !("OPEN".equalsIgnoreCase(current.getStatus())
                    || "TRIGGER PENDING".equalsIgnoreCase(current.getStatus()))
                || triggerPrice <= current.getTriggerPrice()
                || limitPrice <= current.getPrice()) {
            return false;
        }
        if (!modifyStopLossSell(position, orderId, triggerPrice, limitPrice, quantity)) return false;
        return Boolean.TRUE.equals(isStopLossAmendmentBrokerConfirmed(
                orderId, triggerPrice, limitPrice, quantity));
    }

    /**
     * Verify an acknowledged SL amendment against a fresh Kite order-book snapshot.
     * null means the snapshot/order is unavailable; false means the broker still
     * reports different values or a non-working state. No local state is changed.
     */
    public Boolean isStopLossAmendmentBrokerConfirmed(String orderId, double triggerPrice,
                                                       double limitPrice, int quantity) {
        if (orderId == null || !Double.isFinite(triggerPrice) || !Double.isFinite(limitPrice)
                || quantity <= 0) return false;
        List<Order> snapshot = orderServiceV2.fetchOrdersSnapshot();
        if (snapshot == null) return null;
        Order order = snapshot.stream().filter(java.util.Objects::nonNull)
                .filter(o -> orderId.equals(o.getOrderId())).findFirst().orElse(null);
        if (order == null) return null;
        String status = order.getStatus();
        if (!("OPEN".equalsIgnoreCase(status) || "TRIGGER PENDING".equalsIgnoreCase(status))) return false;
        if (order.getFilledQuantity() == null || order.getFilledQuantity() != 0
                || order.getQuantity() == null || order.getQuantity() != quantity
                || order.getTriggerPrice() == null || order.getPrice() == null) return false;
        double tolerance = 1.0e-6;
        return Math.abs(order.getTriggerPrice() - triggerPrice) <= tolerance
                && Math.abs(order.getPrice() - limitPrice) <= tolerance;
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
            Order current = isKite(position) ? findKiteOrder(orderId) : null;
            BrokerOrderStatus status = isKite(position)
                    ? (current == null ? null : mapKiteStatus(
                            current.getStatus(), current.getFilledQuantity(), current.getQuantity()))
                    : getOrderStatus(position, orderId);
            Integer filled = isKite(position)
                    ? (current == null ? null : current.getFilledQuantity())
                    : getFilledQuantity(position, orderId);
            if (status == BrokerOrderStatus.CANCELLED || status == BrokerOrderStatus.REJECTED
                    || status == BrokerOrderStatus.COMPLETE) {
                return retireAfterReconciledFill(position, orderId, status, filled);
            }
            cancelViaBroker(position, orderId);
            Order afterCancel = isKite(position) ? findKiteOrder(orderId) : null;
            BrokerOrderStatus afterStatus = isKite(position)
                    ? (afterCancel == null ? null : mapKiteStatus(
                            afterCancel.getStatus(), afterCancel.getFilledQuantity(), afterCancel.getQuantity()))
                    : getOrderStatus(position, orderId);
            Integer afterFilled = isKite(position)
                    ? (afterCancel == null ? null : afterCancel.getFilledQuantity())
                    : getFilledQuantity(position, orderId);
            if (afterStatus == BrokerOrderStatus.CANCELLED || afterStatus == BrokerOrderStatus.REJECTED
                    || afterStatus == BrokerOrderStatus.COMPLETE) {
                return retireAfterReconciledFill(position, orderId, afterStatus, afterFilled);
            }
            // Still live/unknown: preserve the pending SELL reservation. A later
            // reconciliation attempt may retire it; replacement remains blocked.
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
    /**
     * Latency-sensitive MIS target path invoked only after a broker-confirmed BUY
     * completion has been durably accounted in PositionManager. It deliberately
     * performs no broker inventory/order-book reads: the confirmed BUY fill and
     * the locally-owned position/pending-order ledger are the authorization
     * snapshot for this transition. The only broker request is one order POST for
     * a new target, or one in-place PUT when an existing zero-fill target exists.
     *
     * This fast path assumes the application is the sole writer of automated
     * SELLs for its managed account. External/manual orders are reconciled by the
     * periodic broker reconciliation workflow, not queried synchronously here.
     */
    public String placeTargetSellAfterConfirmedBuy(Position position, String symbol, double price,
                                                   int qty, String existingOrderId, String strategy) throws java.io.IOException {
        if (position == null || symbol == null || strategy == null || qty <= 0
                || !Double.isFinite(price) || price <= 0 || !isKite(position)
                || !position.isOpen() || position.isExitProcessed()
                || !symbol.equalsIgnoreCase(position.getSymbol())
                || qty > position.getTotalQuantity()) {
            System.err.println("[BrokerOrderRouter] Refusing invalid confirmed-BUY target for " + symbol);
            return null;
        }

        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            String brokerName = brokerOf(position);
            long localInventory = positionManager.getPositionsForSymbol(symbol).values().stream()
                    .filter(java.util.Objects::nonNull)
                    .filter(Position::isOpen)
                    .filter(p -> !p.isExitProcessed())
                    .filter(p -> brokerName.equalsIgnoreCase(brokerOf(p)))
                    .filter(p -> p.getPositionType() == position.getPositionType())
                    .mapToLong(p -> Math.max(0, p.getTotalQuantity()))
                    .sum();

            long reservedByOtherSells = pendingOrderRepository.findOpenOrders().stream()
                    .filter(java.util.Objects::nonNull)
                    .filter(p -> p.getSide() == TradeSide.SELL)
                    .filter(p -> symbol.equalsIgnoreCase(p.getSymbol()))
                    .filter(p -> p.getPositionType() == position.getPositionType())
                    .filter(p -> brokerName.equalsIgnoreCase(p.getBroker() == null ? "KITE" : p.getBroker()))
                    .filter(p -> {
                        String id = p.getBrokerOrderId() != null ? p.getBrokerOrderId() : p.getOrderId();
                        return existingOrderId == null || !existingOrderId.equals(id);
                    })
                    .mapToLong(p -> Math.max(0L, (long) p.getRequestQty() - p.getFilledQty()))
                    .sum();

            if (localInventory <= 0 || localInventory - reservedByOtherSells < qty) {
                System.err.println("[BrokerOrderRouter] Confirmed-BUY target blocked by local inventory "
                        + "reservation: symbol=" + symbol + " local=" + localInventory
                        + " otherSellReservations=" + reservedByOtherSells + " requested=" + qty);
                return null;
            }

            if (existingOrderId != null) {
                PendingOrder tracked = pendingOrderRepository
                        .findByBrokerAndBrokerOrderId(brokerName, existingOrderId).orElse(null);
                if (tracked == null || tracked.getSide() != TradeSide.SELL || !tracked.isOpen()
                        || tracked.getFilledQty() != 0 || !symbol.equalsIgnoreCase(tracked.getSymbol())
                        || tracked.getPositionType() != position.getPositionType()) {
                    System.err.println("[BrokerOrderRouter] Existing target is not safely amendable; "
                            + "no cancel/replace fallback in latency-sensitive BUY completion: " + existingOrderId);
                    return null;
                }
                boolean amended = SellOrderAuthorizationContext.withAuthorization(
                        () -> orderServiceV2.modifyRoutedSellOrder(existingOrderId, symbol, "MIS",
                                "LIMIT", qty, price, 0));
                if (!amended) return null;
                tracked.setRequestQty(qty);
                tracked.setAvgPrice(price);
                pendingOrderRepository.save(tracked);
                return existingOrderId;
            }

            String orderId = SellOrderAuthorizationContext.withAuthorization(
                    () -> orderServiceV2.placeRoutedSell(position, symbol, qty, price, false, strategy));
            if (orderId == null) return null;
            PendingOrder target = createSellPending(position, orderId, symbol, strategy, qty, price, false);
            pendingOrderRepository.save(target);
            return orderId;
        }
    }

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

        // Reserve the unfilled remainder of every other locally tracked live SELL.
        // Filled quantity is already reflected in the broker-confirmed inventory.
        long reservedByOtherSells = 0L;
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

        // Deliberately do not fetch the broker order book on every new SELL.
        // This system owns its SELL lifecycle and serializes local submissions
        // under the shared symbol/position lock. Fresh broker inventory remains
        // mandatory, and every locally tracked live SELL remainder is reserved.
        // Manual/external SELL orders are outside this managed execution model;
        // if external order entry is re-enabled, restore authoritative order-book
        // reconciliation before allowing automated SELL submissions.
        for (PendingOrder pending : otherSells) {
            if (!pending.isOpen() || pending.getRequestQty() <= 0
                    || pending.getFilledQty() < 0
                    || pending.getFilledQty() > pending.getRequestQty()) return false;
            reservedByOtherSells += Math.max(0L,
                    (long) pending.getRequestQty() - pending.getFilledQty());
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
