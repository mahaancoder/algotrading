package com.satyam.trading2.broker;

import com.satyam.trading2.broker.model.BrokerFunds;
import com.satyam.trading2.broker.model.BrokerOrderResponse;
import com.satyam.trading2.broker.model.BrokerOrderStatus;
import com.satyam.trading2.broker.model.OrderRequest;

/**
 * Kite execution contract used by BUY placement, broker-confirmed inventory checks, and SELL authorization.
 *
 * A null inventory result means the broker could not authoritatively confirm
 * the quantity. Callers must fail closed instead of interpreting it as zero
 * or falling back to local position state.
 */
public interface Broker {
    String getBrokerName();
    ExecutionRoute getRoute();
    BrokerOrderResponse placeOrder(OrderRequest request);
    void cancelOrder(String brokerOrderId);
    void modifyOrder(String brokerOrderId, OrderRequest request);
    BrokerOrderStatus getOrderStatus(String brokerOrderId);

    /**
     * True only when this adapter maps SELL STOP_LOSS to a verified broker-native
     * stop-limit order including both trigger and limit prices. Default is false.
     */
    default boolean supportsSellStopLossLimit() {
        return false;
    }

    /** Cumulative filled quantity, or null when not authoritatively available. */
    default Integer getOrderFilledQuantity(String brokerOrderId) {
        return null;
    }

    /** Broker-confirmed average execution price, or null when unavailable. */
    default Double getOrderAveragePrice(String brokerOrderId) {
        return null;
    }

    /**
     * Fresh broker-confirmed sellable quantity for the given symbol and product.
     * Return 0 only when a successful broker response confirms no sellable
     * inventory. Return null on authentication, transport, API, or parse failure.
     *
     * Implementations must not include unsettled/blocked holding quantities
     * unless the broker API explicitly reports them as sellable.
     */
    default Integer getNetSellableQuantity(String symbol, boolean holding) {
        return null;
    }

    /** Authoritative order-book snapshot; null means unavailable/invalid response. */
    default java.util.List<com.satyam.trading2.broker.model.BrokerOrderSnapshot> getOrderBookSnapshot() {
        return null;
    }

    BrokerFunds getFunds();
    void startOrderUpdates();
    void stopOrderUpdates();
    void reconcileOrders();

    /**
     * Refresh and validate the broker's demat/overnight holdings snapshot for
     * the morning holdings-target pass. True means a valid broker response was
     * applied to PositionManager. Fail closed for unsupported adapters.
     */
    default boolean refreshHoldingsForTargetScheduler() {
        return false;
    }
}