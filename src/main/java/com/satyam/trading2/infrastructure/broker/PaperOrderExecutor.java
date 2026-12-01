package com.satyam.trading2.infrastructure.broker;

import com.satyam.trading2.datamodel.OrderResponse;
import com.satyam.trading2.domain.service.OrderExecutor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Local order-execution implementation used when paper trading is enabled.
 * It never calls a broker and supplies deterministic-looking simulated IDs so
 * the existing execution and persistence flows can be exercised safely.
 */
@Service
@ConditionalOnProperty(name = "trading.paper.mode", havingValue = "true")
public class PaperOrderExecutor implements OrderExecutor {
    private static final AtomicLong SEQUENCE = new AtomicLong();

    @Override
    public OrderResponse placeBuyOrder(String symbol, int qty, double price,
                                       boolean isHolding, String strategy) {
        OrderResponse response = new OrderResponse();
        response.setEntryOrderId(nextId("BUY"));
        return response;
    }

    @Override
    public String placeSellOrder(String symbol, int qty, double price,
                                 boolean isHolding, String strategy) {
        return nextId("SELL");
    }

    @Override
    public String placeTargetOrder(String symbol, double targetPrice, int qty,
                                   String oldOrderId, boolean isHolding, String strategy) {
        return nextId("TARGET");
    }

    @Override
    public void cancelOrder(String orderId) {
        // No broker request is required in paper mode.
    }

    @Override
    public String exitPosition(String symbol, int qty, boolean isHolding) {
        return nextId("EXIT");
    }

    private String nextId(String operation) {
        return "PAPER-" + operation + "-" + SEQUENCE.incrementAndGet();
    }
}