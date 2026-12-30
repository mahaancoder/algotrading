package com.satyam.trading2.broker.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Minimal broker-neutral order-book row used for restart-safe risk reconciliation. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BrokerOrderSnapshot {
    private String orderId;
    private String transactionType;
    private String product;
    private String status;
    private String orderTimestamp;
    private Integer filledQuantity;
}
