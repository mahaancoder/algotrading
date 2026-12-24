package com.satyam.trading2.service;
import com.satyam.trading2.broker.BrokerOrderEventProcessor;
import com.satyam.trading2.broker.model.BrokerOrderEvent;
import com.satyam.trading2.broker.model.BrokerOrderStatus;
import com.satyam.trading2.datamodel.KiteWebhookPayload;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import java.io.IOException;
import java.util.Locale;
@Slf4j
@Service
@RequiredArgsConstructor
public class KiteWebhookService {
    private final BrokerOrderEventProcessor brokerOrderEventProcessor;
    public void process(String rawBody, KiteWebhookPayload payload) throws IOException {
        if (payload == null || payload.getOrderId() == null || payload.getOrderId().trim().isEmpty()) {
            throw new IllegalArgumentException("Kite webhook is missing order_id");
        }
        BrokerOrderEvent event = BrokerOrderEvent.builder()
                .broker("KITE")
                .brokerOrderId(payload.getOrderId())
                .status(mapStatus(payload.getStatus(), payload.getFilledQuantity(), payload.getQuantity()))
                .filledQuantity(payload.getFilledQuantity())
                .averagePrice(payload.getAveragePrice())
                .build();
        log.info("[KiteWebhook] Dispatching order update orderId={} status={} filled={} avgPrice={}",
                event.getBrokerOrderId(), event.getStatus(), event.getFilledQuantity(), event.getAveragePrice());
        brokerOrderEventProcessor.process(event);
    }
    private BrokerOrderStatus mapStatus(String kiteStatus, int filledQty, int totalQty) {
        if (kiteStatus == null) throw new IllegalArgumentException("Kite webhook is missing status");
        switch (kiteStatus.trim().toUpperCase(Locale.ROOT)) {
            case "COMPLETE": return BrokerOrderStatus.COMPLETE;
            case "REJECTED": return BrokerOrderStatus.REJECTED;
            case "CANCELLED":
            case "CANCELED": return BrokerOrderStatus.CANCELLED;
            case "OPEN":
            case "UPDATE":
            case "TRIGGER PENDING":
                return filledQty > 0 && filledQty < totalQty
                        ? BrokerOrderStatus.PARTIALLY_FILLED : BrokerOrderStatus.OPEN;
            default: throw new IllegalArgumentException("Unknown Kite order status: " + kiteStatus);
        }
    }
}