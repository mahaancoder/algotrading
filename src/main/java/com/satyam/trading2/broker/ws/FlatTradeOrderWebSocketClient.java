package com.satyam.trading2.broker.ws;

import com.fasterxml.jackson.databind.JsonNode;
import com.satyam.trading2.broker.model.BrokerOrderEvent;
import com.satyam.trading2.broker.model.BrokerOrderStatus;
import com.satyam.trading2.config.FlatTradeConfig;
import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.Map;

/** FlatTrade PiConnect v2 order-update stream. */
@Slf4j
public class FlatTradeOrderWebSocketClient extends BrokerWebSocketClient {
    private final FlatTradeConfig config;

    public FlatTradeOrderWebSocketClient(FlatTradeConfig config, BrokerOrderEventListener listener) {
        super(config.getWsUrl(), listener);
        this.config = config;
    }
    @Override protected String getBrokerName() { return "FLATTRADE"; }
    @Override protected boolean isAuthenticated() { return config.isAuthenticated(); }

    @Override protected String buildConnectPayload() {
        Map<String,String> p = new HashMap<>();
        p.put("t","a"); p.put("uid",config.getUserId()); p.put("actid",config.getActid());
        p.put("source","API"); p.put("accesstoken",config.getAccessToken());
        try { return objectMapper.writeValueAsString(p); }
        catch (Exception e) { log.error("[FlatTradeWS] Could not build auth frame",e); return null; }
    }

    @Override protected void handleMessage(String text) {
        try {
            JsonNode n = objectMapper.readTree(text);
            String type = n.path("t").asText("");
            if ("ak".equals(type) || "ck".equals(type)) {
                if ("OK".equalsIgnoreCase(n.path("s").asText(""))) {
                    Map<String,String> sub = new HashMap<>();
                    sub.put("t","o"); sub.put("actid",config.getActid());
                    sendMessage(objectMapper.writeValueAsString(sub));
                    log.info("[FlatTradeWS] Authenticated; order updates subscribed");
                } else log.error("[FlatTradeWS] Authentication rejected: {}", n.path("emsg").asText(""));
                return;
            }
            if (!"om".equals(type)) return;
            String id = n.path("norenordno").asText("");
            if (id.isBlank()) return;
            String status = n.path("status").asText("").toUpperCase();
            String report = n.path("reporttype").asText("").toUpperCase();
            BrokerOrderStatus mapped;
            if ("COMPLETE".equals(status) || "FILLED".equals(status) || "FILL".equals(report)) mapped=BrokerOrderStatus.COMPLETE;
            else if ("REJECTED".equals(status) || "REJECTED".equals(report)) mapped=BrokerOrderStatus.REJECTED;
            else if ("CANCELLED".equals(status) || "CANCELED".equals(status) || "CANCELED".equals(report)) mapped=BrokerOrderStatus.CANCELLED;
            else if ("PARTIAL FILL".equals(report) || n.path("fillshares").asInt(0)>0) mapped=BrokerOrderStatus.PARTIALLY_FILLED;
            else if ("TRIGGER PENDING".equals(status)) mapped=BrokerOrderStatus.TRIGGER_PENDING;
            else mapped=BrokerOrderStatus.OPEN;
            Integer filled = n.hasNonNull("fillshares") ? n.path("fillshares").asInt() : null;
            double avg = n.path("avgprc").asDouble(0);
            listener.onOrderEvent(BrokerOrderEvent.builder().broker("FLATTRADE").brokerOrderId(id)
                    .signalId(n.path("remarks").asText(null)).status(mapped)
                    .filledQuantity(filled).averagePrice(avg)
                    .rejectionReason(mapped==BrokerOrderStatus.REJECTED?n.path("rejreason").asText(null):null)
                    .build());
        } catch (Exception e) { log.warn("[FlatTradeWS] Ignoring malformed order update: {}",e.getMessage()); }
    }
}
