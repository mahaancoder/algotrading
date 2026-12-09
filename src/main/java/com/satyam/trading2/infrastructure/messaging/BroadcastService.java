package com.satyam.trading2.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.satyam.trading2.application.dto.BroadcastMessage;
import com.satyam.trading2.application.dto.PositionDto;
import com.satyam.trading2.application.dto.TradeEventDto;
import com.satyam.trading2.websocket.WebSocketBroadcaster;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.security.interfaces.DSAPublicKey;
import java.util.Map;


/**
 * BroadcastService handles all WebSocket broadcasts with type-safe DTOs
 * Replaces manual JSON string construction with proper serialization
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BroadcastService {
    
    private final WebSocketBroadcaster broadcaster;
    private final ObjectMapper objectMapper;
    
    /**
     * Broadcast a trade event (BUY/SELL)
     */
    public void broadcastTradeEvent(TradeEventDto event) {
        try {
            String json = objectMapper.writeValueAsString(event);
            broadcaster.broadcast(json);
            log.debug("Broadcast trade event: {} {}", event.getEtype(), event.getSymbol());
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize trade event", e);
        }
    }
    
    /**
     * Broadcast a position update
     */
    public void broadcastPosition(PositionDto position) {
        try {
            String json = objectMapper.writeValueAsString(position);
            broadcaster.broadcast(json);
//            log.debug("Broadcast position: {} {}", position.getType(), position.getSymbol());
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize position", e);
        }
    }
    
    /**
     * Broadcast a log message
     */
    public void broadcastLog(String message) {
//        broadcastMessage(BroadcastMessage.log(message));
    }
    
    /**
     * Broadcast total P&L
     */
    public void broadcastTotalPnL(double pnl) {
        broadcastMessage(BroadcastMessage.pnl(pnl));
    }
    
    /**
     * Broadcast today's P&L
     */
    public void broadcastTodaysPnL(double pnl) {
        broadcastMessage(BroadcastMessage.todaysPnl(pnl));
    }
    
    /**
     * Broadcast strategy P&L
     */
    public void broadcastStrategyPnL(String strategy, double pnl) {
        broadcastMessage(BroadcastMessage.strategyPnl(strategy, pnl));
    }

    /**
     * Broadcast per-broker P&L (KITE / INDSTOCKS / SHOONYA)
     */
    public void broadcastBrokerPnL(String broker, double pnl) {
        try {
            String json = "{\"type\":\"BROKER_PNL\",\"broker\":\"" + broker
                    + "\",\"pnl\":" + String.format("%.2f", pnl) + "}";
            broadcaster.broadcast(json);
        } catch (Exception e) {
            log.error("Failed to broadcast broker P&L", e);
        }
    }

    /**
     * Broadcast broker enable/disable toggle state change
     */
    public void broadcastBrokerToggle(String broker, boolean enabled) {
        try {
            String json = "{\"type\":\"BROKER_TOGGLE\",\"broker\":\"" + broker
                    + "\",\"enabled\":" + enabled + "}";
            broadcaster.broadcast(json);
        } catch (Exception e) {
            log.error("Failed to broadcast broker toggle", e);
        }
    }

    /**
     * Broadcast a change to the dashboard-selected default broker.
     */
    public void broadcastDefaultBroker(String broker) {
        try {
            String json = "{\"type\":\"DEFAULT_BROKER\",\"broker\":\"" + broker + "\"}";
            broadcaster.broadcast(json);
        } catch (Exception e) {
            log.error("Failed to broadcast default broker", e);
        }
    }

    /**
     * Broadcast risk data
     */
    public void broadcastRisk(Map<String, Object> riskData) {
        broadcastMessage(BroadcastMessage.risk(riskData));
    }

    /**
     * Broadcast entry type analytics
     */
    public void broadcastEntryTypeAnalytics(com.satyam.trading2.application.dto.EntryTypeAnalyticsDto analytics) {
        try {
            String json = objectMapper.writeValueAsString(analytics);
            broadcaster.broadcast(json);
            log.debug("Broadcast entry type analytics");
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize entry type analytics", e);
        }
    }
    
    /**
     * Generic message broadcast
     */
    private void broadcastMessage(BroadcastMessage message) {
        try {
            String json = objectMapper.writeValueAsString(message);
            broadcaster.broadcast(json);
            log.debug("Broadcast message: {}", message.getType());
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize broadcast message", e);
        }
    }
    
    /**
     * Broadcast BUY event
     */
    public void broadcastBuy(String symbol, String strategy, double price, int qty, String entryType) {
        TradeEventDto event = TradeEventDto.createBuyEvent(symbol, strategy, price, qty, entryType);
        broadcastTradeEvent(event);
    }

    /**
     * Broadcast SELL event
     */
    public void broadcastSell(String symbol, String strategy, double entryPrice,
                             double exitPrice, int qty, double pnl, String reason, String entryType) {
        TradeEventDto event = TradeEventDto.createSellEvent(
            symbol, strategy, entryPrice, exitPrice, qty, pnl, reason, entryType
        );
        broadcastTradeEvent(event);
    }

    /**
     * Convert object to JSON string
     */
    public String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize object to JSON", e);
            return "{}";
        }
    }

    /**
     * Broadcast holding removed (when a holding is sold)
     */
    public void broadcastHoldingRemoved(String symbol, String strategy) {
        broadcastMessage(BroadcastMessage.holdingRemoved(symbol, strategy));
        log.debug("Broadcast holding removed: {} - {}", symbol, strategy);
    }

    /** Broadcast scheduled momentum selection/state to the dashboard. */
    public void broadcastMomentumState(Map<String, Object> state) {
        try {
            Map<String, Object> payload = new java.util.LinkedHashMap<>(state);
            payload.put("type", "MOMENTUM_STATE");
            broadcaster.broadcast(objectMapper.writeValueAsString(payload));
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize momentum state", e);
        }
    }

    /**
     * Broadcast kill switch status change
     */
    public void broadcastKillSwitch(boolean active) {
        broadcastMessage(BroadcastMessage.killSwitch(active));
        log.info("Broadcast kill switch status: {}", active ? "ACTIVE" : "INACTIVE");
    }

    /**
     * Broadcast product toggle status change (MIS/CNC)
     */
    public void broadcastProductToggle(String productType, boolean enabled) {
        broadcastMessage(BroadcastMessage.productToggle(productType, enabled));
        log.info("Broadcast product toggle: {} - {}", productType, enabled ? "ENABLED" : "DISABLED");
    }


}

