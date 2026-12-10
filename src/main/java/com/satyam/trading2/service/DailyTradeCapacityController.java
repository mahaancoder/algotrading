package com.satyam.trading2.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.satyam.trading2.datamodel.Order;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.service.OrderServiceV2;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Limits the number of MIS BUY entries using the maximum capital the operator
 * is willing to carry into holdings at EOD. Completed entries are reconstructed
 * from the authoritative Kite order book; open BUYs reserve a slot temporarily.
 */
@Service
@RequiredArgsConstructor
public class DailyTradeCapacityController {
    private static final Logger LOG = Logger.getLogger(DailyTradeCapacityController.class.getName());
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private static final double CAPITAL_PER_ENTRY = 50000.0;
    private static final String DISABLED_RESERVATION = "CAPACITY_DISABLED";

    private final OrderServiceV2 orderService;

    private final ObjectMapper mapper = new ObjectMapper();
    private final Set<String> completedOrderIds = new HashSet<>();
    private final Map<String, String> pendingOrderTokens = new HashMap<>();
    private final Set<String> unboundReservations = new HashSet<>();

    @Value("${daily.trade.capacity.config-file:/home/ec2-user/daily_trade_capacity.json}")
    private String configFile;

    private boolean enabled = true;
    private double dailyFunds = 0.0;
    private double carryoverPercentage = 25.0;
    private LocalDate initializedDate;
    private boolean ready;
    private String readinessMessage = "Waiting for Kite order-book reconciliation";

    @PostConstruct
    public synchronized void loadConfiguration() {
        Path path = Path.of(configFile);
        if (!Files.exists(path)) return;
        try {
            JsonNode node = mapper.readTree(path.toFile());
            if (node != null) {
                if (node.has("enabled")) enabled = node.get("enabled").asBoolean(true);
                if (node.has("dailyFunds")) dailyFunds = node.get("dailyFunds").asDouble(0.0);
                if (node.has("carryoverPercentage")) carryoverPercentage = node.get("carryoverPercentage").asDouble(25.0);
            }
            validateSettings(dailyFunds, carryoverPercentage);
        } catch (Exception e) {
            enabled = true;
            dailyFunds = 0.0;
            carryoverPercentage = 25.0;
            ready = false;
            readinessMessage = "Capacity settings file is invalid; configure funds and percentage again";
            LOG.log(Level.SEVERE, "[DailyCapacity] Cannot read saved settings; BUY capacity remains fail-closed", e);
        }
    }

    public static final class Reservation {
        @Getter private final boolean allowed;
        @Getter private final String token;
        private Reservation(boolean allowed, String token) {
            this.allowed = allowed;
            this.token = token;
        }
    }

    public synchronized Reservation reserveMisBuyEntry() {
        if (!enabled) return new Reservation(true, DISABLED_RESERVATION);
        if (!ensureReady()) return new Reservation(false, null);
        int maximum = getMaximumDailyEntries();
        int used = completedOrderIds.size() + pendingOrderTokens.size() + unboundReservations.size();
        if (maximum <= 0 || used >= maximum) {
            LOG.warning("[DailyCapacity] BUY blocked: used=" + used + " max=" + maximum
                    + " dailyFunds=" + dailyFunds + " carryover=" + carryoverPercentage + "%");
            return new Reservation(false, null);
        }
        String token = UUID.randomUUID().toString();
        unboundReservations.add(token);
        return new Reservation(true, token);
    }

    public synchronized void releaseReservation(String token) {
        if (token == null || DISABLED_RESERVATION.equals(token)) return;
        unboundReservations.remove(token);
        pendingOrderTokens.entrySet().removeIf(entry -> token.equals(entry.getValue()));
    }

    public synchronized void bindAcceptedOrder(String token, String brokerOrderId) {
        if (token == null || DISABLED_RESERVATION.equals(token)) return;
        if (brokerOrderId == null || brokerOrderId.trim().isEmpty()) return;
        unboundReservations.remove(token);
        if (!completedOrderIds.contains(brokerOrderId)) pendingOrderTokens.put(brokerOrderId, token);
    }

    /** Called only for a broker-confirmed fully completed MIS BUY. */
    public synchronized void onBuyCompleted(PendingOrder pendingOrder) {
        if (pendingOrder == null || pendingOrder.getPositionType() != Position.PositionType.INTRADAY
                || pendingOrder.getOrderId() == null
                || !pendingOrder.isCompleted()
                || pendingOrder.getFilledQty() != pendingOrder.getRequestQty()) return;
        pendingOrderTokens.remove(pendingOrder.getOrderId());
        completedOrderIds.add(pendingOrder.getOrderId());
    }

    /** Release a temporary slot only after a broker-confirmed terminal BUY state. */
    public synchronized void onBuyTerminal(PendingOrder pendingOrder) {
        if (pendingOrder == null || pendingOrder.getOrderId() == null
                || pendingOrder.getPositionType() != Position.PositionType.INTRADAY) return;
        pendingOrderTokens.remove(pendingOrder.getOrderId());
    }

    public synchronized Map<String, Object> getStatus() {
        if (enabled) ensureReady();
        return statusMap();
    }

    public synchronized Map<String, Object> updateSettings(double funds, double carryover) {
        validateSettings(funds, carryover);
        double oldFunds = dailyFunds;
        double oldCarryover = carryoverPercentage;
        dailyFunds = funds;
        carryoverPercentage = carryover;
        try {
            persistConfiguration();
        } catch (RuntimeException e) {
            dailyFunds = oldFunds;
            carryoverPercentage = oldCarryover;
            throw e;
        }
        return statusMap();
    }

    public synchronized Map<String, Object> setEnabled(boolean value) {
        if (value && !enabled) {
            // Re-enable only after a fresh authoritative snapshot. A failed snapshot
            // leaves the feature disabled and does not silently reset the daily count.
            if (!reconcileFromBroker()) {
                throw new IllegalStateException(readinessMessage);
            }
        }
        boolean previous = enabled;
        enabled = value;
        try {
            persistConfiguration();
        } catch (RuntimeException e) {
            enabled = previous;
            throw e;
        }
        if (!value) {
            readinessMessage = "Disabled — BUY orders bypass only the daily capacity check";
        }
        return statusMap();
    }

    private boolean ensureReady() {
        LocalDate today = LocalDate.now(ZONE);
        if (ready && today.equals(initializedDate)) return true;
        return reconcileFromBroker();
    }

    private boolean reconcileFromBroker() {
        LocalDate today = LocalDate.now(ZONE);
        List<Order> snapshot = orderService.fetchOrdersSnapshot();
        if (snapshot == null) {
            ready = false;
            readinessMessage = "Kite order book unavailable; daily BUY capacity is fail-closed";
            return false;
        }
        Set<String> completed = new HashSet<>();
        Map<String, String> pending = new HashMap<>();
        for (Order order : snapshot) {
            if (order == null || !"BUY".equalsIgnoreCase(order.getTransactionType())
                    || !"MIS".equalsIgnoreCase(order.getProduct())) continue;
            LocalDate orderDate = parseOrderDate(order.getOrderTimestamp());
            if (orderDate == null) {
                ready = false;
                readinessMessage = "Cannot determine date for a Kite MIS BUY order; daily capacity is fail-closed";
                return false;
            }
            if (!today.equals(orderDate)) continue;
            String id = order.getOrderId();
            if (id == null || id.trim().isEmpty()) {
                ready = false;
                readinessMessage = "Kite order book contains a MIS BUY without an order ID; daily capacity is fail-closed";
                return false;
            }
            String status = order.getStatus() == null ? "" : order.getStatus().trim().toUpperCase(Locale.ROOT);
            if ("COMPLETE".equals(status)) {
                if (order.getQuantity() == null || order.getFilledQuantity() == null
                        || order.getQuantity() <= 0 || !order.getQuantity().equals(order.getFilledQuantity())) {
                    ready = false;
                    readinessMessage = "A completed Kite MIS BUY has an unverified full-fill quantity; daily capacity is fail-closed";
                    return false;
                }
                completed.add(id);
            } else if (!"CANCELLED".equals(status) && !"REJECTED".equals(status)) {
                // OPEN / partial / trigger-pending / unknown non-terminal states
                // reserve a slot but are not counted as executed entries.
                pending.put(id, "BROKER_RECONCILED");
            }
        }
        completedOrderIds.clear();
        completedOrderIds.addAll(completed);
        pendingOrderTokens.clear();
        pendingOrderTokens.putAll(pending);
        unboundReservations.clear();
        initializedDate = today;
        ready = true;
        readinessMessage = "Reconciled with Kite order book";
        LOG.info("[DailyCapacity] Reconciled today: completed=" + completedOrderIds.size()
                + " pending=" + pendingOrderTokens.size() + " max=" + getMaximumDailyEntries());
        return true;
    }

    private LocalDate parseOrderDate(String value) {
        if (value == null || value.trim().length() < 10) return null;
        try {
            return LocalDate.parse(value.trim().substring(0, 10));
        } catch (Exception ignored) {
            return null;
        }
    }

    private Map<String, Object> statusMap() {
        Map<String, Object> result = new LinkedHashMap<>();
        int maximum = getMaximumDailyEntries();
        int completed = completedOrderIds.size();
        int pending = pendingOrderTokens.size() + unboundReservations.size();
        result.put("enabled", enabled);
        result.put("ready", !enabled || ready);
        result.put("dailyFunds", dailyFunds);
        result.put("carryoverPercentage", carryoverPercentage);
        result.put("capitalPerEntry", CAPITAL_PER_ENTRY);
        result.put("maximumDailyEntries", maximum);
        result.put("completedEntries", completed);
        result.put("pendingEntries", pending);
        result.put("usedEntries", completed + pending);
        result.put("remainingEntries", Math.max(0, maximum - completed - pending));
        result.put("tradingDate", LocalDate.now(ZONE).toString());
        result.put("message", readinessMessage);
        return result;
    }

    private int getMaximumDailyEntries() {
        if (dailyFunds <= 0 || carryoverPercentage <= 0) return 0;
        double totalTradeCapital = dailyFunds * 100.0 / carryoverPercentage;
        return (int) Math.floor(totalTradeCapital / CAPITAL_PER_ENTRY);
    }

    private void validateSettings(double funds, double carryover) {
        if (!Double.isFinite(funds) || funds < 0) throw new IllegalArgumentException("Daily funds must be zero or greater");
        if (!Double.isFinite(carryover) || carryover <= 0 || carryover > 100) {
            throw new IllegalArgumentException("Carryover percentage must be greater than 0 and at most 100");
        }
    }

    private void persistConfiguration() {
        Path target = Path.of(configFile).toAbsolutePath();
        Path parent = target.getParent();
        Path temp = null;
        try {
            if (parent != null) Files.createDirectories(parent);
            temp = Files.createTempFile(parent, target.getFileName().toString(), ".tmp");
            Map<String, Object> config = new LinkedHashMap<>();
            config.put("enabled", enabled);
            config.put("dailyFunds", dailyFunds);
            config.put("carryoverPercentage", carryoverPercentage);
            mapper.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), config);
            try {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (java.nio.file.AtomicMoveNotSupportedException unsupported) {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            if (temp != null) try { Files.deleteIfExists(temp); } catch (IOException ignored) { }
            throw new IllegalStateException("Could not persist daily trade capacity settings", e);
        }
    }
}
