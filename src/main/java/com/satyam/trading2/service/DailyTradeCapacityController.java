package com.satyam.trading2.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.satyam.trading2.datamodel.Order;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.broker.Broker;
import com.satyam.trading2.broker.ExecutionRoute;
import com.satyam.trading2.broker.KiteBrokerProvider;
import com.satyam.trading2.broker.model.BrokerOrderSnapshot;
import com.satyam.trading2.service.OrderServiceV2;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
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
    private static final int DEFAULT_DAILY_TRADE_LIMIT = 20;
    private static final String DISABLED_RESERVATION = "CAPACITY_DISABLED";

    private final OrderServiceV2 orderService;
    @Autowired
    @Lazy
    private KiteBrokerProvider brokerProvider;

    private final ObjectMapper mapper = new ObjectMapper();
    private final Set<String> completedOrderIds = new HashSet<>();
    private final Map<String, String> pendingOrderTokens = new HashMap<>();
    private final Set<String> unboundReservations = new HashSet<>();

    @Value("${daily.trade.capacity.config-file:/home/ec2-user/daily_trade_capacity.json}")
    private String configFile;

    private boolean enabled = true;
    private int dailyTradeLimit = DEFAULT_DAILY_TRADE_LIMIT;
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
                if (node.has("dailyTradeLimit")) dailyTradeLimit = node.get("dailyTradeLimit").asInt(DEFAULT_DAILY_TRADE_LIMIT);
                
            }
            validateSettings(dailyTradeLimit);
        } catch (Exception e) {
            enabled = true;
            dailyTradeLimit = DEFAULT_DAILY_TRADE_LIMIT;
            ready = false;
            readinessMessage = "Capacity settings file is invalid; configure the daily MIS trade limit again";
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
                    );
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
        bindAcceptedOrder(token, "KITE", brokerOrderId);
    }

    public synchronized void bindAcceptedOrder(String token, String broker, String brokerOrderId) {
        if (token == null || DISABLED_RESERVATION.equals(token)) return;
        if (brokerOrderId == null || brokerOrderId.trim().isEmpty()) return;
        unboundReservations.remove(token);
        String key = (broker == null ? "KITE" : broker.toUpperCase(Locale.ROOT)) + "::" + brokerOrderId;
        if (!completedOrderIds.contains(key)) pendingOrderTokens.put(key, token);
    }

    /** Called only for a broker-confirmed fully completed MIS BUY. */
    public synchronized void onBuyCompleted(PendingOrder pendingOrder) {
        if (pendingOrder == null || pendingOrder.getPositionType() != Position.PositionType.INTRADAY
                || pendingOrder.getOrderId() == null
                || !pendingOrder.isCompleted()
                || pendingOrder.getFilledQty() != pendingOrder.getRequestQty()) return;
        String broker = pendingOrder.getBroker() != null ? pendingOrder.getBroker()
                : pendingOrder.getExecutionRoute() != null ? pendingOrder.getExecutionRoute().name() : "KITE";
        String key = broker.toUpperCase(Locale.ROOT) + "::" + pendingOrder.getOrderId();
        pendingOrderTokens.remove(key);
        completedOrderIds.add(key);
    }

    /** Release a temporary slot only after a broker-confirmed terminal BUY state. */
    public synchronized void onBuyTerminal(PendingOrder pendingOrder) {
        if (pendingOrder == null || pendingOrder.getOrderId() == null
                || pendingOrder.getPositionType() != Position.PositionType.INTRADAY) return;
        String broker = pendingOrder.getBroker() != null ? pendingOrder.getBroker()
                : pendingOrder.getExecutionRoute() != null ? pendingOrder.getExecutionRoute().name() : "KITE";
        String key = broker.toUpperCase(Locale.ROOT) + "::" + pendingOrder.getOrderId();
        pendingOrderTokens.remove(key);
        // A terminal partial fill still consumed one MIS entry; only zero-fill
        // cancellation/rejection returns the slot.
        if (pendingOrder.getFilledQty() > 0) completedOrderIds.add(key);
    }

    public synchronized Map<String, Object> getStatus() {
        if (enabled) ensureReady();
        return statusMap();
    }

    public synchronized Map<String, Object> updateSettings(int limit) {
        validateSettings(limit);
        int previous = dailyTradeLimit;
        dailyTradeLimit = limit;
        try { persistConfiguration(); }
        catch (RuntimeException e) { dailyTradeLimit = previous; throw e; }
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
        List<DailyOrder> snapshot = new ArrayList<>();

        // Always include Kite MIS orders; FlatTrade is added when its adapter is enabled.
        List<Order> kiteSnapshot = orderService.fetchOrdersSnapshot();
        if (kiteSnapshot == null) {
            ready = false;
            readinessMessage = "Kite order book unavailable; daily BUY capacity is fail-closed";
            return false;
        }
        for (Order order : kiteSnapshot) {
            if (order == null) continue;
            snapshot.add(new DailyOrder(order.getOrderId(), order.getTransactionType(), order.getProduct(),
                    order.getStatus(), order.getOrderTimestamp(), order.getFilledQuantity(), "KITE"));
        }

        Broker flattrade = brokerProvider.getBroker(ExecutionRoute.FLATTRADE);
        if (flattrade != null) {
            List<BrokerOrderSnapshot> flatSnapshot = flattrade.getOrderBookSnapshot();
            if (flatSnapshot == null) {
                ready = false;
                readinessMessage = "FlatTrade order book unavailable; daily BUY capacity is fail-closed";
                return false;
            }
            for (BrokerOrderSnapshot order : flatSnapshot) {
                if (order == null) continue;
                snapshot.add(new DailyOrder(order.getOrderId(), order.getTransactionType(), order.getProduct(),
                        order.getStatus(), order.getOrderTimestamp(), order.getFilledQuantity(), "FLATTRADE"));
            }
        }

        Set<String> completed = new HashSet<>();
        Map<String, String> pending = new HashMap<>();
        for (DailyOrder order : snapshot) {
            if (!"BUY".equalsIgnoreCase(order.side) || !"MIS".equalsIgnoreCase(order.product)) continue;
            LocalDate orderDate = parseOrderDate(order.timestamp);
            if (orderDate == null) {
                ready = false;
                readinessMessage = "Cannot determine date for a broker MIS BUY order; daily capacity is fail-closed";
                return false;
            }
            if (!today.equals(orderDate)) continue;
            if (order.id == null || order.id.trim().isEmpty()) {
                ready = false;
                readinessMessage = "Broker order book contains a MIS BUY without an order ID; daily capacity is fail-closed";
                return false;
            }
            String status = order.status == null ? "" : order.status.trim().toUpperCase(Locale.ROOT);
            Integer filled = order.filled;
            String key = order.broker + "::" + order.id;
            if ("COMPLETE".equals(status) || (("CANCELLED".equals(status) || "REJECTED".equals(status))
                    && filled != null && filled > 0)) {
                if (filled == null || filled <= 0) {
                    ready = false;
                    readinessMessage = "A terminal broker MIS BUY has an unverified fill quantity; daily capacity is fail-closed";
                    return false;
                }
                completed.add(key);
            } else if (!"CANCELLED".equals(status) && !"REJECTED".equals(status)) {
                pending.put(key, "BROKER_RECONCILED");
            }
        }
        completedOrderIds.clear();
        completedOrderIds.addAll(completed);
        pendingOrderTokens.clear();
        pendingOrderTokens.putAll(pending);
        unboundReservations.clear();
        initializedDate = today;
        ready = true;
        readinessMessage = "Reconciled with Kite and enabled FlatTrade order books";
        LOG.info("[DailyCapacity] Reconciled today: completed=" + completedOrderIds.size()
                + " pending=" + pendingOrderTokens.size() + " max=" + getMaximumDailyEntries());
        return true;
    }

    private static final class DailyOrder {
        private final String id;
        private final String side;
        private final String product;
        private final String status;
        private final String timestamp;
        private final Integer filled;
        private final String broker;

        private DailyOrder(String id, String side, String product, String status,
                           String timestamp, Integer filled) {
            this(id, side, product, status, timestamp, filled, "KITE");
        }

        private DailyOrder(String id, String side, String product, String status,
                           String timestamp, Integer filled, String broker) {
            this.id = id; this.side = side; this.product = product; this.status = status;
            this.timestamp = timestamp; this.filled = filled; this.broker = broker;
        }
    }

    private LocalDate parseOrderDate(String value) {
        if (value == null || value.trim().isEmpty()) return null;
        String text = value.trim();
        try { return LocalDate.parse(text.substring(0, 10)); } catch (Exception ignored) { }
        try {
            java.time.format.DateTimeFormatter fmt = java.time.format.DateTimeFormatter.ofPattern("dd-MM-yyyy HH:mm:ss");
            return java.time.LocalDateTime.parse(text, fmt).toLocalDate();
        } catch (Exception ignored) { }
        try {
            java.time.format.DateTimeFormatter fmt = java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss dd-MM-yyyy");
            return java.time.LocalDateTime.parse(text, fmt).toLocalDate();
        } catch (Exception ignored) { }
        if (text.length() >= 10) {
            try { return LocalDate.parse(text.substring(text.length() - 10), java.time.format.DateTimeFormatter.ofPattern("dd-MM-yyyy")); }
            catch (Exception ignored) { }
        }
        return null;
    }

    private Map<String, Object> statusMap() {
        Map<String, Object> result = new LinkedHashMap<>();
        int maximum = getMaximumDailyEntries();
        int completed = completedOrderIds.size();
        int pending = pendingOrderTokens.size() + unboundReservations.size();
        result.put("enabled", enabled);
        result.put("ready", !enabled || ready);
        result.put("dailyTradeLimit", dailyTradeLimit);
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
        return dailyTradeLimit;
    }

    private void validateSettings(int limit) {
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("Daily MIS trade limit must be between 1 and 500");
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
            config.put("dailyTradeLimit", dailyTradeLimit);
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
