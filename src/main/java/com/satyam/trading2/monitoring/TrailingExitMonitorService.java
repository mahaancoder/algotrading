package com.satyam.trading2.monitoring;

import com.satyam.trading2.datamodel.MomentumTrailingState;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.TradeSide;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.helpers.LatestPriceHelper;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.service.MomentumTrailingStateRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/**
 * Read-only observer for momentum trailing exits.
 *
 * This service deliberately has no dependency on the trailing execution service,
 * broker clients, order routers, execution locks, strategy selectors or BUY logic.
 * It polls in-memory snapshots from its own daemon thread and emits diagnostic
 * logs only. It never submits, modifies or cancels an order.
 *
 * The observer is best-effort: a monitoring exception is isolated from trading.
 */
@Slf4j
@Service
public class TrailingExitMonitorService {
    private static final long HEARTBEAT_INTERVAL_MS = 30_000L;

    private final PositionManager positionManager;
    private final MomentumTrailingStateRepository trailingStateRepository;
    private final PendingOrderRepository pendingOrderRepository;

    private final Map<String, String> lastLoggedFingerprint = new ConcurrentHashMap<>();
    private final Map<String, Long> lastHeartbeatAt = new ConcurrentHashMap<>();
    private final ScheduledExecutorService executor;

    @Value("${monitoring.trailing.enabled:true}")
    private boolean enabled;

    @Value("${monitoring.trailing.poll-ms:2000}")
    private long pollIntervalMs;

    public TrailingExitMonitorService(PositionManager positionManager,
                                      MomentumTrailingStateRepository trailingStateRepository,
                                      PendingOrderRepository pendingOrderRepository) {
        this.positionManager = positionManager;
        this.trailingStateRepository = trailingStateRepository;
        this.pendingOrderRepository = pendingOrderRepository;
        ThreadFactory factory = task -> {
            Thread thread = new Thread(task, "trailing-exit-monitor");
            thread.setDaemon(true);
            return thread;
        };
        this.executor = Executors.newSingleThreadScheduledExecutor(factory);
    }

    @PostConstruct
    public void start() {
        if (!enabled) {
            log.info("[TrailingMonitor] Disabled by monitoring.trailing.enabled=false");
            return;
        }
        long delay = Math.max(1000L, pollIntervalMs);
        executor.scheduleWithFixedDelay(this::safeScan, delay, delay, TimeUnit.MILLISECONDS);
        log.info("[TrailingMonitor] Started read-only observer pollIntervalMs={}", delay);
    }

    @PreDestroy
    public void stop() {
        executor.shutdownNow();
    }

    private void safeScan() {
        if (!enabled) return;
        try {
            for (Position position : positionManager.getAllOpenPositions()) {
                if (position == null || !position.isOpen()
                        || position.getPositionType() != Position.PositionType.INTRADAY
                        || position.getSymbol() == null) {
                    continue;
                }

                String strategy = position.getStrategy() == null ? "" : position.getStrategy();
                String positionKey = position.compositeKey();
                MomentumTrailingState state = trailingStateRepository.find(positionKey);
                // Monitor only positions managed by the momentum trailing lifecycle.
                // State presence is authoritative; strategy-name matching covers the
                // early period before the first trailing state has been created.
                if (state == null && !strategy.toUpperCase(java.util.Locale.ROOT).contains("MOMENTUM")) {
                    continue;
                }
                observe(position, state);
            }
        } catch (Exception e) {
            // Never propagate observer failures into a trading or market-data thread.
            log.warn("[TrailingMonitor] Scan failed; trading path is unaffected: {}", e.toString());
        }
    }

    private void observe(Position position, MomentumTrailingState state) {
        String strategy = position.getStrategy() == null ? "" : position.getStrategy();
        String positionKey = position.compositeKey();
        String symbol = position.getSymbol();
        String broker = position.getBroker() == null ? "KITE" : position.getBroker();
        long now = System.currentTimeMillis();
        long tickAt = LatestPriceHelper.getLastPriceUpdateTime(symbol);
        double ltp = LatestPriceHelper.getLatestPrice(symbol);
        long feedAgeMs = tickAt > 0 ? Math.max(0L, now - tickAt) : -1L;

        String phase = state == null ? "NO_TRAILING_STATE" : safe(state.getPhase(), "UNKNOWN");
        boolean activated = state != null && state.isActivated();
        boolean exitTriggered = state != null && state.isExitTriggered();
        boolean feedGap = state != null && state.isFeedGapObserved();
        String exitOrderId = state == null ? null : state.getExitOrderId();

        PendingOrder localOrder = null;
        if (exitOrderId != null && !exitOrderId.trim().isEmpty()) {
            localOrder = pendingOrderRepository
                    .findByBrokerAndBrokerOrderId(broker, exitOrderId).orElse(null);
            if (localOrder != null && localOrder.getSide() != TradeSide.SELL) {
                localOrder = null;
            }
        }

        String ledgerStatus = localOrder == null || localOrder.getState() == null
                ? "NOT_FOUND_IN_LOCAL_LEDGER" : localOrder.getState().name();
        String diagnosis = diagnose(state, exitOrderId, ledgerStatus, feedAgeMs);
        int requestedQty = localOrder == null ? 0 : localOrder.getRequestQty();
        int filledQty = localOrder == null ? 0 : localOrder.getFilledQty();
        String rejection = localOrder == null ? null : localOrder.getRejectionReason();

        double hwm = state == null ? 0.0 : state.getHighWaterMark();
        double desiredTrigger = state == null ? 0.0 : state.getDesiredTriggerPrice();
        double desiredLimit = state == null ? 0.0 : state.getDesiredLimitPrice();
        double workingTrigger = state == null ? 0.0 : state.getWorkingTriggerPrice();
        double workingLimit = state == null ? 0.0 : state.getWorkingLimitPrice();
        int trackedQty = state == null ? 0 : state.getTrackedQuantity();
        int workingOrderQty = state == null ? 0 : state.getWorkingOrderQuantity();

        String fingerprint = phase + "|" + activated + "|" + exitTriggered + "|" + feedGap
                + "|" + exitOrderId + "|" + ledgerStatus + "|" + filledQty + "|" + requestedQty
                + "|" + Math.round(hwm * 100.0) + "|" + Math.round(desiredTrigger * 100.0)
                + "|" + Math.round(workingTrigger * 100.0) + "|" + feedAgeBucket(feedAgeMs)
                + "|" + diagnosis + "|" + trackedQty + "|" + workingOrderQty;
        String key = positionKey;
        String previous = lastLoggedFingerprint.put(key, fingerprint);
        long lastHeartbeat = lastHeartbeatAt.getOrDefault(key, 0L);
        boolean changed = !fingerprint.equals(previous);
        boolean heartbeatDue = now - lastHeartbeat >= HEARTBEAT_INTERVAL_MS;
        if (!changed && !heartbeatDue) return;
        lastHeartbeatAt.put(key, now);

        log.info("[TrailingMonitor] symbol={} broker={} strategy={} phase={} activated={} "
                        + "exitTriggeredLocal={} feedGap={} qty={} avgBuy={} ltp={} feedAgeMs={} "
                        + "hwm={} desiredTrigger={} desiredLimit={} workingTrigger={} workingLimit={} "
                        + "trackedQty={} workingOrderQty={} exitOrderId={} localOrderStatus={} "
                        + "localOrderFilledQty={} localOrderRequestedQty={} rejectionReason={} "
                        + "stopLossOrderId={} diagnosis={} observation={}",
                symbol, broker, strategy, phase, activated, exitTriggered, feedGap,
                position.getTotalQuantity(), position.getAveragePrice(), ltp, feedAgeMs,
                hwm, desiredTrigger, desiredLimit, workingTrigger, workingLimit,
                trackedQty, workingOrderQty, exitOrderId, ledgerStatus, filledQty, requestedQty, rejection,
                position.getStopLossOrderId(), diagnosis, changed ? "STATE_CHANGE" : "HEARTBEAT");
    }

    private String diagnose(MomentumTrailingState state, String orderId, String ledgerStatus, long feedAgeMs) {
        if (state == null) return "TRAILING_STATE_NOT_CREATED";
        if (feedAgeMs < 0 || feedAgeMs >= 5000L) return "MARKET_DATA_MISSING_OR_STALE";
        if (state.isFeedGapObserved()) return "TRAILING_PAUSED_FOR_FEED_GAP";
        if (!state.isActivated()) return "WAITING_FOR_RECOVERY_ACTIVATION";
        if (state.isExitTriggered()) return "LOCAL_EXIT_TRIGGER_CROSSED_CHECK_BROKER_ORDER";
        if (orderId == null || orderId.trim().isEmpty()) return "ACTIVATED_WITHOUT_EXIT_ORDER_REFERENCE";
        if ("NOT_FOUND_IN_LOCAL_LEDGER".equals(ledgerStatus)) return "ORDER_REFERENCE_NOT_FOUND_IN_LOCAL_LEDGER";
        if ("REJECTED".equals(ledgerStatus)) return "LOCAL_ORDER_REJECTED";
        if ("CANCELLED".equals(ledgerStatus)) return "LOCAL_ORDER_CANCELLED";
        if ("PARTIALLY_FILLED".equals(ledgerStatus)) return "LOCAL_ORDER_PARTIALLY_FILLED";
        if ("COMPLETE".equals(ledgerStatus)) return "LOCAL_ORDER_COMPLETE";
        return "LOCAL_ORDER_LIVE_OR_PENDING";
    }

    private long feedAgeBucket(long ageMs) {
        if (ageMs < 0) return -1L;
        if (ageMs < 1000L) return 0L;
        if (ageMs < 5000L) return 1L;
        if (ageMs < 15000L) return 2L;
        return 3L;
    }

    private String safe(String value, String fallback) {
        return value == null || value.trim().isEmpty() ? fallback : value;
    }
}
