package com.satyam.trading2.service;

import com.satyam.trading2.datamodel.Instrument;
import com.satyam.trading2.datamodel.MomentumTrailingState;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.infrastructure.messaging.BroadcastService;
import com.satyam.trading2.helpers.LatestPriceHelper;
import com.satyam.trading2.order.BrokerOrderRouter;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.order.SellLifecycleLockRegistry;
import com.satyam.trading2.service.TelegramNotificationService;
import com.satyam.trading2.datamodel.Nifty500Stocks;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Map;
import java.util.Set;

/**
 * Dedicated exit manager for Dip-Accumulator-Momentum.
 *
 * Feature is disabled by default. Live order placement additionally requires
 * momentum.trailing.live-enabled=true. Broker-specific round-trip cost estimates
 * must be configured before an exit can be submitted.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MomentumTrailingExitService {
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    // Configuration C thresholds are selected from India market time for each position tick.
    private static final double TRAIL_STEP_PERCENT = 0.1;
    private static final double TRAIL_GAP_PERCENT = 0.2;
    private static final double LIMIT_OFFSET_PERCENT = 0.05;

    private final PositionManager positionManager;
    private final BrokerOrderRouter brokerOrderRouter;
    private final PendingOrderRepository pendingOrderRepository;
    private final MomentumTrailingStateRepository stateRepository;
    private final TelegramNotificationService telegram;
    private final BroadcastService broadcastService;
    private final Environment environment;
    private final Map<String, Long> buyCancelAttemptAt = new ConcurrentHashMap<>();
    private final Map<String, Long> buyCancelAlertAt = new ConcurrentHashMap<>();
    private final Map<String, Long> alertFallbackAt = new ConcurrentHashMap<>();
    private final Set<String> queuedManagementKeys = ConcurrentHashMap.newKeySet();
    private final Set<String> dirtyManagementKeys = ConcurrentHashMap.newKeySet();
    private final AtomicLong managementTaskSequence = new AtomicLong();
    private volatile ThreadPoolExecutor trailingManagementExecutor;
    private volatile boolean stateStoreUnavailableLogged;
    private volatile boolean featureDisabledLogged;

    @Value("${momentum.trailing.enabled:true}")
    private boolean enabled;

    public boolean isEnabled() {
        return enabled;
    }


    @Value("${momentum.trailing.runtime-config-file:/home/ec2-user/momentum_trailing_runtime.json}")
    private String runtimeConfigFile;

    @javax.annotation.PostConstruct
    public void loadRuntimeSetting() {
        Path path = Path.of(runtimeConfigFile);
        if (!Files.exists(path)) return;
        try {
            com.fasterxml.jackson.databind.JsonNode node =
                    new com.fasterxml.jackson.databind.ObjectMapper().readTree(path.toFile());
            if (node != null && node.has("enabled") && node.get("enabled").isBoolean()) {
                enabled = node.get("enabled").asBoolean();
            }
        } catch (Exception e) {
            enabled = false;
            log.error("[MomentumTrailing] Runtime setting unreadable; feature forced OFF: {}", path, e);
        }
    }

    public synchronized boolean setEnabled(boolean value) {
        Path target = Path.of(runtimeConfigFile).toAbsolutePath();
        Path parent = target.getParent();
        Path temp = null;
        try {
            if (parent != null) Files.createDirectories(parent);
            temp = Files.createTempFile(parent, target.getFileName().toString(), ".tmp");
            new com.fasterxml.jackson.databind.ObjectMapper().writeValue(temp.toFile(),
                    java.util.Collections.singletonMap("enabled", value));
            try {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (java.nio.file.AtomicMoveNotSupportedException ignored) {
                Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            enabled = value;
            featureDisabledLogged = false;
            return enabled;
        } catch (Exception e) {
            if (temp != null) try { Files.deleteIfExists(temp); } catch (IOException ignored) { }
            throw new IllegalStateException("Could not persist trailing setting; current setting was not changed", e);
        }
    }

    public String getDisableBehavior() {
        return "Existing broker SL-LIMIT orders remain active; no new trailing updates are sent.";
    }

    public boolean isLiveEnabled() {
        return liveEnabled;
    }

    @Value("${momentum.trailing.live-enabled:true}")
    private boolean liveEnabled;

    @Value("${momentum.trailing.entry-cutoff:14:55}")
    private String entryCutoffText;

    @Value("${momentum.trailing.eod-cutoff:15:00}")
    private String eodCutoffText;

    @Value("${momentum.trailing.action-interval-ms:1000}")
    private long actionIntervalMillis;

    @Value("${momentum.trailing.triggered-profit-buffer-percent:0.5}")
    private double triggeredProfitBufferPercent;

    @Value("${momentum.trailing.buy-cancel-retry-ms:5000}")
    private long buyCancelRetryMillis;

    @Value("${momentum.trailing.alert-repeat-ms:60000}")
    private long alertRepeatMillis;

    @Value("${momentum.trailing.ltp-stale-ms:5000}")
    private long ltpStaleMillis;

    @Value("${momentum.trailing.mis-squareoff-deadline:15:20}")
    private String defaultMisSquareoffDeadline;

    /**
     * Called from the market-data tick path. This method only updates the
     * in-memory/durable trailing decision state and dispatches meaningful changes.
     * Broker REST operations run on independent, priority-aware management workers;
     * the scheduled scan is retained as a reconciliation fallback.
     */
    public void onPriceTick(String symbol, double ltp) {
        // This trailing SL-LIMIT implementation is intentionally Kite-only.
        if (!enabled || symbol == null || !Double.isFinite(ltp) || ltp <= 0) return;
        // The WebSocket callback is a price/state fast path only. Broker-order
        // reconciliation and file-system readiness checks belong to worker threads.
        for (Position position : positionManager.getPositionsForSymbol(symbol).values()) {
            try {
                if (position == null || !position.isOpen()
                        || position.getPositionType() != Position.PositionType.INTRADAY
                        || !MomentumTrailingPolicy.isManagedStrategy(position.getStrategy())
                        || !brokerOrderRouter.isKite(position)
                        || !MomentumTrailingPolicy.isManagedPosition(position, pendingOrderRepository)) continue;
                MomentumTrailingState state = getOrCreateState(position, LocalDate.now(ZONE).toString());
                boolean managementRequired = false;
                synchronized (state) {
                    if (!LocalDate.now(ZONE).toString().equals(state.getTradingDate()) || state.isFeedGapObserved()) continue;
                    double triggerToWatch = Math.max(state.getWorkingTriggerPrice(), state.getDesiredTriggerPrice());
                    if (state.isActivated() && !state.isExitTriggered() && !state.isEodExitRequested()
                            && triggerToWatch > 0 && ltp <= triggerToWatch) {
                        // Latch the crossing durably before waking the independent
                        // broker worker. The scheduler remains a recovery fallback.
                        state.setExitTriggered(true);
                        state.setPhase("EXIT_TRIGGERED");
                        state.setLastOrderActionAt(System.currentTimeMillis());
                        stateRepository.save(state);
                        managementRequired = true;
                    } else {
                        boolean wasActivated = state.isActivated();
                        double previousDesiredTrigger = state.getDesiredTriggerPrice();
                        updateTrailingLevels(state, position, ltp);
                        managementRequired = (!wasActivated && state.isActivated())
                                || state.getDesiredTriggerPrice() > previousDesiredTrigger + 1.0e-9;
                    }
                }
                if (managementRequired) enqueuePositionManagement(position, true);
            } catch (Exception e) {
                // Never let a trailing-state persistence/metadata error break market-data processing.
                log.error("[MomentumTrailing] Tick-state update failed for {}: {}", symbol, e.getMessage(), e);
            }
        }
    }

    @Scheduled(fixedDelayString = "${momentum.trailing.poll-ms:1000}")
    public void manageMomentumPositions() {
        // Standard 1% LIMIT targets are active again. This manager must not
        // retire those targets or submit broker-native SL-LIMIT exits.
        if (!isMomentumTrailingExitManagerEnabled()) return;
        if (!enabled) {
            // Exit ownership must not depend on the trailing feature switch.
            // Retire legacy targets through broker-confirmed cancellation/fill
            // reconciliation even while trailing state tracking is disabled.
            retireLegacyTargetsForOwnedPositions();
            if (!featureDisabledLogged) {
                log.warn("[MomentumTrailing] Disabled: set momentum.trailing.enabled=true to begin state tracking. No SL-LIMIT orders can be submitted.");
                featureDisabledLogged = true;
            }
            return;
        }
        featureDisabledLogged = false;
        LocalTime now = LocalTime.now(ZONE);
        LocalTime entryCutoff = parseTime(entryCutoffText, LocalTime.of(14, 55));
        if (liveEnabled && !now.isBefore(entryCutoff)) {
            // Start draining pending BUYs at the entry cutoff, leaving time for
            // terminal events and partial-fill reconciliation before EOD liquidation.
            cancelAllPendingMomentumBuys();
        }
        if (!MomentumTrailingPolicy.isStateStoreWritable(environment)) {
            // The state store is unavailable, so do not attempt trailing actions;
            // still retire any legacy fixed target to prevent a silent fallback.
            retireLegacyTargetsForOwnedPositions();
            if (!stateStoreUnavailableLogged) {
                log.warn("[MomentumTrailing] State store is not writable; Kite momentum positions remain exit-owned and legacy fixed-target/EOD management is blocked.");
                stateStoreUnavailableLogged = true;
            }
            return;
        }
        stateStoreUnavailableLogged = false;
        List<Position> positions = positionManager.getAllOpenPositions();
        for (Position position : positions) {
            if (position == null || !position.isOpen()
                    || position.getPositionType() != Position.PositionType.INTRADAY
                    || !MomentumTrailingPolicy.isManagedStrategy(position.getStrategy())
                    || !brokerOrderRouter.isKite(position)) continue;
            // Periodic full-position reconciliation is now a fallback dispatch.
            // Broker calls for one symbol no longer block scanning/dispatching others.
            enqueuePositionManagement(position, false);
        }
    }

    @Value("${momentum.trailing.worker-threads:4}")
    private int trailingWorkerThreads;

    @javax.annotation.PostConstruct
    public void startTrailingManagementWorkers() {
        int workers = Math.max(1, Math.min(8, trailingWorkerThreads));
        java.util.concurrent.ThreadFactory factory = new java.util.concurrent.ThreadFactory() {
            private final AtomicLong threadNumber = new AtomicLong();
            @Override public Thread newThread(Runnable task) {
                Thread thread = new Thread(task, "momentum-trailing-manager-" + threadNumber.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            }
        };
        trailingManagementExecutor = new ThreadPoolExecutor(
                workers, workers, 0L, TimeUnit.MILLISECONDS,
                new PriorityBlockingQueue<>(), factory, new ThreadPoolExecutor.AbortPolicy());
        log.info("[MomentumTrailing] Event-driven management workers started count={}", workers);
    }

    @javax.annotation.PreDestroy
    public void stopTrailingManagementWorkers() {
        ThreadPoolExecutor executor = trailingManagementExecutor;
        if (executor != null) executor.shutdownNow();
    }

    /**
     * Coalesced per-position dispatch. Urgent trigger/activation work is ordered
     * ahead of periodic reconciliation. A dirty bit ensures a trigger arriving
     * while that position is already being managed gets another pass immediately.
     */
    @Value("${momentum.trailing.exit-manager-enabled:false}")
    private boolean momentumTrailingExitManagerEnabled;

    private boolean isMomentumTrailingExitManagerEnabled() {
        return momentumTrailingExitManagerEnabled;
    }

    private void enqueuePositionManagement(Position position, boolean urgent) {
        if (!isMomentumTrailingExitManagerEnabled()) return;
        if (position == null || position.compositeKey() == null) return;
        ThreadPoolExecutor executor = trailingManagementExecutor;
        if (executor == null || executor.isShutdown()) return;
        String key = position.compositeKey();
        long submittedAt = System.currentTimeMillis();
        if (!queuedManagementKeys.add(key)) {
            if (urgent) dirtyManagementKeys.add(key);
            log.info("[TRAILING-OBS] MANAGEMENT_COALESCED symbol={} urgent={} dirty={} activeWorkers={} queuedTasks={}",
                    position.getSymbol(), urgent, dirtyManagementKeys.contains(key), executor.getActiveCount(), executor.getQueue().size());
            return;
        }
        try {
            executor.execute(new TrailingManagementTask(position, urgent,
                    managementTaskSequence.incrementAndGet(), submittedAt));
            log.info("[TRAILING-OBS] MANAGEMENT_QUEUED symbol={} urgent={} activeWorkers={} queuedTasks={} poolSize={}",
                    position.getSymbol(), urgent, executor.getActiveCount(), executor.getQueue().size(),
                    executor.getPoolSize());
        } catch (java.util.concurrent.RejectedExecutionException rejected) {
            queuedManagementKeys.remove(key);
            // The durable trigger remains latched; the periodic reconciliation
            // scan will retry. Never run broker work on the WebSocket thread.
            log.error("[MomentumTrailing] Management queue rejected symbol={} urgent={}; periodic recovery remains enabled",
                    position.getSymbol(), urgent);
        }
    }

    private final class TrailingManagementTask implements Runnable, Comparable<TrailingManagementTask> {
        private final Position position;
        private final boolean urgent;
        private final long sequence;
        private final long submittedAtEpochMs;

        private TrailingManagementTask(Position position, boolean urgent, long sequence, long submittedAtEpochMs) {
            this.position = position;
            this.urgent = urgent;
            this.sequence = sequence;
            this.submittedAtEpochMs = submittedAtEpochMs;
        }

        @Override public int compareTo(TrailingManagementTask other) {
            int priority = Boolean.compare(other.urgent, urgent);
            return priority != 0 ? priority : Long.compare(sequence, other.sequence);
        }

        @Override public void run() {
            String key = position.compositeKey();
            long workerStartedAt = System.currentTimeMillis();
            log.info("[TRAILING-OBS] MANAGEMENT_WORKER_STARTED symbol={} urgent={} queueWaitMs={} activeWorkers={} queuedTasks={} thread={}",
                    position.getSymbol(), urgent, workerStartedAt - submittedAtEpochMs,
                    trailingManagementExecutor.getActiveCount(), trailingManagementExecutor.getQueue().size(),
                    Thread.currentThread().getName());
            try {
                processPositionManagement(position);
            } finally {
                long finishedAt = System.currentTimeMillis();
                queuedManagementKeys.remove(key);
                boolean dirty = dirtyManagementKeys.remove(key);
                log.info("[TRAILING-OBS] MANAGEMENT_WORKER_FINISHED symbol={} urgent={} totalDurationMs={} dirtyFollowUp={} activeWorkers={} queuedTasks={}",
                        position.getSymbol(), urgent, finishedAt - workerStartedAt, dirty,
                        trailingManagementExecutor.getActiveCount(), trailingManagementExecutor.getQueue().size());
                if (dirty && position.isOpen()) enqueuePositionManagement(position, true);
            }
        }
    }

    private void processPositionManagement(Position position) {
        if (!enabled || position == null || !position.isOpen()
                || position.getPositionType() != Position.PositionType.INTRADAY
                || !MomentumTrailingPolicy.isManagedStrategy(position.getStrategy())
                || !brokerOrderRouter.isKite(position)
                || !MomentumTrailingPolicy.isStateStoreWritable(environment)) return;
        String today = LocalDate.now(ZONE).toString();
        Object lifecycleLock = SellLifecycleLockRegistry.lockFor(position);
        long lockRequestedAt = System.currentTimeMillis();
        synchronized (lifecycleLock) {
            long lockAcquiredAt = System.currentTimeMillis();
            log.info("[TRAILING-OBS] POSITION_LOCK_ACQUIRED symbol={} lockWaitMs={} thread={}",
                    position.getSymbol(), lockAcquiredAt - lockRequestedAt, Thread.currentThread().getName());
            String outcome = "COMPLETED";
            try {
                stateRepository.restoreBuyOrderIds(position, today);
                if (!MomentumTrailingPolicy.isManagedPosition(position, pendingOrderRepository)) {
                    outcome = "NOT_MANAGED";
                    return;
                }
                LocalTime now = LocalTime.now(ZONE);
                LocalTime eodCutoff = parseTime(eodCutoffText, LocalTime.of(15, 0));
                try {
                    // Serialize all paths for this position, while allowing independent
                    // symbols to progress on separate worker threads.
                    manageOne(position, now, eodCutoff);
                } catch (Exception e) {
                    outcome = "FAILED";
                    log.error("[MomentumTrailing] {} failed closed: {}", position.getSymbol(), e.getMessage(), e);
                    alert(position, "TRAILING_MANAGER_ERROR",
                            "Exit manager failed; no replacement SELL was assumed. " + e.getMessage());
                }
            } finally {
                log.info("[TRAILING-OBS] POSITION_MANAGEMENT_COMPLETED symbol={} outcome={} lockHoldMs={} thread={}",
                        position.getSymbol(), outcome, System.currentTimeMillis() - lockAcquiredAt,
                        Thread.currentThread().getName());
            }
        }
    }

    private void manageOne(Position position, LocalTime now, LocalTime eodCutoff) {
        if (position.getPositionType() != Position.PositionType.INTRADAY) {
            alert(position, "UNEXPECTED_MOMENTUM_HOLDING",
                    "Momentum trailing policy only manages INTRADAY positions. Manual review required.");
            return;
        }
        String today = LocalDate.now(ZONE).toString();
        MomentumTrailingState state = getOrCreateState(position, today);
        if (!today.equals(state.getTradingDate())) {
            alert(position, "TRAILING_STATE_DATE_MISMATCH",
                    "Persisted trailing state belongs to another trading date. No automated order changes were made.");
            return;
        }

        // Persist the EOD ownership transition before checking market-data freshness.
        // A stale feed must not prevent the position from leaving trailing mode or
        // allow the legacy 15:05 conversion scheduler to take ownership.
        if (!state.isEodExitRequested() && !now.isBefore(eodCutoff)) {
            synchronized (state) {
                if (!state.isEodExitRequested()) {
                    state.setEodExitRequested(true);
                    state.setPhase("EOD_EXIT");
                    stateRepository.save(state);
                }
            }
            alert(position, "EOD_EXIT_STARTED",
                    liveEnabled
                            ? "New entries are blocked. The momentum EOD exit is requested and will proceed only through the momentum exit manager when its safety prerequisites are satisfied; no legacy fallback is allowed."
                            : "Shadow tracking reached EOD. No trailing order was sent; momentum positions remain open under momentum exit ownership.");
        }

        LatestPriceHelper.PriceSnapshot priceSnapshot = LatestPriceHelper.getSnapshot(position.getSymbol());
        double ltp = priceSnapshot != null ? priceSnapshot.getPrice() : 0.0;
        long tickAt = priceSnapshot != null ? priceSnapshot.getSourceTimestampMillis() : 0L;
        if (ltp <= 0 || tickAt <= 0 || System.currentTimeMillis() - tickAt > ltpStaleMillis) {
            boolean activeExit;
            synchronized (state) {
                activeExit = state.isActivated() || state.getExitOrderId() != null || state.isEodExitRequested();
                if (activeExit) {
                    state.setFeedGapObserved(true);
                    stateRepository.save(state);
                }
            }
            if (activeExit) {
                alert(position, "TRAILING_FEED_GAP",
                        "Market-data gap observed while an exit was active. Trailing/order replacement is paused until broker order status is reconciled.");
            } else {
                alert(position, "STALE_OR_MISSING_LTP", "Fresh LTP is unavailable; trailing activation is paused.");
            }
            if (state.isEodExitRequested()) {
                LocalTime deadline = parseTime(environment.getProperty(
                        "momentum.trailing.mis-squareoff-deadline." + brokerOf(position), defaultMisSquareoffDeadline),
                        LocalTime.of(15, 20));
                if (!now.isBefore(deadline.minusMinutes(5))) {
                    alert(position, "MIS_SQUAREOFF_DEADLINE_APPROACHING",
                            "EOD position remains unresolved and market data is stale as the broker MIS square-off deadline approaches at "
                                    + deadline + ". Manual intervention is required; the broker may force-square-off.");
                }
            }
            return;
        }
        if (state.getExitOrderId() != null) {
            synchronized (SellLifecycleLockRegistry.lockFor(position)) {
                if (position.getStopLossOrderId() == null) {
                    // Restore the order-to-position link before broker events are handled.
                    position.setStopLossOrderId(state.getExitOrderId());
                    positionManager.updatePosition(position);
                } else if (!state.getExitOrderId().equals(position.getStopLossOrderId())) {
                    alert(position, "TRAILING_ORDER_ID_MISMATCH",
                            "Persisted trailing order ID differs from the position's SELL reference. No automated replacement is safe.");
                    return;
                }
            }
        }
        boolean feedGapObserved;
        synchronized (state) {
            feedGapObserved = state.isFeedGapObserved();
        }
        if (feedGapObserved) {
            if (state.getExitOrderId() != null && state.isExitOrderIsStopLoss()) {
                com.satyam.trading2.broker.model.BrokerOrderStatus brokerStatus =
                        brokerOrderRouter.getOrderStatus(position, state.getExitOrderId());
                if (brokerStatus == com.satyam.trading2.broker.model.BrokerOrderStatus.TRIGGER_PENDING) {
                    synchronized (state) {
                        state.setFeedGapObserved(false);
                        stateRepository.save(state);
                    }
                } else if (brokerStatus == com.satyam.trading2.broker.model.BrokerOrderStatus.OPEN
                        || brokerStatus == com.satyam.trading2.broker.model.BrokerOrderStatus.PARTIALLY_FILLED
                        || brokerStatus == com.satyam.trading2.broker.model.BrokerOrderStatus.COMPLETE) {
                    synchronized (state) {
                        state.setExitTriggered(true);
                        state.setPhase("EXIT_TRIGGERED");
                        state.setFeedGapObserved(false);
                        stateRepository.save(state);
                    }
                } else {
                    alert(position, "TRAILING_FEED_GAP_ORDER_UNRESOLVED",
                            "Could not prove whether the protective SELL triggered during the market-data gap. Manual reconciliation required; no replacement was submitted.");
                    return;
                }
            } else if (state.isActivated() && state.getExitOrderId() == null) {
                // There was no broker stop to inspect during the gap. Conservatively
                // treat the stop as crossed rather than resume trailing after a missed dip.
                synchronized (state) {
                    state.setExitTriggered(true);
                    state.setPhase("EXIT_TRIGGERED");
                    state.setFeedGapObserved(false);
                    stateRepository.save(state);
                }
            } else {
                synchronized (state) {
                    state.setFeedGapObserved(false);
                    stateRepository.save(state);
                }
            }
        }
        if (!state.isActivated() && (state.getExitOrderId() != null || position.getStopLossOrderId() != null)
                && !"AFTERNOON_LIMIT".equals(state.getPhase())) {
            alert(position, "TRAILING_STATE_MISSING_FOR_EXISTING_ORDER",
                    "A protective SELL exists but its persisted activation/high-water state is missing. Manual reconciliation required.");
            return;
        }

        if (liveEnabled && !areMomentumBuysDrained(position)) {
            alert(position, "WAITING_FOR_BUY_DRAIN",
                    "At least one momentum BUY for this broker/symbol is still live or has unreconciled fills. Protective/EOD SELL placement is blocked until the final BUY quantity is confirmed.");
            return; // Never SELL against an unresolved or still-live BUY.
        }

        // Retire any legacy fixed target before evaluating trailing readiness or
        // activation. A cancel request is insufficient: the broker must confirm a
        // terminal order and all cumulative fills must be reconciled.
        if (state.getExitOrderId() == null
                && (position.getTargetOrderId() != null || position.getSecondaryTargetOrderId() != null)
                && !retireLegacyTargets(position)) {
            return;
        }

        if (liveEnabled && !MomentumTrailingPolicy.isLivePolicyReady(
                position, pendingOrderRepository, environment,
                brokerOrderRouter.supportsSellStopLossLimit(position))) {
            String reason = MomentumTrailingPolicy.livePolicyBlockReason(
                    position, pendingOrderRepository, environment,
                    brokerOrderRouter.supportsSellStopLossLimit(position));
            alert(position, "TRAILING_LIVE_POLICY_NOT_READY",
                    "Kite momentum exit ownership is retained, but trailing is waiting: " + reason
                            + ". No legacy fixed-target SELL or holding conversion will be used.");
            return;
        }

        // Keep the state monitor only around in-memory/tiny persistence updates.
        // Never hold it while a broker cancel/reconciliation call is waiting.
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            synchronized (state) {
                synchronizePositionBasis(state, position);
                updateTrailingLevels(state, position, ltp);

                if (!state.isEodExitRequested() && !now.isBefore(eodCutoff)) {
                    state.setEodExitRequested(true);
                    state.setPhase("EOD_EXIT");
                    stateRepository.save(state);
                    alert(position, "EOD_EXIT_STARTED",
                            liveEnabled
                                    ? "New entries must stop. Momentum position is being managed for EOD exit; no holding conversion is permitted."
                                    : "Shadow tracking reached EOD. No trailing order was sent; legacy exit management remains active.");
                }
            }
        }

        // Tracking can be enabled independently, but broker order placement requires
        // a second explicit opt-in so a deploy cannot silently activate live trading.
        double breakEven = netBreakEven(position);
        if (breakEven <= 0) {
            alert(position, "BREAK_EVEN_NOT_CONFIGURED",
                    "Missing/invalid momentum.trailing.round-trip-cost-percent." + brokerOf(position)
                            + ". Configure the broker-specific estimated all-in round-trip cost before enabling exits.");
            return;
        }
        if (Double.compare(state.getEstimatedNetBreakEvenPrice(), breakEven) != 0) {
            state.setEstimatedNetBreakEvenPrice(breakEven);
            stateRepository.save(state);
        }

        if (state.isEodExitRequested()) {
            LocalTime deadline = parseTime(environment.getProperty(
                    "momentum.trailing.mis-squareoff-deadline." + brokerOf(position), defaultMisSquareoffDeadline),
                    LocalTime.of(15, 20));
            if (!now.isBefore(deadline.minusMinutes(5))) {
                String deadlineMessage = ltp < breakEven
                        ? "Position remains below net break-even ₹" + String.format("%.2f", breakEven)
                                + " and the broker MIS square-off deadline is approaching at " + deadline
                                + ". Strict protection prevents a lower SELL limit. Manual intervention is required; the broker may force-square-off."
                        : "Position is still open as the broker MIS square-off deadline approaches at " + deadline
                                + ". Check the outstanding SELL order and intervene manually if it remains unfilled; the broker may force-square-off.";
                alert(position, "MIS_SQUAREOFF_DEADLINE_APPROACHING", deadlineMessage);
            }
        }

        if (!liveEnabled) {
            alert(position, "TRAILING_SHADOW_MODE_ONLY",
                    "Trailing state is being tracked, but momentum.trailing.live-enabled=false. No broker SELL will be sent; the position remains open and legacy fixed-target/EOD exits are blocked.");
            return;
        }

        if (state.isEodExitRequested()) {
            // EOD takes ownership even when trailing never activated. Retire any
            // legacy fixed/secondary targets before creating the EOD exit order.
            if (state.getExitOrderId() == null
                    && (position.getTargetOrderId() != null || position.getSecondaryTargetOrderId() != null)
                    && !retireLegacyTargets(position)) {
                return;
            }
            manageExitOrder(position, state, ltp, breakEven, false);
            return;
        }

        if (isExitTriggered(state)) {
            manageExitOrder(position, state, ltp, breakEven, true);
            return;
        }

        // Recovery activation is mandatory. If price never reaches the configured
        // activation threshold, keep the position open: do not create an afternoon
        // fixed LIMIT SELL or an initial protective SL-LIMIT.
        if (!state.isActivated()) return;
        double triggerToWatch = Math.max(state.getWorkingTriggerPrice(), state.getDesiredTriggerPrice());
        if (triggerToWatch > 0 && ltp <= triggerToWatch) {
            state.setExitTriggered(true);
            state.setPhase("EXIT_TRIGGERED");
            // Give the broker-native SL-LIMIT a short opportunity to execute before
            // switching to controlled limit repricing.
            state.setLastOrderActionAt(System.currentTimeMillis());
            stateRepository.save(state);
            manageExitOrder(position, state, ltp, breakEven, true);
            return;
        }
        ensureProtectiveStop(position, state, breakEven, ltp);
    }

    /**
     * Stop late BUY fills before beginning EOD liquidation. A terminal partial BUY
     * is not considered drained until its cumulative fill has been applied to the
     * local position by the existing broker event/reconciliation lifecycle.
     */
    private void cancelAllPendingMomentumBuys() {
        long now = System.currentTimeMillis();
        for (PendingOrder pending : pendingOrderRepository.findAll()) {
            if (pending == null || pending.getSide() != com.satyam.trading2.datamodel.TradeSide.BUY
                    || (pending.getPositionType() != null
                        && pending.getPositionType() != Position.PositionType.INTRADAY)
                    || !MomentumTrailingPolicy.isManagedStrategy(pending.getStrategy())) continue;
            String broker = pending.getBroker() != null ? pending.getBroker().trim().toUpperCase(java.util.Locale.ROOT)
                    : pending.getExecutionRoute() != null ? pending.getExecutionRoute().name() : "KITE";
            String orderId = pending.getBrokerOrderId() != null ? pending.getBrokerOrderId() : pending.getOrderId();
            String key = broker + "::" + orderId;
            boolean terminal = pending.getState() == com.satyam.trading2.datamodel.PendingOrderState.COMPLETE
                    || pending.getState() == com.satyam.trading2.datamodel.PendingOrderState.CANCELLED
                    || pending.getState() == com.satyam.trading2.datamodel.PendingOrderState.REJECTED;
            if (terminal) {
                buyCancelAttemptAt.remove(key);
                if (pending.getFilledQty() > 0 && !pending.isCompletionProcessed()) {
                    alertPendingBuy(pending, "Terminal BUY has fills not yet applied to position accounting. No EOD SELL may proceed.");
                }
                continue;
            }

            Long lastAttempt = buyCancelAttemptAt.get(key);
            if (lastAttempt != null && now - lastAttempt < Math.max(1000L, buyCancelRetryMillis)) continue;
            try {
                if (brokerOrderRouter.requestBuyCancellation(pending)) {
                    buyCancelAttemptAt.put(key, now);
                    log.warn("[MomentumTrailing] Requested EOD cancellation for pending BUY {} {}",
                            pending.getSymbol(), orderId);
                } else {
                    buyCancelAttemptAt.put(key, now);
                    alertPendingBuy(pending, "Could not route broker cancellation. EOD SELLs remain blocked until this BUY is terminal.");
                }
            } catch (Exception e) {
                buyCancelAttemptAt.put(key, now);
                alertPendingBuy(pending, "BUY cancellation request failed: " + e.getMessage());
            }
        }
    }

    private boolean areMomentumBuysDrained(Position position) {
        if (position == null || position.getSymbol() == null) return false;
        String broker = brokerOrderRouter.brokerOf(position);
        for (PendingOrder buy : pendingOrderRepository.findAll()) {
            if (buy == null || buy.getSide() != com.satyam.trading2.datamodel.TradeSide.BUY
                    || (buy.getPositionType() != null
                        && buy.getPositionType() != Position.PositionType.INTRADAY)
                    || !MomentumTrailingPolicy.isManagedStrategy(buy.getStrategy())
                    || buy.getSymbol() == null || !position.getSymbol().equalsIgnoreCase(buy.getSymbol())
                    || !broker.equals(buy.getBroker() != null ? buy.getBroker().trim().toUpperCase(java.util.Locale.ROOT)
                        : buy.getExecutionRoute() != null ? buy.getExecutionRoute().name() : "KITE")) continue;
            boolean terminal = buy.getState() == com.satyam.trading2.datamodel.PendingOrderState.COMPLETE
                    || buy.getState() == com.satyam.trading2.datamodel.PendingOrderState.CANCELLED
                    || buy.getState() == com.satyam.trading2.datamodel.PendingOrderState.REJECTED;
            if (!terminal || (buy.getFilledQty() > 0 && !buy.isCompletionProcessed())) {
                alert(position, "EOD_WAITING_FOR_BUY_DRAIN",
                        "Momentum BUY " + buy.getOrderId() + " is still live or its fills are unreconciled. No SELL will be submitted until final BUY quantity is known.");
                return false;
            }
        }
        return true;
    }

    private void alertPendingBuy(PendingOrder pending, String message) {
        String broker = pending.getBroker() != null ? pending.getBroker().trim().toUpperCase(java.util.Locale.ROOT)
                : pending.getExecutionRoute() != null ? pending.getExecutionRoute().name() : "KITE";
        String orderId = pending.getBrokerOrderId() != null ? pending.getBrokerOrderId() : pending.getOrderId();
        String key = broker + "::" + orderId;
        long now = System.currentTimeMillis();
        Long last = buyCancelAlertAt.get(key);
        if (last != null && now - last < alertRepeatMillis) return;
        buyCancelAlertAt.put(key, now);
        String body = "Symbol=" + pending.getSymbol() + " Broker=" + broker + " BUY=" + orderId
                + " Filled=" + pending.getFilledQty() + "/" + pending.getRequestQty() + ". " + message;
        telegram.systemAlert("Momentum EOD pending BUY — " + pending.getSymbol(), body);
        log.error("[MomentumTrailing] {}", body);
    }

    private void synchronizePositionBasis(MomentumTrailingState state, Position position) {
        if (position.getAveragePrice() <= 0 || position.getTotalQuantity() <= 0) {
            alert(position, "INVALID_POSITION_BASIS", "Average BUY price or remaining quantity is invalid.");
            return;
        }
        boolean quantityChanged = state.getTrackedQuantity() != position.getTotalQuantity();
        if (Double.compare(state.getAverageBuyPrice(), position.getAveragePrice()) != 0
                || quantityChanged) {
            state.setAverageBuyPrice(position.getAveragePrice());
            state.setTrackedQuantity(position.getTotalQuantity());
            ExitConfig config = exitConfig(LocalTime.now(ZONE));
            state.setActivationPrice(position.getAveragePrice() * (1.0 + config.activationPercent / 100.0));
            // An accumulation changes both the average cost and the quantity covered
            // by the broker stop. Force a cancel/reconcile/replace even if the stop
            // trigger itself did not move; never leave newly bought shares uncovered.
            if (quantityChanged && state.isActivated() && !state.isExitTriggered()) {
                state.setOrderResizeRequired(true);
            }
            // A higher blended cost basis may increase the required stop. Never lower
            // an already-established trigger after an accumulation or reconciliation.
            if (state.isActivated() && !state.isExitTriggered()) {
                double initial = position.getAveragePrice() * (1.0 + exitConfig(LocalTime.now(ZONE)).initialTriggerPercent / 100.0);
                state.setDesiredTriggerPrice(Math.max(state.getDesiredTriggerPrice(), initial));
            }
            stateRepository.save(state);
        }
    }

    private void updateTrailingLevels(MomentumTrailingState state, Position position, double ltp) {
        double average = position.getAveragePrice();
        if (average <= 0 || state.isEodExitRequested() || state.isExitTriggered()
                || "AFTERNOON_LIMIT".equals(state.getPhase())) return;
        ExitConfig config = exitConfig(LocalTime.now(ZONE));
        double activation = average * (1.0 + config.activationPercent / 100.0);
        if (!state.isActivated()) {
            if (ltp < activation) {
                alert(position, "WAITING_FOR_PRICE_RECOVERY",
                        "No initial SL-LIMIT is submitted by design. Waiting for LTP ₹"
                                + String.format("%.2f", activation)
                                + " (activation threshold) before initializing trailing protection.");
                return;
            }
            state.setActivated(true);
            state.setPhase("ACTIVE");
            state.setActivationPrice(activation);
            state.setHighWaterMark(ltp);

            // The first observed tick may gap through several 0.1% steps above
            // activation. Apply every already-completed step immediately rather
            // than waiting for a new high and temporarily leaving the stop too low.
            double stepSize = average * TRAIL_STEP_PERCENT / 100.0;
            long completedSteps = stepSize > 0
                    ? Math.max(0L, (long) Math.floor((ltp - activation) / stepSize + 1.0e-9))
                    : 0L;
            double initialTrigger = average * (1.0 + config.initialTriggerPercent / 100.0);
            double desiredTrigger = initialTrigger + completedSteps * stepSize;
            state.setDesiredTriggerPrice(desiredTrigger);
            state.setDesiredLimitPrice(desiredTrigger * (1.0 - LIMIT_OFFSET_PERCENT / 100.0));
            stateRepository.save(state);
            log.info("[MomentumTrailing] {} activated at LTP={} avg={} trigger={} completedSteps={}",
                    position.getSymbol(), ltp, average, desiredTrigger, completedSteps);
            return;
        }

        if (ltp <= state.getHighWaterMark()) return;
        double highWater = ltp;
        double stepSize = average * TRAIL_STEP_PERCENT / 100.0;
        if (stepSize <= 0) return;
        long completedSteps = Math.max(0L,
                (long) Math.floor((highWater - state.getActivationPrice()) / stepSize + 1.0e-9));
        double baseTrigger = state.getActivationPrice() - average * TRAIL_GAP_PERCENT / 100.0;
        double desiredTrigger = baseTrigger + completedSteps * stepSize;
        desiredTrigger = Math.max(state.getDesiredTriggerPrice(), desiredTrigger);
        state.setHighWaterMark(highWater);
        if (desiredTrigger > state.getDesiredTriggerPrice()) {
            state.setDesiredTriggerPrice(desiredTrigger);
            state.setDesiredLimitPrice(desiredTrigger * (1.0 - LIMIT_OFFSET_PERCENT / 100.0));
            stateRepository.save(state);
        }
    }

    private void ensureProtectiveStop(Position position, MomentumTrailingState state,
                                      double breakEven, double ltp) {
        if (isExitTriggered(state)) {
            manageExitOrder(position, state, LatestPriceHelper.getLatestPrice(position.getSymbol()), breakEven, true);
            return;
        }
        if (state.getExitOrderId() == null && position.getStopLossOrderId() != null) {
            state.setExitOrderId(position.getStopLossOrderId());
            state.setExitOrderIsStopLoss(true);
            stateRepository.save(state);
        }
        if (state.getExitOrderId() == null) {
            if (!retireLegacyTargets(position)) return;
            placeStop(position, state, breakEven, ltp);
            return;
        }
        ensurePendingOrderRecord(position, state);
        PendingOrder working = pendingOrderRepository.findByBrokerAndBrokerOrderId(
                brokerOrderRouter.brokerOf(position), state.getExitOrderId()).orElse(null);
        if (working == null) {
            alert(position, "PROTECTIVE_ORDER_LEDGER_MISSING",
                    "Cannot find the local pending-order record for protective SELL " + state.getExitOrderId());
            return;
        }
        if (working.getState() == com.satyam.trading2.datamodel.PendingOrderState.COMPLETE) {
            alert(position, "PROTECTIVE_ORDER_COMPLETE_UNRECONCILED",
                    "Broker reports protective SELL complete but position is still open locally. Waiting for reconciliation.");
            return;
        }
        if (working.getFilledQty() > 0
                || working.getState() == com.satyam.trading2.datamodel.PendingOrderState.PARTIALLY_FILLED) {
            // Any broker-confirmed fill on the protective SELL means the stop has
            // activated. Freeze trailing and manage only the broker-reconciled remainder.
            state.setExitTriggered(true);
            state.setPhase("EXIT_TRIGGERED");
            stateRepository.save(state);
            manageExitOrder(position, state, ltp, breakEven, true);
            return;
        }
        // A successful PUT response is only an acknowledgement. Do not publish
        // amended prices as working until a fresh Kite order-book snapshot confirms
        // the same broker order ID, quantity, trigger and limit.
        if (state.getPendingModifyAt() > 0) {
            Boolean confirmed = brokerOrderRouter.isStopLossAmendmentBrokerConfirmed(
                    state.getExitOrderId(), state.getPendingTriggerPrice(),
                    state.getPendingLimitPrice(), state.getWorkingOrderQuantity());
            if (Boolean.TRUE.equals(confirmed)) {
                state.setWorkingTriggerPrice(state.getPendingTriggerPrice());
                state.setWorkingLimitPrice(state.getPendingLimitPrice());
                state.setPendingTriggerPrice(0);
                state.setPendingLimitPrice(0);
                state.setPendingModifyAt(0);
                state.setOrderResizeRequired(false);
                stateRepository.save(state);
                log.info("[MomentumTrailing] Broker confirmed SL amendment symbol={} orderId={} trigger={} limit={}",
                        position.getSymbol(), state.getExitOrderId(),
                        state.getWorkingTriggerPrice(), state.getWorkingLimitPrice());
            } else if (confirmed == null) {
                alert(position, "SL_AMENDMENT_CONFIRMATION_UNAVAILABLE",
                        "Kite order-book confirmation is unavailable. The existing broker order remains authoritative; no further amendment will be sent.");
                return;
            } else if (System.currentTimeMillis() - state.getPendingModifyAt() < 3000L) {
                return; // Allow Kite's order book to reflect the accepted amendment.
            } else {
                log.warn("[MomentumTrailing] Kite has not confirmed pending SL amendment; retrying only after fresh quote validation symbol={} orderId={} pendingTrigger={} pendingLimit={}",
                        position.getSymbol(), state.getExitOrderId(),
                        state.getPendingTriggerPrice(), state.getPendingLimitPrice());
                state.setPendingTriggerPrice(0);
                state.setPendingLimitPrice(0);
                state.setPendingModifyAt(0);
                stateRepository.save(state);
            }
        }
        if (working.getState() == com.satyam.trading2.datamodel.PendingOrderState.CANCELLED
                || working.getState() == com.satyam.trading2.datamodel.PendingOrderState.REJECTED) {
            if (!brokerOrderRouter.cancelAndConfirmSellForReplacement(position, state.getExitOrderId(), 3000L)) {
                alert(position, "PROTECTIVE_ORDER_TERMINAL_UNRECONCILED",
                        "Protective SELL is terminal but its fills/cancellation are not reconciled. Replacement blocked.");
                return;
            }
            clearCurrentExitOrder(position, state);
            placeStop(position, state, breakEven, ltp);
            return;
        }
        if (isExitTriggered(state)) {
            manageExitOrder(position, state, LatestPriceHelper.getLatestPrice(position.getSymbol()), breakEven, true);
            return;
        }
        if (state.isOrderResizeRequired()
                || (state.getWorkingLimitPrice() > 0 && state.getWorkingLimitPrice() + 1.0e-9 < breakEven)
                || (state.getWorkingTriggerPrice() > 0
                    && state.getDesiredTriggerPrice() > state.getWorkingTriggerPrice() + tickSize(position.getSymbol()) / 2.0)) {
            // Routine trailing changes amend the existing broker order. Never
            // cancel/recreate a healthy protective SL-LIMIT merely because its
            // trigger or limit has advanced.
            if (isExitTriggered(state)) {
                manageExitOrder(position, state, LatestPriceHelper.getLatestPrice(position.getSymbol()), breakEven, true);
                return;
            }
            PricePair amendedPrices = stopPrices(position.getSymbol(), state.getDesiredTriggerPrice(),
                    state.getDesiredLimitPrice(), breakEven);
            if (amendedPrices == null) {
                alert(position, "TRAILING_STOP_MODIFY_PRICE_INVALID",
                        "Cannot safely amend the existing SL-LIMIT without violating tick-size or net break-even constraints. Existing broker order remains untouched.");
                return;
            }
            int amendedQuantity = position.getTotalQuantity();
            long now = System.currentTimeMillis();
            if (now - state.getLastModifyAttemptAt() < 2000L) return;
            state.setLastModifyAttemptAt(now);
            stateRepository.save(state);
            long modifyStartedAt = System.currentTimeMillis();
            boolean modified = brokerOrderRouter.modifyStopLossSell(position, state.getExitOrderId(),
                    amendedPrices.trigger, amendedPrices.limit, amendedQuantity);
            log.info("[TRAILING-OBS] KITE_SL_LIMIT_MODIFY_RESPONSE symbol={} orderId={} durationMs={} accepted={} qty={} trigger={} limit={}",
                    position.getSymbol(), state.getExitOrderId(), System.currentTimeMillis() - modifyStartedAt,
                    modified, amendedQuantity, amendedPrices.trigger, amendedPrices.limit);
            if (!modified) {
                alert(position, "TRAILING_STOP_MODIFY_FAILED",
                        "Kite did not accept the in-place amendment after fresh LTP validation. Existing broker prices and order ID remain authoritative; a later pass may recalculate and retry.");
                return;
            }
            // Persist the requested amendment separately. Working prices remain the
            // last broker-confirmed values until the order book confirms this update.
            state.setPendingTriggerPrice(amendedPrices.trigger);
            state.setPendingLimitPrice(amendedPrices.limit);
            state.setPendingModifyAt(System.currentTimeMillis());
            state.setLastOrderActionAt(System.currentTimeMillis());
            stateRepository.save(state);
        }
    }

    private void retireLegacyTargetsForOwnedPositions() {
        for (Position position : positionManager.getAllOpenPositions()) {
            if (!MomentumTrailingPolicy.isKiteMomentumExitOwned(position)
                    || (position.getTargetOrderId() == null && position.getSecondaryTargetOrderId() == null)) {
                continue;
            }
            try {
                synchronized (SellLifecycleLockRegistry.lockFor(position)) {
                    if (position.isOpen() && (position.getTargetOrderId() != null
                            || position.getSecondaryTargetOrderId() != null)) {
                        retireLegacyTargets(position);
                    }
                }
            } catch (Exception e) {
                log.error("[MomentumTrailing] Could not retire legacy target for {}: {}",
                        position.getSymbol(), e.getMessage(), e);
            }
        }
    }

    private boolean retireLegacyTargets(Position position) {
        String target = position.getTargetOrderId();
        String secondary = position.getSecondaryTargetOrderId();
        if (target != null && !brokerOrderRouter.cancelAndConfirmSellForReplacement(position, target, 3000L)) {
            alert(position, "LEGACY_TARGET_UNRESOLVED",
                    "Legacy fixed target SELL " + target + " is not terminal with all cumulative fills reconciled.");
            return false;
        }
        if (secondary != null && !brokerOrderRouter.cancelAndConfirmSellForReplacement(position, secondary, 3000L)) {
            alert(position, "LEGACY_SECONDARY_SELL_UNRESOLVED",
                    "Legacy secondary SELL " + secondary + " is not terminal with all cumulative fills reconciled.");
            return false;
        }
        if (target != null) position.setTargetOrderId(null);
        if (secondary != null) {
            position.setSecondaryTargetOrderId(null);
            position.setSecondaryTargetQty(0);
            position.setSecondaryTargetPlaced(false);
        }
        position.setTargetPlaced(false);
        positionManager.updatePosition(position);
        return true;
    }

    private void placeAfternoonLimit(Position position, MomentumTrailingState state, double breakEven) {
        if (!liveEnabled) {
            alert(position, "AFTERNOON_LIMIT_SHADOW_ONLY",
                    "14:00 IST afternoon SELL LIMIT condition reached; shadow mode did not submit an order.");
            return;
        }
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (!position.isOpen() || position.getTotalQuantity() <= 0) return;
            if (!areMomentumBuysDrained(position)) return;

            if (state.getExitOrderId() != null) {
                ensurePendingOrderRecord(position, state);
                PendingOrder working = pendingOrderRepository.findByBrokerAndBrokerOrderId(
                        brokerOrderRouter.brokerOf(position), state.getExitOrderId()).orElse(null);
                if (working == null) {
                    alert(position, "AFTERNOON_LIMIT_LEDGER_MISSING",
                            "Cannot verify the existing afternoon SELL order. No replacement submitted.");
                    return;
                }
                if (working.getState() == com.satyam.trading2.datamodel.PendingOrderState.COMPLETE
                        || working.getFilledQty() > 0
                        || working.getState() == com.satyam.trading2.datamodel.PendingOrderState.PARTIALLY_FILLED) {
                    alert(position, "AFTERNOON_LIMIT_FILL_RECONCILIATION",
                            "Afternoon SELL has broker-reported fills. Waiting for position accounting/reconciliation.");
                    return;
                }
                if (working.getState() != com.satyam.trading2.datamodel.PendingOrderState.CANCELLED
                        && working.getState() != com.satyam.trading2.datamodel.PendingOrderState.REJECTED) {
                    return; // Keep the resting order; never churn it.
                }
                if (!brokerOrderRouter.cancelAndConfirmSellForReplacement(
                        position, state.getExitOrderId(), 3000L)) {
                    alert(position, "AFTERNOON_LIMIT_TERMINAL_UNCONFIRMED",
                            "Afternoon SELL is terminal but cancellation/fill reconciliation is not confirmed. Replacement blocked.");
                    return;
                }
                clearCurrentExitOrder(position, state);
            }

            if (!retireLegacyTargets(position)) return;
            double currentBreakEven = netBreakEven(position);
            if (currentBreakEven <= 0) {
                alert(position, "BREAK_EVEN_NOT_CONFIGURED",
                        "Cannot submit the afternoon SELL LIMIT without broker-specific net break-even configuration.");
                return;
            }
            double rawLimit = position.getAveragePrice() * 1.0005;
            double limit = ceilToTick(position.getSymbol(), rawLimit);
            if (limit <= 0 || limit + 1.0e-9 < currentBreakEven) {
                alert(position, "AFTERNOON_LIMIT_BELOW_BREAK_EVEN",
                        "The +0.05% afternoon SELL LIMIT would be below estimated net break-even after tick rounding. Strict no-loss protection blocked the order.");
                return;
            }
            int quantity = position.getTotalQuantity();
            long brokerCallStartedAt = System.currentTimeMillis();
            log.info("[TRAILING-OBS] KITE_LIMIT_SELL_REQUEST symbol={} qty={} limit={} thread={}",
                    position.getSymbol(), quantity, limit, Thread.currentThread().getName());
            String orderId = brokerOrderRouter.placeLimitSell(position, position.getSymbol(),
                    limit, quantity, false, position.getStrategy());
            log.info("[TRAILING-OBS] KITE_LIMIT_SELL_RESPONSE symbol={} durationMs={} accepted={} orderId={}",
                    position.getSymbol(), System.currentTimeMillis() - brokerCallStartedAt,
                    orderId != null, orderId);
            if (orderId == null) {
                alert(position, "AFTERNOON_LIMIT_SUBMISSION_FAILED",
                        "Broker did not confirm acceptance of the 14:00 afternoon SELL LIMIT.");
                return;
            }
            position.setStopLossOrderId(orderId);
            positionManager.updatePosition(position);
            synchronized (state) {
                state.setExitOrderId(orderId);
                state.setExitOrderIsStopLoss(false);
                state.setWorkingTriggerPrice(0);
                state.setWorkingLimitPrice(limit);
                state.setWorkingOrderQuantity(quantity);
                state.setLastOrderActionAt(System.currentTimeMillis());
                state.setPhase("AFTERNOON_LIMIT");
                stateRepository.save(state);
            }
            persistPendingOrder(position, orderId, limit, quantity);
            log.info("[MomentumTrailing] Afternoon SELL LIMIT placed {} qty={} limit={}",
                    position.getSymbol(), quantity, limit);
        }
    }

    private void placeStop(Position position, MomentumTrailingState state, double breakEven, double ltp) {
        // Hold the shared position lock from basis refresh through broker acceptance,
        // local order linking and pending-ledger persistence. A fast fill callback must
        // not arrive before stopLossOrderId and its PendingOrder record are visible.
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (!position.isOpen() || position.getTotalQuantity() <= 0) return;
            synchronized (state) {
                synchronizePositionBasis(state, position);
            }
            double currentBreakEven = netBreakEven(position);
            if (currentBreakEven <= 0) currentBreakEven = breakEven;
            double tick = tickSize(position.getSymbol());
            if (tick <= 0 || ltp + 1.0e-9 < state.getDesiredTriggerPrice() + tick) {
                alert(position, "WAITING_FOR_SELL_STOP_TRIGGER_CLEARANCE",
                        "Waiting until LTP is at least one valid instrument tick above the desired SELL SL-LIMIT trigger. No order submitted.");
                return;
            }
            PricePair prices = stopPrices(position.getSymbol(), state.getDesiredTriggerPrice(),
                    state.getDesiredLimitPrice(), currentBreakEven);
            if (prices == null) {
                alert(position, "INVALID_SL_LIMIT_PRICES",
                        "Tick-size rounding cannot produce a valid SELL SL-LIMIT with limit at/above net break-even.");
                return;
            }
            int quantity = position.getTotalQuantity();
            long brokerCallStartedAt = System.currentTimeMillis();
            log.info("[TRAILING-OBS] KITE_SL_LIMIT_REQUEST symbol={} qty={} trigger={} limit={} thread={}",
                    position.getSymbol(), quantity, prices.trigger, prices.limit, Thread.currentThread().getName());
            String orderId = brokerOrderRouter.placeStopLossSell(position, position.getSymbol(),
                    prices.trigger, prices.limit, quantity, position.getStrategy());
            log.info("[TRAILING-OBS] KITE_SL_LIMIT_RESPONSE symbol={} durationMs={} accepted={} orderId={}",
                    position.getSymbol(), System.currentTimeMillis() - brokerCallStartedAt,
                    orderId != null, orderId);
            if (orderId == null) {
                alert(position, "SL_LIMIT_SUBMISSION_FAILED",
                        "Broker did not confirm acceptance of the protective SELL SL-LIMIT order.");
                return;
            }
            position.setStopLossOrderId(orderId);
            positionManager.updatePosition(position);
            synchronized (state) {
                state.setExitOrderId(orderId);
                state.setExitOrderIsStopLoss(true);
                state.setWorkingTriggerPrice(prices.trigger);
                state.setWorkingLimitPrice(prices.limit);
                state.setWorkingOrderQuantity(quantity);
                state.setOrderResizeRequired(false);
                state.setLastOrderActionAt(System.currentTimeMillis());
                state.setPhase(state.isExitTriggered() ? "EXIT_TRIGGERED" : "ACTIVE");
                stateRepository.save(state);
            }
            persistPendingOrder(position, orderId, prices.limit, quantity);
            log.info("[MomentumTrailing] Protective SL-LIMIT placed {} qty={} trigger={} limit={}",
                    position.getSymbol(), quantity, prices.trigger, prices.limit);
        }
    }

    private void manageExitOrder(Position position, MomentumTrailingState state,
                                 double ltp, double breakEven, boolean trailingTriggered) {
        if (state.getExitOrderId() == null && position.getStopLossOrderId() != null) {
            state.setExitOrderId(position.getStopLossOrderId());
            state.setExitOrderIsStopLoss(state.getWorkingTriggerPrice() > 0);
            stateRepository.save(state);
        }
        if (state.getExitOrderId() != null) {
            ensurePendingOrderRecord(position, state);
        }

        // Once a broker-native SELL SL-LIMIT has triggered and LTP falls below
        // its limit, the resting order is no longer executable at the requested
        // price. Retire it only after broker-confirmed cancellation and fill
        // reconciliation, then let the existing trailing monitor wait for recovery.
        if (trailingTriggered && !state.isEodExitRequested()
                && state.isExitOrderIsStopLoss() && state.getExitOrderId() != null
                && state.getWorkingLimitPrice() > 0
                && ltp + 1.0e-9 < state.getWorkingLimitPrice()) {
            String unmarketableOrderId = state.getExitOrderId();
            double unmarketableLimit = state.getWorkingLimitPrice();
            if (!brokerOrderRouter.cancelAndConfirmSellForReplacement(
                    position, unmarketableOrderId, 3000L)) {
                alert(position, "TRAILING_SL_UNMARKETABLE_CANCEL_UNCONFIRMED",
                        "LTP is below the protective SELL SL-LIMIT price, but broker cancellation/fill reconciliation is not confirmed. The existing order remains authoritative; no replacement SELL was submitted.");
                return;
            }
            clearCurrentExitOrder(position, state);
            synchronized (state) {
                state.setPhase("WAITING_FOR_RECOVERY");
                state.setLastOrderActionAt(System.currentTimeMillis());
                stateRepository.save(state);
            }
            log.info("[MomentumTrailing] Unmarketable triggered SL cancelled; waiting for recovery {} orderId={} ltp={} oldLimit={} remainingQty={}",
                    position.getSymbol(), unmarketableOrderId, ltp,
                    unmarketableLimit, position.getTotalQuantity());
            return;
        }

        // A triggered stop that was retired above remains in recovery mode. Re-arm
        // the normal broker SL-LIMIT only after LTP has recovered far enough above
        // the trailing trigger to satisfy Kite's SELL stop trigger-price clearance.
        // Keep the original high-water mark and trailing levels; do not reset them.
        if (trailingTriggered && !state.isEodExitRequested()
                && state.getExitOrderId() == null
                && "WAITING_FOR_RECOVERY".equals(state.getPhase())) {
            double tick = tickSize(position.getSymbol());
            double rearmThreshold = state.getDesiredTriggerPrice() + tick;
            if (tick <= 0 || state.getDesiredTriggerPrice() <= 0
                    || ltp + 1.0e-9 < rearmThreshold) {
                return;
            }
            synchronized (state) {
                state.setExitTriggered(false);
                state.setPhase("ACTIVE");
                state.setLastOrderActionAt(System.currentTimeMillis());
                stateRepository.save(state);
            }
            log.info("[MomentumTrailing] Price recovered; re-arming protective SL {} ltp={} trigger={} threshold={}",
                    position.getSymbol(), ltp, state.getDesiredTriggerPrice(), rearmThreshold);
            ensureProtectiveStop(position, state, breakEven, ltp);
            return;
        }

        double requiredExitFloor = requiredExitFloor(position, breakEven, trailingTriggered);
        if (requiredExitFloor <= 0) {
            alert(position, "TRIGGERED_PROFIT_FLOOR_UNAVAILABLE",
                    "Cannot calculate the configured triggered-exit floor from a valid break-even and instrument tick size. No SELL was submitted.");
            return;
        }

        if (state.isExitOrderIsStopLoss() && state.getExitOrderId() != null
                && state.getWorkingLimitPrice() + 1.0e-9 < requiredExitFloor) {
            if (!brokerOrderRouter.cancelAndConfirmSellForReplacement(
                    position, state.getExitOrderId(), 3000L)) {
                alert(position, "EXIT_FLOOR_STOP_CANCEL_UNCONFIRMED",
                        "Protective SELL limit is below the required exit floor, but broker cancellation/fill reconciliation is not confirmed. No replacement was submitted.");
                return;
            }
            clearCurrentExitOrder(position, state);
        }
        if (ltp + 1.0e-9 < requiredExitFloor) {
            if (!"EXIT_BLOCKED".equals(state.getPhase())) {
                state.setPhase("EXIT_BLOCKED");
                stateRepository.save(state);
            }
            alert(position, trailingTriggered ? "TRAILING_EXIT_BELOW_PROFIT_FLOOR" : "EOD_EXIT_BELOW_BREAK_EVEN",
                    "LTP is below the required exit floor ₹" + String.format("%.2f", requiredExitFloor)
                            + (trailingTriggered ? " (net break-even plus configured profit buffer)." :
                            ". Strict break-even protection is active.")
                            + " No lower SELL limit will be submitted; position remains unresolved.");
            return;
        }

        long now = System.currentTimeMillis();
        if (now - state.getLastOrderActionAt() < actionIntervalMillis) return;

        // Do not churn an already-working LIMIT order. Reprice only when the market
        // has moved down enough that the current SELL limit is no longer competitive.
        double desiredLimit = ceilToTick(position.getSymbol(), Math.max(requiredExitFloor, ltp));
        if (desiredLimit < requiredExitFloor || desiredLimit <= 0) {
            alert(position, "EXIT_LIMIT_ROUNDING_BLOCKED",
                    "Cannot round the exit limit to a valid tick without crossing the required exit floor.");
            return;
        }
        double tick = tickSize(position.getSymbol());
        boolean needsReplacement = state.getExitOrderId() == null
                || state.isExitOrderIsStopLoss()
                || (state.getWorkingLimitPrice() > 0
                    && (state.getWorkingLimitPrice() + 1.0e-9 < requiredExitFloor
                        || desiredLimit < state.getWorkingLimitPrice() - Math.max(tick / 2.0, 0.000001)));
        if (state.getExitOrderId() != null) {
            PendingOrder working = pendingOrderRepository.findByBrokerAndBrokerOrderId(
                    brokerOrderRouter.brokerOf(position), state.getExitOrderId()).orElse(null);
            if (working == null) {
                alert(position, "EXIT_ORDER_LEDGER_MISSING",
                        "Cannot find local pending-order record for exit SELL " + state.getExitOrderId());
                return;
            }
            if (working.getState() == com.satyam.trading2.datamodel.PendingOrderState.COMPLETE) {
                alert(position, "EXIT_ORDER_COMPLETE_UNRECONCILED",
                        "Broker reports exit SELL complete but the position is still open locally. Waiting for reconciliation.");
                return;
            }
            if (working.getState() == com.satyam.trading2.datamodel.PendingOrderState.CANCELLED
                    || working.getState() == com.satyam.trading2.datamodel.PendingOrderState.REJECTED) {
                needsReplacement = true;
            }
        }
        if (!needsReplacement) return;

        if (state.getExitOrderId() != null) {
            if (!brokerOrderRouter.cancelAndConfirmSellForReplacement(
                    position, state.getExitOrderId(), 3000L)) {
                alert(position, "EXIT_ORDER_RECONCILIATION_PENDING",
                        "Triggered/EOD SELL is not terminal with all cumulative fills reconciled. No replacement order was submitted.");
                return;
            }
            clearCurrentExitOrder(position, state);
        }

        if (!position.isOpen() || position.getTotalQuantity() <= 0) {
            state.setPhase("CLOSED");
            stateRepository.save(state);
            return;
        }

        // The current Kite WebSocket integration stores LTP but not best bid depth.
        // LTP is therefore only a quote proxy. Live enablement is OFF by default until
        // bid-depth sourcing and broker-specific fills are independently verified.
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (!position.isOpen() || position.getTotalQuantity() <= 0) {
                synchronized (state) {
                    state.setPhase("CLOSED");
                    stateRepository.save(state);
                }
                return;
            }
            double currentBreakEven = netBreakEven(position);
            if (currentBreakEven <= 0) {
                alert(position, "BREAK_EVEN_NOT_CONFIGURED",
                        "Cannot submit the remaining-quantity SELL because the broker-specific net break-even estimate is unavailable.");
                return;
            }
            double currentExitFloor = requiredExitFloor(position, currentBreakEven, trailingTriggered);
            if (currentExitFloor <= 0) {
                alert(position, "TRIGGERED_PROFIT_FLOOR_UNAVAILABLE",
                        "Cannot calculate the refreshed exit floor. No SELL was submitted.");
                return;
            }
            if (ltp + 1.0e-9 < currentExitFloor) {
                synchronized (state) {
                    state.setPhase("EXIT_BLOCKED");
                    stateRepository.save(state);
                }
                alert(position, trailingTriggered ? "TRAILING_EXIT_BELOW_PROFIT_FLOOR" : "EOD_EXIT_BELOW_BREAK_EVEN",
                        "LTP is below the refreshed exit floor ₹" + String.format("%.2f", currentExitFloor)
                                + ". No lower SELL limit was submitted.");
                return;
            }
            double limit = ceilToTick(position.getSymbol(), Math.max(currentExitFloor, ltp));
            if (limit <= 0 || limit + 1.0e-9 < currentExitFloor) {
                alert(position, "EXIT_LIMIT_ROUNDING_BLOCKED",
                        "Cannot round the exit limit to a valid tick without crossing the refreshed exit floor.");
                return;
            }
            int remainingQuantity = position.getTotalQuantity();
            String orderId = brokerOrderRouter.placeLimitSell(position, position.getSymbol(),
                    limit, remainingQuantity, false, position.getStrategy());
            if (orderId == null) {
                alert(position, "EXIT_LIMIT_SUBMISSION_FAILED",
                        "Broker did not confirm acceptance of the repriced remaining-quantity SELL.");
                return;
            }
            // Publish the order-to-position link before releasing the shared lock,
            // so an immediate broker fill event can resolve this position safely.
            position.setStopLossOrderId(orderId);
            positionManager.updatePosition(position);
            synchronized (state) {
                state.setExitOrderId(orderId);
                state.setExitOrderIsStopLoss(false);
                state.setWorkingTriggerPrice(0);
                state.setWorkingLimitPrice(limit);
                state.setWorkingOrderQuantity(remainingQuantity);
                state.setLastOrderActionAt(now);
                state.setPhase(state.isEodExitRequested() ? "EOD_EXIT" : "EXIT_REPRICING");
                stateRepository.save(state);
            }
            persistPendingOrder(position, orderId, limit, remainingQuantity);
        }
    }

    /**
     * Trailing-triggered exits require a configurable profit buffer above the
     * broker-specific net break-even. EOD exits retain the strict break-even floor
     * so the buffer cannot prevent the configured end-of-day exit path.
     */
    private double requiredExitFloor(Position position, double breakEven, boolean trailingTriggered) {
        if (!Double.isFinite(breakEven) || breakEven <= 0) return -1;
        double bufferPercent = trailingTriggered ? triggeredProfitBufferPercent : 0.0;
        if (!Double.isFinite(bufferPercent) || bufferPercent < 0 || bufferPercent > 5) return -1;
        double rawFloor = breakEven * (1.0 + bufferPercent / 100.0);
        return ceilToTick(position.getSymbol(), rawFloor);
    }

    private void clearCurrentExitOrder(Position position, MomentumTrailingState state) {
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            position.setStopLossOrderId(null);
            positionManager.updatePosition(position);
            synchronized (state) {
                state.setExitOrderId(null);
                state.setExitOrderIsStopLoss(false);
                state.setWorkingTriggerPrice(0);
                state.setWorkingLimitPrice(0);
                state.setWorkingOrderQuantity(0);
                state.setLastOrderActionAt(System.currentTimeMillis());
                stateRepository.save(state);
            }
        }
    }

    private void ensurePendingOrderRecord(Position position, MomentumTrailingState state) {
        String orderId = state.getExitOrderId();
        if (orderId == null) return;
        String broker = brokerOrderRouter.brokerOf(position);
        if (pendingOrderRepository.findByBrokerAndBrokerOrderId(broker, orderId).isPresent()) return;
        double requestedPrice = state.getWorkingLimitPrice() > 0
                ? state.getWorkingLimitPrice() : state.getDesiredLimitPrice();
        int requestedQuantity = state.getWorkingOrderQuantity();
        if (requestedQuantity <= 0) {
            alert(position, "SELL_LEDGER_RECOVERY_QUANTITY_MISSING",
                    "Cannot reconstruct the original accepted SELL quantity. Manual broker reconciliation required.");
            throw new IllegalStateException("Missing original quantity for accepted SELL " + orderId);
        }
        persistPendingOrder(position, orderId, requestedPrice, requestedQuantity);
    }

    private void persistPendingOrder(Position position, String orderId, double requestedPrice,
                                     int requestedQuantity) {
        String broker = brokerOrderRouter.brokerOf(position);
        if (pendingOrderRepository.findByBrokerAndBrokerOrderId(broker, orderId).isPresent()) return;
        PendingOrder pending = brokerOrderRouter.createSellPending(position, orderId,
                position.getSymbol(), position.getStrategy(), requestedQuantity,
                requestedPrice, false);
        try {
            pendingOrderRepository.save(pending);
        } catch (IOException e) {
            alert(position, "SELL_LEDGER_PERSISTENCE_FAILED",
                    "Broker accepted SELL " + orderId + " but the local pending-order ledger write failed. Do not submit another SELL; reconcile immediately.");
            throw new IllegalStateException("Could not persist accepted momentum SELL " + orderId, e);
        }
    }

    private PricePair stopPrices(String symbol, double rawTrigger, double rawLimit, double breakEven) {
        double tick = tickSize(symbol);
        if (tick <= 0 || rawTrigger <= 0 || rawLimit <= 0) return null;
        // Round a SELL stop trigger upward so tick rounding does not weaken the intended protection.
        double trigger = roundToTick(rawTrigger, tick, RoundingMode.CEILING);
        double limit = roundToTick(rawLimit, tick, RoundingMode.CEILING);
        if (limit >= trigger) limit = roundToTick(trigger - tick, tick, RoundingMode.FLOOR);
        if (limit < breakEven || limit <= 0 || trigger <= limit) return null;
        return new PricePair(trigger, limit);
    }

    private double netBreakEven(Position position) {
        String key = "momentum.trailing.round-trip-cost-percent." + brokerOf(position);
        String configured = environment.getProperty(key, "0.0");
        if (configured == null || configured.trim().isEmpty()) return -1;
        try {
            double percent = Double.parseDouble(configured.trim());
            if (!Double.isFinite(percent) || percent < 0 || percent > 5) return -1;
            return position.getAveragePrice() * (1.0 + percent / 100.0);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private String brokerOf(Position position) {
        return position.getBroker() != null ? position.getBroker().trim().toUpperCase(java.util.Locale.ROOT) : "KITE";
    }

    private double tickSize(String symbol) {
        Instrument instrument = Nifty500Stocks.Nifty500SymbolToInstrument.get(
                symbol == null ? "" : symbol.toUpperCase(java.util.Locale.ROOT));
        return instrument != null && instrument.getTickSize() > 0 ? instrument.getTickSize() : 0;
    }

    private double ceilToTick(String symbol, double price) {
        double tick = tickSize(symbol);
        return tick > 0 ? roundToTick(price, tick, RoundingMode.CEILING) : 0;
    }

    private double roundToTick(double price, double tick, RoundingMode mode) {
        BigDecimal steps = BigDecimal.valueOf(price).divide(BigDecimal.valueOf(tick), 0, mode);
        return steps.multiply(BigDecimal.valueOf(tick)).setScale(2, RoundingMode.HALF_UP).doubleValue();
    }

    private ExitConfig exitConfig(LocalTime now) {
        // 09:15-09:35: Configuration A; 09:36-10:00: Configuration B;
        // after 10:00: Configuration C. All times are Asia/Kolkata.
        if (!now.isBefore(LocalTime.of(9, 15)) && !now.isAfter(LocalTime.of(9, 35))) {
            return new ExitConfig(0.70, 0.50);
        }
        if (!now.isBefore(LocalTime.of(9, 36)) && !now.isAfter(LocalTime.of(10, 0))) {
            return new ExitConfig(0.45, 0.30);
        }
        return new ExitConfig(0.25, 0.20);
    }

    private static final class ExitConfig {
        final double activationPercent;
        final double initialTriggerPercent;
        ExitConfig(double activationPercent, double initialTriggerPercent) {
            this.activationPercent = activationPercent;
            this.initialTriggerPercent = initialTriggerPercent;
        }
    }

    private LocalTime parseTime(String text, LocalTime fallback) {
        try { return LocalTime.parse(text); } catch (Exception e) { return fallback; }
    }

    private boolean isExitTriggered(MomentumTrailingState state) {
        synchronized (state) {
            return state.isExitTriggered();
        }
    }

    private MomentumTrailingState getOrCreateState(Position position, String tradingDate) {
        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            return stateRepository.getOrCreate(position, tradingDate);
        }
    }

    private void alert(Position position, String code, String message) {
        long now = System.currentTimeMillis();
        String alertKey = position.compositeKey() + "::" + code;
        Long fallbackLast = alertFallbackAt.get(alertKey);
        if (fallbackLast != null && now - fallbackLast < alertRepeatMillis) {
            log.debug("[MomentumTrailing][{}] {} {}: {}", code, position.getSymbol(), position.getStrategy(), message);
            return;
        }
        alertFallbackAt.put(alertKey, now);
        try {
            MomentumTrailingState state = getOrCreateState(position, LocalDate.now(ZONE).toString());
            // Throttle by alert code above, not with one timestamp for the entire
            // position. A stale-feed warning must not suppress a distinct critical
            // MIS square-off deadline alert in the same minute.
            state.setLastAlertAt(now);
            stateRepository.save(state);
        } catch (Exception persistenceFailure) {
            // Alert delivery must still work if the trailing state store itself fails.
            log.error("[MomentumTrailing] Could not persist alert throttle for {}: {}",
                    position.getSymbol(), persistenceFailure.getMessage(), persistenceFailure);
        }
        String title = "Momentum trailing " + code + " — " + position.getSymbol();
        String details = message + " | Broker=" + brokerOf(position)
                + " | Qty=" + position.getTotalQuantity()
                + " | LTP=₹" + String.format("%.2f", LatestPriceHelper.getLatestPrice(position.getSymbol()));
        try {
            // Keep the alert visible in the trading dashboard even when Telegram
            // notifications are disabled or unavailable.
            broadcastService.broadcastLog("🚨 " + title + " | " + details);
        } catch (Exception broadcastFailure) {
            log.error("[MomentumTrailing] Dashboard alert broadcast failed for {}: {}",
                    position.getSymbol(), broadcastFailure.getMessage(), broadcastFailure);
        }
        try {
            telegram.systemAlert(title, details);
        } catch (Exception notificationFailure) {
            log.error("[MomentumTrailing] Telegram alert failed for {}: {}",
                    position.getSymbol(), notificationFailure.getMessage(), notificationFailure);
        }
        log.warn("[MomentumTrailing][{}] {}: {}", code, position.getSymbol(), message);
    }

    private static final class PricePair {
        final double trigger;
        final double limit;
        PricePair(double trigger, double limit) {
            this.trigger = trigger;
            this.limit = limit;
        }
    }
}
