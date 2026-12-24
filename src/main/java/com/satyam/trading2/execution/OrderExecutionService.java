package com.satyam.trading2.execution;

import com.satyam.trading2.broker.Broker;
import com.satyam.trading2.broker.KiteBrokerProvider;
import com.satyam.trading2.broker.ExecutionRoute;
import com.satyam.trading2.broker.model.BrokerOrderResponse;
import com.satyam.trading2.broker.model.OrderRequest;
import com.satyam.trading2.broker.model.OrderType;
import com.satyam.trading2.broker.model.ProductType;
import com.satyam.trading2.broker.model.TransactionType;
import com.satyam.trading2.datamodel.DipState;
import com.satyam.trading2.datamodel.EntryType;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.TradeSignal;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.order.SellLifecycleLockRegistry;
import com.satyam.trading2.risk.Exits;
import com.satyam.trading2.risk.RejectedSymbols;
import com.satyam.trading2.risk.RiskManager;
import com.satyam.trading2.service.DipAccumulatorService;
import com.satyam.trading2.service.KillSwitchService;
import com.satyam.trading2.service.ProductToggleService;
import com.satyam.trading2.service.SignalAnalyticsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;

import static com.satyam.trading2.datamodel.Position.PositionType.HOLDING;

/**
 * OrderExecutionService — the main execution entry point.
 *
 * Strategies call orderExecutionService.execute(signal) and remain completely
 * broker-independent. Everything after that is handled by:
 *   Filter → Router → (stickiness override) → Sanitizer → Broker → PendingOrder
 *
 * This replaces ExecutionEngine as the strategy's entry point. It absorbs:
 *  - Pre-flight gates (kill switch, trading hours, exited-today, accumulation)
 *  - Filter + routing (new)
 *  - Position-stickiness override (Decision #2: re-buying the same stock
 *    must go to the existing broker so correct averaging happens)
 *  - Order placement via Broker.placeOrder(OrderRequest)
 *  - PendingOrder creation
 *
 * The symbol+strategy lock map is shared with OrderCompletionProcessor and
 * ReconciliationService to prevent race conditions, same as ExecutionEngine did.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderExecutionService {

    private final KiteBrokerProvider kiteBrokerProvider;
    private final RiskManager riskManager;
    private final PositionManager positionManager;
    private final PendingOrderRepository pendingOrderRepository;
    private final DipAccumulatorService dipAccumulatorService;
    private final SignalAnalyticsService signalAnalyticsService;
    private final KillSwitchService killSwitchService;
    private final ProductToggleService productToggleService;
    private final com.satyam.trading2.order.BrokerOrderRouter brokerOrderRouter;
    private final com.satyam.trading2.service.DailyTradeCapacityController dailyTradeCapacityController;


    public Map<String, Object> getSymbolStrategyLocks() {
        return java.util.Collections.emptyMap();
    }

    private Object getSymbolStrategyLock(String symbol, String strategy) {
        return SellLifecycleLockRegistry.lockFor(symbol, strategy,
                kiteBrokerProvider.getDefaultRoute().name(), Position.PositionType.INTRADAY);
    }

    // ─────────────────────────────────────────────────────────────────────
    // BUY execution — the main entry point for strategies
    // ─────────────────────────────────────────────────────────────────────

    public String execute(TradeSignal signal) throws Exception {
        return execute(signal, "direct-" + System.currentTimeMillis());
    }

    /**
     * Carries the scheduled BUY cycle ID into the broker boundary so one symbol's
     * scheduler, executor, preflight, broker request and persistence events can be
     * correlated in the opening-minute log window.
     */
    public String execute(TradeSignal signal, String executionId) throws Exception {
        String symbol = signal.getSymbol();
        String strategy = signal.getStrategyName();
        long lockRequestedAt = System.currentTimeMillis();
        log.info("[BUY-EXEC-OBS] EXECUTION_ENTERED executionId={} symbol={} strategy={} entryPrice={} requestedQty={} thread={} epochMs={}",
                executionId, symbol, strategy, signal.getEntryPrice(), signal.getQuantity(),
                Thread.currentThread().getName(), lockRequestedAt);

        synchronized (getSymbolStrategyLock(symbol, strategy)) {
            long lockAcquiredAt = System.currentTimeMillis();
            log.info("[BUY-EXEC-OBS] SYMBOL_LOCK_ACQUIRED executionId={} symbol={} lockWaitMs={} thread={}",
                    executionId, symbol, lockAcquiredAt - lockRequestedAt, Thread.currentThread().getName());
            try {
                return executeBuy(signal, executionId, lockAcquiredAt);
            } finally {
                log.info("[BUY-EXEC-OBS] EXECUTION_FINISHED executionId={} symbol={} lockHeldMs={} thread={}",
                        executionId, symbol, System.currentTimeMillis() - lockAcquiredAt,
                        Thread.currentThread().getName());
            }
        }
    }

    // Suffix appended to a strategy name to isolate a forced-MIS intraday leg from
    // any existing holding stored under the same strategy key. See MIS-only mode.
    private static final String MIS_ONLY_SUFFIX = "#MIS";

    private String executeBuy(TradeSignal signal, String executionId, long executionStartEpochMs) throws IOException {
        String symbol = signal.getSymbol();
        String strategy = signal.getStrategyName();
        double entry = signal.getEntryPrice();
        int qty = calculateQty(signal);
        double actualCapital = qty * entry;

        // ===== MIS-ONLY MODE =====
        // When ON, every buy (even for an existing holding) is forced to INTRADAY,
        // and the position/pending order is tracked under a distinct strategy key so
        // it coexists with any holding row (which keeps its own CNC sell). Capital and
        // risk stay keyed under the ORIGINAL strategy (RiskManager normalizes the
        // suffix), so per-strategy budgets are preserved.
        boolean misOnly = productToggleService.isMisOnlyMode();
        String positionStrategy = misOnly ? strategy + MIS_ONLY_SUFFIX : strategy;
        ExecutionRoute route = kiteBrokerProvider.getDefaultRoute();
        String brokerName = route.name();

        long preflightStartEpochMs = System.currentTimeMillis();
        log.info("[BUY-EXEC-OBS] PREFLIGHT_STARTED executionId={} symbol={} strategy={} broker={} qty={} entryPrice={} thread={}",
                executionId, symbol, positionStrategy, brokerName, qty, entry, Thread.currentThread().getName());

        DipState state = dipAccumulatorService.get(symbol, positionStrategy);

        // ===== GATE 1: KILL SWITCH =====
        if (killSwitchService.isActive()) {
            recordBuyRejection(signal, executionId, symbol, "Kill switch active - all trading stopped", actualCapital);
            return null;
        }

        // ===== GATE 2: TRADING HOURS =====
        if (!isBuyAllowed()) {
            recordBuyRejection(signal, executionId, symbol, "Outside buy hours (9:15 AM - 3:00 PM)", actualCapital);
            return null;
        }

        // ===== GATE 3: EXITED TODAY (price-aware per Decision #1) =====
        if (Exits.isExitedToday(symbol, positionStrategy)) {
            // Re-entry allowed only when new buy price is lower than earlier buy price
            if (!Exits.isReEntryAllowed(symbol, positionStrategy, entry)) {
                recordBuyRejection(signal, executionId, symbol, "Symbol+Strategy exited today - re-entry price not lower", actualCapital);
                return null;
            }
        }

        // ===== GATE 4: ACCUMULATION CHECK =====
        // Accumulate only into a Kite-owned position. Any explicit legacy
        // non-Kite position blocks a new BUY rather than splitting inventory.
        Position existingPosition = findExistingPosition(symbol, positionStrategy, brokerName);
        if (hasExistingPositionOnAnotherBroker(symbol, positionStrategy, brokerName)) {
            recordBuyRejection(signal, executionId, symbol,
                    "Existing position belongs to another broker; refusing to split inventory", actualCapital);
            return null;
        }
        if (!isAccumulationAllowed(existingPosition, entry)) {
            recordBuyRejection(signal, executionId, symbol, "Accumulation not allowed (price condition)", actualCapital);
            return null;
        }

        // ===== STEP 1: Determine MIS or CNC =====
        // MIS-only mode forces INTRADAY regardless of any holding. Otherwise, an
        // existing HOLDING position upgrades the buy to CNC/DELIVERY.
        boolean isHolding = !misOnly
                && (existingPosition != null && existingPosition.getPositionType() == HOLDING);

        // ===== STEP 1.5: Circuit Limit Check =====
        if (!com.satyam.trading2.helpers.CircuitLimitChecker.isTargetPriceWithinCircuitLimits(symbol, entry, isHolding)) {
            recordBuyRejection(signal, executionId, symbol, "Circuit limit breach - target would hit upper circuit", actualCapital);
            return null;
        }

        // ===== STEP 1.6: Product Toggle Check =====
        if (isHolding && !productToggleService.isCncEnabled()) {
            recordBuyRejection(signal, executionId, symbol, "CNC buy orders disabled - toggle to enable", actualCapital);
            return null;
        }
        if (!isHolding && !productToggleService.isMisEnabled()) {
            recordBuyRejection(signal, executionId, symbol, "MIS buy orders disabled - toggle to enable", actualCapital);
            return null;
        }

        // ===== STEP 2: BROKER EXECUTION =====
        // Multi-broker group routing is intentionally removed. Existing non-Kite
        // positions are rejected above rather than silently split across brokers.
        Broker broker = kiteBrokerProvider.getBroker(route);
        if (broker == null) {
            recordBuyRejection(signal, executionId, symbol,
                    brokerName + " broker adapter is unavailable or not authenticated", actualCapital);
            return null;
        }

        // A previous BUY may still fill after this signal is evaluated. Block a
        // second BUY for the same broker/symbol until the first order is terminal.
        boolean pendingBuyExists = pendingOrderRepository.findOpenOrders().stream()
                .filter(java.util.Objects::nonNull)
                .anyMatch(order -> order.getSide() == com.satyam.trading2.datamodel.TradeSide.BUY
                        && symbol.equalsIgnoreCase(order.getSymbol())
                        && brokerName.equalsIgnoreCase(order.getBroker() != null ? order.getBroker() : "KITE"));
        if (pendingBuyExists) {
            recordBuyRejection(signal, executionId, symbol, "Pending BUY already exists for this broker and symbol", actualCapital);
            return null;
        }


        // ===== STEP 2.5: RISK CHECK (broker-aware — checks per-broker + global capital) =====
        RiskManager.RiskCheckResult riskCheck = riskManager.checkSignalSafety(symbol, strategy, actualCapital, entry, state, isHolding, brokerName);
        if (!riskCheck.isSafe()) {
            recordBuyRejection(signal, executionId, symbol, riskCheck.getRejectionReason(), actualCapital);
            // TERMINAL rejection: skip this symbol for the rest of the day so the
            // tick path stops re-evaluating it (avoids repeated log spam).
            if (riskCheck.isTerminal()) {
                RejectedSymbols.markRejectedToday(symbol, riskCheck.getRejectionReason());
            } else {
                System.out.println(riskCheck.getRejectionReason());
            }
            return null;
        }

        // ===== STEP 2.6: RESERVE CAPITAL (strategy level — broker-aware) =====
        if (!riskManager.reserveCapital(strategy, actualCapital, brokerName)) {
            recordBuyRejection(signal, executionId, symbol, "Insufficient " + brokerName + " broker capital - budget exceeded", actualCapital);
            System.out.println("less funds1");
            return null;
        }

        // ===== STEP 2.7: RESERVE CAPITAL (symbol level) =====
        if (!riskManager.reserveCapitalForSymbol(symbol, actualCapital)) {
            riskManager.releaseCapital(strategy, actualCapital, brokerName);
            recordBuyRejection(signal, executionId, symbol, "Symbol capital limit - exceeds 50K per symbol", actualCapital);
            System.out.println("less funds2");
            return null;
        }

        // ===== DAILY MIS BUY CAPACITY =====
        // Reserve only after all local risk/capital gates pass, immediately before
        // broker submission. CNC/holding accumulation is outside this MIS budget.
        com.satyam.trading2.service.DailyTradeCapacityController.Reservation capacityReservation = null;
        if (!isHolding) {
            capacityReservation = dailyTradeCapacityController.reserveMisBuyEntry();
            if (!capacityReservation.isAllowed()) {
                riskManager.releaseCapital(strategy, actualCapital, brokerName);
                riskManager.releaseCapitalForSymbol(symbol, actualCapital);
                signalAnalyticsService.recordSignal(signal, false,
                        "Daily MIS BUY capacity exhausted or broker order-book reconciliation unavailable", actualCapital);
                return null;
            }
        }

        com.satyam.trading2.service.DailyTradeCapacityController.Reservation finalCapacityReservation = capacityReservation;
        boolean brokerSubmissionAttempted = false;
        long preflightEndEpochMs = System.currentTimeMillis();
        log.info("[BUY-EXEC-OBS] PREFLIGHT_PASSED executionId={} symbol={} preflightDurationMs={} capital={} product={} broker={}",
                executionId, symbol, preflightEndEpochMs - preflightStartEpochMs, actualCapital,
                isHolding ? "CNC" : "MIS", brokerName);

        try {
            // ===== STEP 4: BUILD ORDER REQUEST =====
            EntryType entryType = signal.getEntryType() != null ? signal.getEntryType() : EntryType.UNKNOWN;
            OrderRequest orderRequest = OrderRequest.builder()
                    .symbol(symbol)
                    .exchange("NSE")
                    .transactionType(TransactionType.BUY)
                    .orderType(OrderType.LIMIT)
                    .quantity(qty)
                    .price(entry)
                    .productType(isHolding ? ProductType.DELIVERY : ProductType.INTRADAY)
                    .strategyId(positionStrategy)
                    .signalId(null) // TODO: add signalId to TradeSignal
                    .build();

            // ===== STEP 5: PLACE ORDER VIA BROKER =====
            brokerSubmissionAttempted = true;
            long brokerCallStartEpochMs = System.currentTimeMillis();
            log.info("[BUY-EXEC-OBS] BROKER_REQUEST_STARTED executionId={} symbol={} broker={} side=BUY product={} qty={} price={} elapsedSinceExecutionMs={} thread={}",
                    executionId, symbol, brokerName, isHolding ? "CNC" : "MIS", qty, entry,
                    brokerCallStartEpochMs - executionStartEpochMs, Thread.currentThread().getName());
            BrokerOrderResponse response = broker.placeOrder(orderRequest);
            long brokerCallEndEpochMs = System.currentTimeMillis();
            log.info("[BUY-EXEC-OBS] BROKER_RESPONSE_RECEIVED executionId={} symbol={} broker={} durationMs={} accepted={} orderId={} rejectionReason={}",
                    executionId, symbol, brokerName, brokerCallEndEpochMs - brokerCallStartEpochMs,
                    response != null && response.isAccepted(),
                    response == null ? null : response.getBrokerOrderId(),
                    response == null ? "NULL_RESPONSE" : response.getRejectionReason());

            if (response == null || !response.isAccepted() || response.getBrokerOrderId() == null) {
                riskManager.releaseCapital(strategy, actualCapital, brokerName);
                riskManager.releaseCapitalForSymbol(symbol, actualCapital);
                if (finalCapacityReservation != null && response != null && !response.isAccepted()) {
                    dailyTradeCapacityController.releaseReservation(finalCapacityReservation.getToken());
                }
                String reason = response != null ? response.getRejectionReason() : "Broker returned null response";
                // Record every Kite broker rejection so failed submissions remain visible.
                log.warn("[BUY-EXEC-OBS] BROKER_ORDER_REJECTED executionId={} strategy={} symbol={} broker={} reason={} totalSinceExecutionMs={}",
                        executionId, strategy, symbol, brokerName, reason,
                        System.currentTimeMillis() - executionStartEpochMs);
                recordBuyRejection(signal, executionId, symbol, "Order placement failed - " + reason, actualCapital);
                return null;
            }

            String brokerOrderId = response.getBrokerOrderId();
            if (finalCapacityReservation != null) dailyTradeCapacityController.bindAcceptedOrder(finalCapacityReservation.getToken(), brokerName, brokerOrderId);

            // ===== STEP 6: CREATE PENDING ORDER (broker-aware) =====
            // positionStrategy carries the #MIS suffix in MIS-only mode so the fill
            // lands on the forced-MIS position key, not the holding's. Capital stays
            // under the original strategy (RiskManager normalizes the suffix).
            PendingOrder po = pendingOrderRepository.create(
                    brokerOrderId, symbol, com.satyam.trading2.datamodel.TradeSide.BUY, positionStrategy,
                    qty, entry, isHolding, brokerName, route, null);
            po.setEntryType(entryType);
            long persistenceStartEpochMs = System.currentTimeMillis();
            pendingOrderRepository.save(po);
            log.info("[BUY-EXEC-OBS] PENDING_ORDER_PERSISTED executionId={} symbol={} broker={} orderId={} persistenceDurationMs={} totalSinceExecutionMs={}",
                    executionId, symbol, brokerName, brokerOrderId,
                    System.currentTimeMillis() - persistenceStartEpochMs,
                    System.currentTimeMillis() - executionStartEpochMs);

            // Confirm exactly what lookup key was stored, so we can compare it against
            // the order_id the broker's WS feed later reports on completion. A mismatch
            // here vs the WS order_id is what leaves completions "unmatched" (no sell).
//            System.out.println("[OrderExecution] PendingOrder stored → key=" + brokerName + "::" + brokerOrderId
//                    + " symbol=" + symbol + " side=BUY qty=" + qty);

            signalAnalyticsService.recordSignal(signal, true, null, actualCapital);

            // ===== STEP 7: CREATE/UPDATE DIP STATE =====
            if (state == null) {
                state = new DipState();
                state.setSymbol(symbol);
                state.setOwnerStrategy(positionStrategy);
                state.setLevelFilled(1);
            } else {
                state.setLevelFilled(state.getLevelFilled() + 1);
            }
            state.addBuy(actualCapital, qty);
            state.setLastPrice(entry);
            state.setLastObservedPrice(entry);
            state.setLastBuyTime(System.currentTimeMillis());
            dipAccumulatorService.save(state);
            return brokerOrderId;

        } catch (Exception e) {
            if (!brokerSubmissionAttempted && finalCapacityReservation != null) {
                dailyTradeCapacityController.releaseReservation(finalCapacityReservation.getToken());
            }
            log.error("[BUY-EXEC-OBS] EXECUTION_EXCEPTION executionId={} symbol={} broker={} totalSinceExecutionMs={} message={}",
                    executionId, symbol, brokerName, System.currentTimeMillis() - executionStartEpochMs,
                    e.getMessage(), e);
            riskManager.releaseCapital(strategy, actualCapital, brokerName);
            riskManager.releaseCapitalForSymbol(symbol, actualCapital);
            recordBuyRejection(signal, executionId, symbol, "Exception during order placement: " + e.getMessage(), actualCapital);
            throw e;
        }
    }

    private void recordBuyRejection(TradeSignal signal, String executionId, String symbol,
                                    String reason, double actualCapital) {
        log.info("[BUY-EXEC-OBS] PREFLIGHT_OR_EXECUTION_REJECTED executionId={} symbol={} reason={} capital={} thread={}",
                executionId, symbol, reason, actualCapital, Thread.currentThread().getName());
        signalAnalyticsService.recordSignal(signal, false, reason, actualCapital);
    }

    /**
     * Return only a Kite-owned open position. Legacy rows without broker
     * metadata are treated as Kite because that was the pre-router default.
     */
    private Position findExistingPosition(String symbol, String strategy, String brokerName) {
        Map<String, Position> strategyPositions = positionManager.getPositionsForSymbol(symbol);
        if (strategyPositions == null) return null;
        return strategyPositions.values().stream().filter(java.util.Objects::nonNull)
                .filter(position -> position.isOpen() && !position.isExitProcessed()
                        && strategy.equals(position.getStrategy()))
                .filter(position -> brokerName.equalsIgnoreCase(position.getBroker() == null
                        || position.getBroker().trim().isEmpty() ? "KITE" : position.getBroker()))
                .findFirst().orElse(null);
    }

    private boolean hasExistingPositionOnAnotherBroker(String symbol, String strategy, String brokerName) {
        Map<String, Position> strategyPositions = positionManager.getPositionsForSymbol(symbol);
        if (strategyPositions == null) return false;
        return strategyPositions.values().stream().filter(java.util.Objects::nonNull)
                .anyMatch(position -> position.isOpen() && !position.isExitProcessed()
                        && strategy.equals(position.getStrategy())
                        && !brokerName.equalsIgnoreCase(position.getBroker() == null
                                || position.getBroker().trim().isEmpty() ? "KITE" : position.getBroker()));
    }

    // ─────────────────────────────────────────────────────────────────────
    // SELL execution (for schedulers / manual exits)
    // ─────────────────────────────────────────────────────────────────────

    public void executeSell(TradeSignal signal, Position position) throws IOException {
        if (signal == null || position == null) {
            log.warn("🛑 [executeSell] Refusing SELL with null signal/position");
            return;
        }

        String symbol = position.getSymbol();
        String strategy = position.getStrategy() != null
                ? position.getStrategy() : signal.getStrategyName();

        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            if (killSwitchService.isActive()) {
                log.info("🛑 [KILL SWITCH] Sell rejected for {}", symbol);
                return;
            }
            if (isOutsideTradingHours()) return;

            int qty = position.getTotalQuantity();
            if (!position.isOpen() || qty <= 0 || position.isExitProcessed()) {
                log.info("Position not valid for sell: {}", symbol);
                return;
            }
            if (position.getPositionType() == HOLDING && position.getSecondaryTargetOrderId() != null) {
                log.error("🛑 [executeSell] Blocking exit for {} while legacy secondary SELL {} is unresolved",
                        symbol, position.getSecondaryTargetOrderId());
                return;
            }

            String oldTargetId = position.getTargetOrderId();
            if (oldTargetId != null
                    && !brokerOrderRouter.cancelAndConfirmSell(position, oldTargetId, 2500L)) {
                log.error("🛑 [executeSell] Existing SELL {} for {} is not confirmed terminal with zero fills",
                        oldTargetId, symbol);
                return;
            }

            if (oldTargetId != null) {
                position.setTargetOrderId(null);
                position.setTargetPlaced(false);
            }

            String brokerOrderId = brokerOrderRouter.placeLimitSell(
                    position, symbol, signal.getEntryPrice(), qty,
                    position.getPositionType() == HOLDING, strategy);
            if (brokerOrderId == null) {
                log.error("❌ [executeSell] Order placement FAILED for {}", symbol);
                return;
            }

            PendingOrder po = brokerOrderRouter.createSellPending(
                    position, brokerOrderId, symbol, strategy, qty,
                    signal.getEntryPrice(), position.getPositionType() == HOLDING);
            try {
                pendingOrderRepository.save(po);
            } catch (IOException e) {
                position.setTargetOrderId(brokerOrderId);
                position.setTargetPlaced(true);
                positionManager.updatePosition(position);
                log.error("🚨 SELL {} was accepted but its pending record could not be saved; reconcile immediately",
                        brokerOrderId, e);
                throw e;
            }

            position.setTargetOrderId(brokerOrderId);
            position.setTargetPlaced(true);
            positionManager.updatePosition(position);

            // Do not set exitProcessed until the broker fill has been accounted for.
            Exits.markAsExitedToday(symbol, strategy, position.getAveragePrice());
            dipAccumulatorService.remove(symbol, strategy);
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // Helpers
    // ─────────────────────────────────────────────────────────────────────

    private boolean isOutsideTradingHours() {
        LocalTime now = LocalTime.now();
        return now.isBefore(LocalTime.of(9, 15)) || now.isAfter(LocalTime.of(15, 10));
    }

    private boolean isBuyAllowed() {
        // No buy orders before 9:14:59 — placing them earlier (e.g. from 9:10)
        // just gets them rejected by the broker since the market opens at 9:15.
        LocalTime now = LocalTime.now(java.time.ZoneId.of("Asia/Kolkata"));
        return !now.isBefore(LocalTime.of(9, 14, 59)) && now.isBefore(LocalTime.of(15, 0));
    }

    private static int calculateQty(TradeSignal signal) {
        if (signal.getQuantity() > 0) return signal.getQuantity();
        LocalTime now = LocalTime.now();
        if (now.isBefore(LocalTime.of(9, 16))) {
            return Math.max(1, (int) (50000 / signal.getEntryPrice()));
        }
        return Math.max(1, (int) (25000 / signal.getEntryPrice()));
    }

    private boolean isAccumulationAllowed(Position existingPosition, double newPrice) {
        if (existingPosition == null || !existingPosition.isOpen()) {
            return true;
        }
        double previousEntry = existingPosition.getAveragePrice();
        if (existingPosition.getPositionType() == HOLDING) {
            return true;
        }
        return newPrice < previousEntry && newPrice <= previousEntry * 0.99;
    }
}
