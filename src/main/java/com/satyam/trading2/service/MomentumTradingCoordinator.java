package com.satyam.trading2.service;

import com.satyam.trading2.datamodel.EntryType;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.StockChange;
import com.satyam.trading2.datamodel.TradeSide;
import com.satyam.trading2.datamodel.TradeSignal;
import com.satyam.trading2.execution.OrderExecutionService;
import com.satyam.trading2.infrastructure.messaging.BroadcastService;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.domain.service.PositionManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;

import static com.satyam.trading2.datamodel.TradeSignal.SignalType.BUY;

@Slf4j
@Service
public class MomentumTradingCoordinator {
    public static final String STRATEGY = "Dip-Accumulator-Momentum";
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");

    @org.springframework.beans.factory.annotation.Value("${momentum.trailing.entry-cutoff:14:55}")
    private String momentumEntryCutoff;

    @org.springframework.beans.factory.annotation.Value("${momentum.trailing.live-enabled:true}")
    private boolean momentumTrailingLiveEnabled;

    @org.springframework.beans.factory.annotation.Value("${momentum.trailing.enabled:true}")
    private boolean momentumTrailingEnabled;

    @org.springframework.beans.factory.annotation.Value("${momentum.cohorts.enabled:true}")
    private boolean cohortEntriesEnabled;

    @org.springframework.beans.factory.annotation.Value("${momentum.cohorts.max-per-cohort-per-day:10}")
    private int maxEntriesPerCohortPerDay;

    private final StockSelectionService selection;
    private final MomentumTradingStateService state;
    private final OrderExecutionService execution;
    private final PendingOrderRepository orders;
    private final PositionManager positions;
    private final BroadcastService broadcasts;
    private final ExecutorService momentumOrderExecutor;

    /**
     * Serializes only the short preflight/reservation phase. It is never held
     * while waiting for a broker API response.
     */
    private final Object batchLock = new Object();

    public MomentumTradingCoordinator(StockSelectionService selection,
            MomentumTradingStateService state,
            OrderExecutionService execution,
            PendingOrderRepository orders,
            PositionManager positions,
            BroadcastService broadcasts,
            @Qualifier("momentumOrderExecutor") ExecutorService momentumOrderExecutor) {
        this.selection = selection;
        this.state = state;
        this.execution = execution;
        this.orders = orders;
        this.positions = positions;
        this.broadcasts = broadcasts;
        this.momentumOrderExecutor = momentumOrderExecutor;
    }

    public Map<String, Object> executeScheduled(String slot, String executionIntervalId, double budget) {
        return executeScheduled(slot, executionIntervalId, budget,
                System.currentTimeMillis(), System.currentTimeMillis());
    }

    public Map<String, Object> executeScheduled(String slot, String executionIntervalId, double budget,
            long schedulerTriggerEpochMs, long schedulerAsyncStartEpochMs) {
        long cycleStartEpochMs = System.currentTimeMillis();
        log.info("[BUY-OBS] CYCLE_ENTERED executionId={} slot={} triggerToCoordinatorMs={} asyncToCoordinatorMs={} thread={}",
                executionIntervalId, slot, cycleStartEpochMs - schedulerTriggerEpochMs,
                cycleStartEpochMs - schedulerAsyncStartEpochMs, Thread.currentThread().getName());
        synchronized (batchLock) {
            LocalTime at = LocalTime.parse(slot);
            LocalTime now = LocalTime.now(ZONE);
            if (now.isAfter(at.plusSeconds(45))) {
                log.info("[BUY-OBS] CYCLE_SKIPPED executionId={} reason=SKIPPED_LATE now={} slot={}",
                        executionIntervalId, now, slot);
                return result("SKIPPED_LATE", 0, 0);
            }
            if (!state.markScheduleExecuted(executionIntervalId)) {
                log.info("[BUY-OBS] CYCLE_SKIPPED executionId={} reason=ALREADY_EXECUTED", executionIntervalId);
                return result("ALREADY_EXECUTED", 0, 0);
            }
        }

        long selectionStartEpochMs = System.currentTimeMillis();
        log.info("[BUY-OBS] SELECTION_STARTED executionId={} previousCloseCount={} livePriceCount={}",
                executionIntervalId, selection.getPreviousCloseCount(), StockSelectionService.getLivePriceCount());
        selection.updateSelection();
        long selectionEndEpochMs = System.currentTimeMillis();
        List<Candidate> candidates = currentCandidates();
        log.info("[BUY-OBS] SELECTION_COMPLETED executionId={} durationMs={} candidates={} gainers={} losers={} previousCloseCount={} livePriceCount={} lastRefreshEpochMs={}",
                executionIntervalId, selectionEndEpochMs - selectionStartEpochMs, candidates.size(),
                selection.getCurrentGainers().size(), selection.getCurrentLosers().size(),
                selection.getPreviousCloseCount(), StockSelectionService.getLivePriceCount(),
                selection.getLastSelectionRefreshEpochMs());
        return executeBatch(candidates, budget, false, executionIntervalId);
    }

    public Map<String, Object> executeNewCandidates() {
        selection.updateSelection();
        Set<String> whitelist = state.isWhitelistEnabled() ? state.getWhitelist() : Collections.emptySet();
        List<Candidate> list = currentCandidates().stream()
                .filter(c -> whitelist.contains(c.symbol) || !state.hasSeenCandidate(c.symbol))
                .collect(Collectors.toList());
        return executeBatch(list, budgetForNow(), true);
    }

    public Map<String, Object> executeCurrentSelection() {
        selection.updateSelection();
        return executeBatch(currentCandidates(), budgetForNow(), true);
    }

    /**
     * Preflight is deliberately sequential and short: it snapshots pending BUYs,
     * checks current positions/prices and reserves each symbol before any worker
     * can submit an order. Independent symbols then build context and submit BUYs
     * concurrently on the dedicated bounded executor.
     */
    private Map<String, Object> executeBatch(List<Candidate> candidates,
            double budget, boolean markSeen) {
        return executeBatch(candidates, budget, markSeen, "manual-" + System.currentTimeMillis());
    }

    private Map<String, Object> executeBatch(List<Candidate> candidates,
            double budget, boolean markSeen, String executionId) {
        long preflightStartEpochMs = System.currentTimeMillis();

        List<ExecutionTask> tasks = new ArrayList<>();
        Set<String> considered = new LinkedHashSet<>();
        Set<String> openingGapFiltered = new HashSet<>();
        Map<String, Integer> preflightSkipReasons = new LinkedHashMap<>();
        int skipped = 0;

        synchronized (batchLock) {
            LocalTime now = LocalTime.now(ZONE);
            DayOfWeek day = LocalDate.now(ZONE).getDayOfWeek();
            if (day == DayOfWeek.SATURDAY || day == DayOfWeek.SUNDAY
                    || now.isBefore(LocalTime.of(9, 15))
                    || !now.isBefore((momentumTrailingLiveEnabled && momentumTrailingEnabled) ? parseMomentumEntryCutoff() : LocalTime.of(15, 0))) {
                return result("OUTSIDE_BUY_WINDOW", 0, 0);
            }

            // One repository scan per batch rather than one scan per candidate.
            Set<String> pendingBuySymbols = new HashSet<>();
            List<com.satyam.trading2.datamodel.PendingOrder> openOrders =
                    orders.findOpenOrders();
            if (openOrders != null) {
                for (com.satyam.trading2.datamodel.PendingOrder order : openOrders) {
                    if (order != null && order.getSide() == TradeSide.BUY
                            && order.getSymbol() != null) {
                        pendingBuySymbols.add(order.getSymbol().toUpperCase(Locale.ROOT));
                    }
                }
            }

            Set<String> blacklist = state.getBlacklist();
            Set<String> reserved = state.getReserved();
            Set<String> selectedToday = state.getSelectedToday();

            for (Candidate candidate : candidates) {
                if (candidate == null || candidate.symbol == null) {
                    preflightSkipReasons.merge("INVALID_CANDIDATE", 1, Integer::sum);
                    skipped++;
                    continue;
                }

                String symbol = candidate.symbol.trim().toUpperCase(Locale.ROOT);
                if (!considered.add(symbol)) {
                    preflightSkipReasons.merge("DUPLICATE_CANDIDATE", 1, Integer::sum);
                    skipped++;
                    continue;
                }

                if (blacklist.contains(symbol) || reserved.contains(symbol)
                        || selectedToday.contains(symbol)) {
                    preflightSkipReasons.merge("BLACKLIST_RESERVED_OR_SELECTED", 1, Integer::sum);
                    skipped++;
                    continue;
                }
                if (hasOpenPosition(symbol)) {
                    state.markSelectedToday(symbol);
                    preflightSkipReasons.merge("OPEN_POSITION", 1, Integer::sum);
                    skipped++;
                    continue;
                }
                if (pendingBuySymbols.contains(symbol)) {
                    state.markSelectedToday(symbol);
                    preflightSkipReasons.merge("PENDING_BUY", 1, Integer::sum);
                    skipped++;
                    continue;
                }

                double ltp = selection.getLatestPrice(symbol);
                if (!Double.isFinite(ltp) || ltp <= 0) {
                    preflightSkipReasons.merge("INVALID_LTP", 1, Integer::sum);
                    skipped++;
                    continue;
                }

//                // During the opening window, skip stocks in the observed loss zone.
//                // Keep them eligible for later batches after 09:17.
//                if (!now.isBefore(LocalTime.of(9, 15))
//                        && now.isBefore(LocalTime.of(9, 20))) {
//                    double previousClose = selection.getPreviousClose(symbol);
//                    if (Double.isFinite(previousClose) && previousClose > 0.0) {
//                        double changePercent = ((ltp - previousClose) / previousClose) * 100.0;
//                        if (Double.isFinite(changePercent)
//                                && changePercent >= 0.50 && changePercent < 1.50) {
//                            openingGapFiltered.add(symbol);
//                            preflightSkipReasons.merge("OPENING_GAP_LOSS_ZONE", 1, Integer::sum);
//                            skipped++;
//                            log.info("[Momentum] Skipping {} during opening filter: ltp={} previousClose={} changePercent={} window=09:15-09:17",
//                                    symbol, ltp, previousClose, changePercent);
//                            continue;
//                        }
//                    }
//                }

                int quantity = (int) Math.floor(budget / ltp);
                if (quantity <= 0) {
                    preflightSkipReasons.merge("ZERO_QUANTITY", 1, Integer::sum);
                    skipped++;
                    continue;
                }

                // This is the final atomic guard against another batch/thread
                // reserving the same symbol after the snapshots above.
                boolean reservedForCohort = candidate.cohortId != null
                        ? state.tryReserveCohortSymbol(symbol, candidate.cohortId, maxEntriesPerCohortPerDay)
                        : state.tryReserveSymbol(symbol);
                if (!reservedForCohort) {
                    preflightSkipReasons.merge("RESERVATION_CONFLICT", 1, Integer::sum);
                    skipped++;
                    continue;
                }

                tasks.add(new ExecutionTask(candidate, symbol, ltp, quantity));
            }

            if (markSeen) {
                considered.removeAll(openingGapFiltered);
                state.markCandidatesSeen(considered);
            }
        }

        long preflightEndEpochMs = System.currentTimeMillis();
        log.info("[BUY-OBS] PREFLIGHT_COMPLETED executionId={} durationMs={} candidates={} considered={} tasksReserved={} skipped={} skipReasons={} thread={}",
                executionId, preflightEndEpochMs - preflightStartEpochMs, candidates.size(),
                considered.size(), tasks.size(), skipped, preflightSkipReasons, Thread.currentThread().getName());

        List<CompletableFuture<ExecutionResult>> futures = new ArrayList<>(tasks.size());
        for (ExecutionTask task : tasks) {
            try {
                long taskSubmittedEpochMs = System.currentTimeMillis();
                log.info("[BUY-OBS] BUY_TASK_SUBMITTED executionId={} symbol={} qty={} ltp={} executor={}",
                        executionId, task.symbol, task.quantity, task.ltp, "momentumOrderExecutor");
                futures.add(CompletableFuture.supplyAsync(
                        () -> executeCandidate(task, executionId, taskSubmittedEpochMs), momentumOrderExecutor));
            } catch (RuntimeException submissionFailure) {
                // The task did not enter the executor, so no broker request was
                // attempted and this reservation is safe to release.
                state.releaseReservationAfterNoOrder(task.symbol);
                skipped++;
                log.error("[Momentum] Could not schedule BUY for {}; reservation released",
                        task.symbol, submissionFailure);
            }
        }

        int submitted = 0;
        for (CompletableFuture<ExecutionResult> future : futures) {
            try {
                ExecutionResult executionResult = future.join();
                if (executionResult.submitted) {
                    submitted++;
                } else {
                    skipped++;
                }
            } catch (CompletionException unexpectedFailure) {
                // An unexpected worker failure may have happened after a broker
                // request began. Keep the reservation; reconciliation must decide.
                skipped++;
                log.error("[Momentum] Worker failed with uncertain submission outcome; "
                        + "reservation retained", unexpectedFailure.getCause());
            }
        }

        long cycleEndEpochMs = System.currentTimeMillis();
        log.info("[BUY-OBS] CYCLE_COMPLETED executionId={} submitted={} skipped={} taskCount={} totalCycleMs={} thread={}",
                executionId, submitted, skipped, tasks.size(), cycleEndEpochMs - preflightStartEpochMs,
                Thread.currentThread().getName());
        return result("COMPLETED", submitted, skipped);
    }

    private ExecutionResult executeCandidate(ExecutionTask task, String executionId, long taskSubmittedEpochMs) {
        long workerStartEpochMs = System.currentTimeMillis();
        log.info("[BUY-OBS] BUY_WORKER_STARTED executionId={} symbol={} queueDelayMs={} thread={}",
                executionId, task.symbol, workerStartEpochMs - taskSubmittedEpochMs,
                Thread.currentThread().getName());
        String strategyName = task.candidate.cohortId == null ? STRATEGY : STRATEGY + "-" + task.candidate.cohortId;
        TradeSignal signal = new TradeSignal(BUY, task.symbol, task.ltp, 0.0,
                task.ltp * 1.01, task.quantity, task.candidate.reason, strategyName);
        signal.setEntryType(task.candidate.entryType);

        try {
            long executionStartEpochMs = System.currentTimeMillis();
            log.info("[BUY-OBS] ORDER_EXECUTION_ENTERED executionId={} symbol={} workerToExecutionMs={}",
                    executionId, task.symbol, executionStartEpochMs - workerStartEpochMs);
            String orderId = execution.execute(signal, executionId);
            long executionEndEpochMs = System.currentTimeMillis();
            if (orderId == null) {
                log.info("[BUY-OBS] ORDER_EXECUTION_RETURNED executionId={} symbol={} accepted=false durationMs={}",
                        executionId, task.symbol, executionEndEpochMs - executionStartEpochMs);
                state.releaseReservationAfterNoOrder(task.symbol);
                return ExecutionResult.SKIPPED;
            }
            log.info("[BUY-OBS] ORDER_EXECUTION_RETURNED executionId={} symbol={} accepted=true orderId={} durationMs={}",
                    executionId, task.symbol, orderId, executionEndEpochMs - executionStartEpochMs);

            // The broker accepted the BUY request. Blacklist immediately so the symbol
            // is excluded from later batches while the order remains reserved
            // until a broker-confirmed terminal state is reconciled.
            state.markBuyAccepted(task.symbol);

            log.info("[Momentum] BUY submitted {} qty={} LTP={} orderId={} thread={}",
                    task.symbol, task.quantity, task.ltp, orderId,
                    Thread.currentThread().getName());
            return ExecutionResult.SUBMITTED;
        } catch (Exception brokerFailure) {
            // The broker may have accepted the request before the client timed
            // out. Do not release this reservation until order reconciliation.
            log.error("[Momentum] BUY execution failed for {}; reservation retained",
                    task.symbol, brokerFailure);
            return ExecutionResult.SKIPPED;
        }
    }

    private LocalTime parseMomentumEntryCutoff() {
        try {
            return LocalTime.parse(momentumEntryCutoff);
        } catch (Exception e) {
            log.error("Invalid momentum.trailing.entry-cutoff '{}'; falling back to 14:55", momentumEntryCutoff);
            return LocalTime.of(14, 55);
        }
    }

    private boolean hasOpenPosition(String symbol) {
        Map<String, Position> found = positions.getPositionsForSymbol(symbol);
        return found != null && found.values().stream()
                .filter(Objects::nonNull)
                .anyMatch(Position::isOpen);
    }

    private List<Candidate> currentCandidates() {
        Map<String, Candidate> map = new LinkedHashMap<>();
        // Manual whitelist entries have first priority and remain eligible even
        // when both market-category toggles are OFF.
        if (state.isWhitelistEnabled()) {
            for (String symbol : state.getWhitelist()) {
                if (!state.isBlacklisted(symbol) && !state.isReserved(symbol)
                        && !state.isSelectedToday(symbol)) {
                    map.put(symbol, new Candidate(symbol, EntryType.TOP_GAINER,
                            "Priority whitelist entry"));
                }
            }
        }
        if (cohortEntriesEnabled) {
            for (Candidate candidate : cohortCandidates()) {
                map.putIfAbsent(candidate.symbol, candidate);
            }
        }
        if (state.isGainersEnabled()) {
            for (StockChange stock : selection.getCurrentGainers()) {
                map.putIfAbsent(stock.getSymbol(), new Candidate(stock.getSymbol(),
                        EntryType.TOP_GAINER, "Scheduled top gainer entry"));
            }
        }
        if (state.isLosersEnabled()) {
            for (StockChange stock : selection.getCurrentLosers()) {
                map.putIfAbsent(stock.getSymbol(), new Candidate(stock.getSymbol(),
                        EntryType.TOP_LOSER, "Scheduled top loser entry"));
            }
        }
        return new ArrayList<>(map.values());
    }

    /**
     * Scan the entire configured Nifty 500 universe, independent of the legacy
     * gainers/losers threshold. Cohort boundaries reproduce the December sample.
     */
    private List<Candidate> cohortCandidates() {
        List<Candidate> result = new ArrayList<>();
        List<CohortMatch> c1 = new ArrayList<>(), c2 = new ArrayList<>(), c3 = new ArrayList<>();
        for (String symbol : com.satyam.trading2.datamodel.Nifty500Stocks.tradingSymbols) {
            if (state.isBlacklisted(symbol) || state.isReserved(symbol) || state.isSelectedToday(symbol)
                    || hasOpenPosition(symbol)) continue;
            double previousClose = selection.getPreviousClose(symbol);
            double open = selection.getOpenPrice(symbol);
            double ltp = selection.getLatestPrice(symbol);
            if (!validPrice(previousClose) || !validPrice(open) || !validPrice(ltp)) continue;
            double openingGap = (open / previousClose - 1.0) * 100.0;
            double entryVsOpen = (ltp / open - 1.0) * 100.0;
            if (openingGap >= 0.0 && openingGap < 0.5 && entryVsOpen >= -2.0 && entryVsOpen < -1.0) {
                c1.add(new CohortMatch(symbol, Math.abs(entryVsOpen + 1.5)));
            } else if (openingGap >= -0.5 && openingGap < 0.0 && entryVsOpen >= -1.0 && entryVsOpen < -0.5) {
                c2.add(new CohortMatch(symbol, Math.abs(entryVsOpen + 0.75)));
            } else if (openingGap >= 0.0 && openingGap < 0.5 && entryVsOpen > 2.0) {
                c3.add(new CohortMatch(symbol, Math.abs(entryVsOpen - 2.5)));
            }
        }
        appendTopCohort(result, c1, "DEC_LONG_C1", "December cohort 1: open gap 0..+0.5%, entry 1..2% below open");
        appendTopCohort(result, c2, "DEC_LONG_C2", "December cohort 2: open gap -0.5..0%, entry 0.5..1% below open");
        appendTopCohort(result, c3, "DEC_LONG_C3", "December cohort 3: open gap 0..+0.5%, entry above +2% from open");
        return result;
    }

    private void appendTopCohort(List<Candidate> target, List<CohortMatch> matches, String cohortId, String reason) {
        int remaining = Math.max(0, maxEntriesPerCohortPerDay - state.getCohortSelectedCount(cohortId));
        matches.sort(Comparator.comparingDouble(m -> m.distanceFromBucketCenter));
        for (CohortMatch match : matches) {
            if (remaining-- <= 0) break;
            target.add(new Candidate(match.symbol, EntryType.TOP_GAINER, reason, cohortId));
        }
    }

    private boolean validPrice(double value) { return Double.isFinite(value) && value > 0.0; }

    private double budgetForNow() {
        LocalTime now = LocalTime.now(ZONE);
        if (now.isBefore(LocalTime.of(9, 35))) return 50000;
        return 25000;
    }

    public void addBlacklist(String symbol) {
        state.addBlacklist(symbol);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void addWhitelist(String symbol) {
        state.addWhitelist(symbol);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void removeWhitelist(String symbol) {
        state.removeWhitelist(symbol);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void removeBlacklist(String symbol) {
        if (hasOpenPosition(symbol)) {
            throw new IllegalStateException("Cannot remove " + symbol + " from blacklist while an open position exists");
        }
        state.removeBlacklist(symbol);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void setMomentumTopCount(int value) {
        state.setMomentumTopCount(value);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void setMomentumThresholdPercent(double value) {
        state.setMomentumThresholdPercent(value);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void setGainersEnabled(boolean enabled) {
        state.setGainersEnabled(enabled);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void setLosersEnabled(boolean enabled) {
        state.setLosersEnabled(enabled);
        selection.updateSelection();
        broadcastSnapshot();
    }

    public void setWhitelistEnabled(boolean enabled) {
        state.setWhitelistEnabled(enabled);
        selection.updateSelection();
        broadcastSnapshot();
    }

    @Scheduled(fixedDelay = 30000)
    public void broadcastSelectionSnapshot() {
        broadcastSnapshot();
    }

    public Map<String, Object> getDashboardSnapshot() {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("type", "MOMENTUM_STATE");
        snapshot.put("tradingDate", state.getTradingDate());
        snapshot.put("gainersEnabled", state.isGainersEnabled());
        snapshot.put("losersEnabled", state.isLosersEnabled());
        snapshot.put("whitelistEnabled", state.isWhitelistEnabled());
        snapshot.put("momentumThresholdPercent", state.getMomentumThresholdPercent());
        snapshot.put("momentumTopCount", state.getMomentumTopCount());
        snapshot.put("gainers", mapStocks(withWhitelistFirst(selection.getCurrentGainers())));
        snapshot.put("losers", mapStocks(selection.getCurrentLosers()));
        snapshot.put("previousCloseCount", selection.getPreviousCloseCount());
        snapshot.put("livePriceCount", StockSelectionService.getLivePriceCount());
        snapshot.put("openPriceCount", selection.getOpenPriceCount());
        snapshot.put("cohortEntriesEnabled", cohortEntriesEnabled);
        snapshot.put("maxEntriesPerCohortPerDay", maxEntriesPerCohortPerDay);
        snapshot.put("cohortDailyCounts", Map.of(
                "DEC_LONG_C1", state.getCohortSelectedCount("DEC_LONG_C1"),
                "DEC_LONG_C2", state.getCohortSelectedCount("DEC_LONG_C2"),
                "DEC_LONG_C3", state.getCohortSelectedCount("DEC_LONG_C3")));
        snapshot.put("cohortSelectedSymbols", state.getCohortSelectedSymbols());
        snapshot.put("lastSelectionRefreshEpochMs", selection.getLastSelectionRefreshEpochMs());
        snapshot.put("blacklist", state.getBlacklist());
        snapshot.put("whitelist", state.getWhitelist());
        snapshot.put("reserved", state.getReserved());
        snapshot.put("selectedToday", state.getSelectedToday());
        snapshot.put("executedSchedules", state.getExecutedSchedules());
        return snapshot;
    }

    private List<StockChange> withWhitelistFirst(List<StockChange> gainers) {
        if (!state.isWhitelistEnabled()) return gainers;
        Map<String, StockChange> ordered = new LinkedHashMap<>();
        Map<String, StockChange> existing = new HashMap<>();
        for (StockChange stock : gainers) existing.put(stock.getSymbol(), stock);
        for (String symbol : state.getWhitelist()) {
            // Keep a whitelisted symbol visible at the top while its BUY is
            // merely reserved/pending; it leaves the whitelist only after broker
            // acceptance blacklists it (or the user removes it manually).
            if (state.isBlacklisted(symbol)) continue;
            StockChange stock = existing.get(symbol);
            ordered.put(symbol, stock != null ? stock : new StockChange(symbol, 0.0));
        }
        for (StockChange stock : gainers) ordered.putIfAbsent(stock.getSymbol(), stock);
        return new ArrayList<>(ordered.values());
    }

    private List<Map<String, Object>> mapStocks(List<StockChange> stocks) {
        List<Map<String, Object>> rows = new ArrayList<>(stocks.size());
        Set<String> whitelist = state.getWhitelist();
        for (StockChange stock : stocks) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("symbol", stock.getSymbol());
            row.put("changePercent", stock.getChange());
            row.put("ltp", selection.getLatestPrice(stock.getSymbol()));
            row.put("traded", state.isBlacklisted(stock.getSymbol()));
            row.put("pending", state.isReserved(stock.getSymbol()));
            row.put("selectedToday", state.isSelectedToday(stock.getSymbol()));
            row.put("whitelisted", whitelist.contains(stock.getSymbol()));
            rows.add(row);
        }
        return rows;
    }

    private void broadcastSnapshot() {
        try {
            broadcasts.broadcastMomentumState(getDashboardSnapshot());
        } catch (Exception e) {
            log.warn("[Momentum] Dashboard broadcast failed: {}", e.getMessage());
        }
    }

    private Map<String, Object> result(String status, int submitted, int skipped) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", status);
        result.put("submitted", submitted);
        result.put("skipped", skipped);
        result.put("timestamp", System.currentTimeMillis());
        return result;
    }

    private static class Candidate {
        final String symbol;
        final EntryType entryType;
        final String reason;
        final String cohortId;

        Candidate(String symbol, EntryType entryType, String reason) { this(symbol, entryType, reason, null); }
        Candidate(String symbol, EntryType entryType, String reason, String cohortId) {
            this.symbol = symbol;
            this.entryType = entryType;
            this.reason = reason;
            this.cohortId = cohortId;
        }
    }

    private static class CohortMatch {
        final String symbol;
        final double distanceFromBucketCenter;
        CohortMatch(String symbol, double distanceFromBucketCenter) {
            this.symbol = symbol;
            this.distanceFromBucketCenter = distanceFromBucketCenter;
        }
    }

    private static class ExecutionTask {
        final Candidate candidate;
        final String symbol;
        final double ltp;
        final int quantity;

        ExecutionTask(Candidate candidate, String symbol, double ltp, int quantity) {
            this.candidate = candidate;
            this.symbol = symbol;
            this.ltp = ltp;
            this.quantity = quantity;
        }
    }

    private static class ExecutionResult {
        static final ExecutionResult SUBMITTED = new ExecutionResult(true);
        static final ExecutionResult SKIPPED = new ExecutionResult(false);
        final boolean submitted;

        private ExecutionResult(boolean submitted) {
            this.submitted = submitted;
        }
    }
}
