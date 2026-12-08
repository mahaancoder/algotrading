package com.satyam.trading2.websocket;

import com.satyam.trading2.application.dto.PositionDto;
import com.satyam.trading2.datamodel.*;
import com.satyam.trading2.helpers.LatestPriceHelper;
import com.satyam.trading2.infrastructure.messaging.BroadcastService;
import com.satyam.trading2.service.*;
import com.satyam.trading2.strategy.StrategyEngine;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.scheduling.annotation.Scheduled;
import com.zerodhatech.ticker.KiteTicker;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;

import static com.satyam.trading2.datamodel.Nifty500Stocks.getInstrumentFromToken;
import static com.satyam.trading2.datamodel.Position.PositionType.HOLDING;
import static com.satyam.trading2.helpers.LatestPriceHelper.getLatestPrice;
import static com.satyam.trading2.risk.Exits.isExitedToday;
import static com.satyam.trading2.risk.Exits.isSymbolExitedToday;
import static com.satyam.trading2.risk.RejectedSymbols.isRejectedToday;

@Slf4j
@Service
@RequiredArgsConstructor
public class WebSocketService {

    private final CandleAggregator candleAggregator;
    private final MarketContextBuilder marketContextBuilder;
    private final StrategyEngine strategyEngine;
    private final ExecutionEngine executionEngine;
    private final com.satyam.trading2.execution.OrderExecutionService orderExecutionService;
    private final BroadcastService broadcastService;
    private final TradeMetricsCollector tradeMetricsCollector;
    private final com.satyam.trading2.domain.service.PositionManager positionManager;
    private final KillSwitchService killSwitchService;
    private final com.satyam.trading2.service.MomentumTrailingExitService momentumTrailingExitService;

    // Per-symbol throttle for strategy evaluation. Price updates, candle
    // aggregation and ATR checks still run on every tick; only the heavier
    // context-build + strategy-evaluate + execute path is gated by this window.
    private final Map<String, Long> lastStrategyEvalMs = new ConcurrentHashMap<>();
    private static final long STRATEGY_EVAL_INTERVAL_MS = 250;
    private volatile KiteTicker activeTicker;
    private final Set<Long> fullModeTokens = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> lastExchangeTickTimestamp = new ConcurrentHashMap<>();
    private final Set<String> missingFullTickTimestampWarnings = ConcurrentHashMap.newKeySet();
    private final ThreadPoolExecutor nonProtectiveTickExecutor = new ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(5000),
            runnable -> {
                Thread thread = new Thread(runnable, "kite-non-protective-ticks");
                thread.setDaemon(true);
                return thread;
            }, (runnable, executor) -> {
                if (executor.isShutdown()) {
                    throw new java.util.concurrent.RejectedExecutionException("Kite tick worker is shutting down");
                }
                try {
                    // Block the producer until queue capacity is available. Unlike
                    // CallerRunsPolicy this preserves FIFO processing order under load.
                    executor.getQueue().put(runnable);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new java.util.concurrent.RejectedExecutionException(
                            "Interrupted while applying Kite tick backpressure", e);
                }
            });
    private volatile long lastTickQueueWarningAt;


    public void startTicker(String apiKey, String accessToken) {

        KiteTicker ticker = new KiteTicker(accessToken, apiKey);

        ticker.setOnConnectedListener(() -> {
            fullModeTokens.clear();
            lastExchangeTickTimestamp.clear();
            missingFullTickTimestampWarnings.clear();
            System.out.println("✅ WebSocket Connected!");

            ArrayList<Long> tokens =
                    new ArrayList<>(Nifty500Stocks.Nifty500tokenToInstrument.keySet());

            System.out.println("📡 Subscribing to " + tokens.size() + " instruments...");
            ticker.subscribe(tokens);
            ticker.setMode(tokens, KiteTicker.modeQuote);
            activeTicker = ticker;
            refreshTrailingTickModes();
            System.out.println("✅ Subscribed to " + tokens.size() + " instruments");
        });

        ticker.setOnTickerArrivalListener(ticks -> {
            if (ticks == null || ticks.isEmpty()) return;
            final long batchArrivalNanos = System.nanoTime();
            Set<Object> outOfOrderTicks = Collections.newSetFromMap(new IdentityHashMap<>());

            // Highest priority: process every delivered tick for open positions
            // before any candle, dashboard, ATR or strategy work.
            for (var tick : ticks) {
                Instrument instrument = getInstrumentFromToken(tick.getInstrumentToken());
                if (instrument == null || instrument.getTradingSymbol() == null) continue;
                String symbol = instrument.getTradingSymbol();
                double price = tick.getLastTradedPrice();
                if (!Double.isFinite(price) || price <= 0) continue;

                long sourceTimestampMillis = System.currentTimeMillis();
                java.util.Date exchangeTimestamp = tick.getTickTimestamp();
                if (fullModeTokens.contains(tick.getInstrumentToken()) && exchangeTimestamp == null) {
                    if (missingFullTickTimestampWarnings.add(symbol)) {
                        log.warn("[KiteTick] FULL mode tick has no exchange timestamp for active position symbol={}; using local arrival time until feed metadata is available",
                                symbol);
                    }
                }
                if (fullModeTokens.contains(tick.getInstrumentToken()) && exchangeTimestamp != null) {
                    missingFullTickTimestampWarnings.remove(symbol);
                    long exchangeMillis = exchangeTimestamp.getTime();
                    Long previousExchangeMillis = lastExchangeTickTimestamp.get(symbol);
                    if (previousExchangeMillis != null && exchangeMillis < previousExchangeMillis) {
                        outOfOrderTicks.add(tick);
                        log.warn("[KiteTick] Out-of-order tick ignored for exit evaluation symbol={} tickTime={} lastAcceptedTime={}",
                                symbol, exchangeTimestamp, new java.util.Date(previousExchangeMillis));
                        continue;
                    }
                    lastExchangeTickTimestamp.merge(symbol, exchangeMillis, Math::max);
                    sourceTimestampMillis = exchangeMillis;
                    long deliveryDelayMs = System.currentTimeMillis() - exchangeMillis;
                    if (deliveryDelayMs > 1500L) {
                        log.warn("[KiteTick] Delayed exchange tick symbol={} deliveryDelayMs={} exchangeTime={}",
                                symbol, deliveryDelayMs, exchangeTimestamp);
                    }
                    if (deliveryDelayMs > 5000L) {
                        // Preserve the stale source timestamp so the trailing manager
                        // sees a feed gap instead of treating this old tick as fresh.
                        LatestPriceHelper.updatePrice(symbol, price, exchangeMillis);
                        outOfOrderTicks.add(tick);
                        log.error("[KiteTick] Stale exchange tick rejected for trailing symbol={} delayMs={}",
                                symbol, deliveryDelayMs);
                        continue;
                    }
                }

                LatestPriceHelper.updatePrice(symbol, price, sourceTimestampMillis);
                long started = System.nanoTime();
                momentumTrailingExitService.onPriceTick(symbol, price);
                long processingMs = (System.nanoTime() - started) / 1_000_000L;
                long batchLagMs = (started - batchArrivalNanos) / 1_000_000L;
                if (processingMs > 10 || batchLagMs > 100) {
                    log.warn("[KiteTick] trailing latency symbol={} processingMs={} batchLagMs={} batchSize={}",
                            symbol, processingMs, batchLagMs, ticks.size());
                }
            }

            boolean killSwitchActive = killSwitchService.isActive();
            // The remaining work is serialized on a dedicated worker. The queue is
            // bounded; CallerRunsPolicy applies backpressure rather than dropping a
            // tick task if the worker falls behind. Trailing has already seen the batch.
            for (var tick : ticks) {
                if (outOfOrderTicks.contains(tick)) continue;
                nonProtectiveTickExecutor.execute(() -> processNonProtectiveTick(tick, killSwitchActive));
            }
            int queued = nonProtectiveTickExecutor.getQueue().size();
            long now = System.currentTimeMillis();
            if (queued > 1000 && now - lastTickQueueWarningAt > 5000L) {
                lastTickQueueWarningAt = now;
                log.warn("[KiteTick] Non-protective processing backlog queueDepth={} activeWorkers={}; trailing path remains prioritized",
                        queued, nonProtectiveTickExecutor.getActiveCount());
            }
        });

        try {
            ticker.setTryReconnection(true);
            ticker.setMaximumRetries(10);
            ticker.setMaximumRetryInterval(30);
        } catch (KiteException e) {
            throw new IllegalStateException("Could not configure Kite WebSocket reconnection", e);
        }
        ticker.connect();
    }

    private void processNonProtectiveTick(com.zerodhatech.models.Tick tick, boolean killSwitchActive) {
        Instrument instrument = getInstrumentFromToken(tick.getInstrumentToken());
        if (instrument == null || instrument.getTradingSymbol() == null) return;
        String symbol = instrument.getTradingSymbol();
        double price = tick.getLastTradedPrice();
        if (!Double.isFinite(price) || price <= 0) return;
        if (killSwitchActive || killSwitchService.isActive()) {
            updatePriceEverywhere(symbol, price);
            return;
        }

        Nifty500Stocks.tradingSymbols.add(symbol);
        long volume = tick.getVolumeTradedToday();
        try {
            updatePriceEverywhere(symbol, price);
            candleAggregator.onTick(symbol, price, volume);
            if (isSymbolExitedToday(symbol) || isRejectedToday(symbol)) return;
            checkATRTargetForSymbol(symbol, price);
            if (!orderExecutionService.isMisEnabledAtWebSocket()
                    && !orderExecutionService.isCncEnabledAtWebSocket()) return;
            long nowMs = System.currentTimeMillis();
            Long lastEval = lastStrategyEvalMs.get(symbol);
            if (lastEval != null && nowMs - lastEval < STRATEGY_EVAL_INTERVAL_MS) return;
            lastStrategyEvalMs.put(symbol, nowMs);
            MarketContext ctx = marketContextBuilder.build(symbol, tick);
            if (ctx == null) return;
            List<TradeSignal> signals = strategyEngine.evaluate(ctx);
            if (signals != null && !signals.isEmpty()) {
                for (TradeSignal signal : signals) {
                    if (!orderExecutionService.isSignalProductEnabledAtWebSocket(signal)) continue;
                    orderExecutionService.execute(signal, ctx);
                }
            }
        } catch (Exception e) {
            log.debug("Error processing tick for {}: {}", symbol, e.getMessage());
        }
    }

    /**
     * Give active Kite intraday positions exchange-timestamped FULL ticks while
     * keeping the broad Nifty universe in lighter QUOTE mode. This makes delayed
     * and out-of-order updates detectable without multiplying full-depth traffic
     * for every subscribed instrument.
     */
    @Scheduled(fixedDelay = 1000L)
    public void refreshTrailingTickModes() {
        KiteTicker ticker = activeTicker;
        if (ticker == null || !ticker.isConnectionOpen()) return;
        Set<Long> desired = new java.util.HashSet<>();
        for (Position position : positionManager.getAllOpenPositions()) {
            if (position == null || !position.isOpen() || position.isExitProcessed()
                    || position.getSymbol() == null
                    || position.getPositionType() != Position.PositionType.INTRADAY
                    || (position.getBroker() != null && !"KITE".equalsIgnoreCase(position.getBroker()))) {
                continue;
            }
            Instrument instrument = Nifty500Stocks.Nifty500SymbolToInstrument.get(position.getSymbol());
            if (instrument == null || instrument.getInstrumentToken() == null) continue;
            try {
                desired.add(Long.valueOf(instrument.getInstrumentToken()));
            } catch (NumberFormatException ignored) {
                log.warn("[KiteTick] Invalid instrument token for active position {}", position.getSymbol());
            }
        }

        Set<Long> addFull = new java.util.HashSet<>(desired);
        addFull.removeAll(fullModeTokens);
        if (!addFull.isEmpty()) {
            ticker.setMode(new ArrayList<>(addFull), KiteTicker.modeFull);
            fullModeTokens.addAll(addFull);
            log.info("[KiteTick] Enabled exchange-timestamped FULL mode for {} active Kite position symbols", addFull.size());
        }

        Set<Long> restoreQuote = new java.util.HashSet<>(fullModeTokens);
        restoreQuote.removeAll(desired);
        if (!restoreQuote.isEmpty()) {
            ticker.setMode(new ArrayList<>(restoreQuote), KiteTicker.modeQuote);
            fullModeTokens.removeAll(restoreQuote);
            for (Long token : restoreQuote) {
                Instrument instrument = Nifty500Stocks.Nifty500tokenToInstrument.get(token);
                if (instrument != null) {
                    lastExchangeTickTimestamp.remove(instrument.getTradingSymbol());
                    missingFullTickTimestampWarnings.remove(instrument.getTradingSymbol());
                }
            }
            log.debug("[KiteTick] Restored QUOTE mode for {} inactive position symbols", restoreQuote.size());
        }
    }

    private void updatePriceEverywhere(String symbol, double price) {
        StockSelectionService.updateLtp(symbol, price);
        TickWindow.addTickWindow(symbol, price);
        broadcastService.DoBroadcashOnEachTickReceiving(symbol, price);
    }

    /**
     * Check if the current price touches ATR target for any open positions of this symbol
     * This is called for every tick received via websocket
     */
    private void checkATRTargetForSymbol(String symbol, double price) {
        try {
            // Get all positions for this symbol (across all strategies)
            Map<String, Position> strategyPositions = positionManager.getPositionsForSymbol(symbol);

            if (strategyPositions.isEmpty()) return;

            // Check ATR target for each strategy's position
            for (Map.Entry<String, Position> entry : strategyPositions.entrySet()) {
                String strategy = entry.getKey();
                Position position = entry.getValue();

                // Only check for open intraday positions (not holdings)
                if (position.isOpen() && position.getPositionType() == Position.PositionType.INTRADAY) {
                    tradeMetricsCollector.checkAndUpdateATRTarget(symbol, strategy, price);
                }
            }
        } catch (Exception e) {
            // Silent fail - don't disrupt tick processing
        }
    }


}
