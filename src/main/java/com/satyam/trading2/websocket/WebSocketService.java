package com.satyam.trading2.websocket;

import com.satyam.trading2.datamodel.*;
import com.satyam.trading2.helpers.LatestPriceHelper;
import com.satyam.trading2.service.MomentumTrailingExitService;
import com.satyam.trading2.service.StockSelectionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.scheduling.annotation.Scheduled;
import com.zerodhatech.ticker.KiteTicker;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;

import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static com.satyam.trading2.datamodel.Nifty500Stocks.getInstrumentFromToken;

@Slf4j
@Service
@RequiredArgsConstructor
public class WebSocketService {

    private final com.satyam.trading2.domain.service.PositionManager positionManager;
    private final com.satyam.trading2.service.MomentumTrailingExitService momentumTrailingExitService;

    private volatile KiteTicker activeTicker;
    private final Set<Long> fullModeTokens = ConcurrentHashMap.newKeySet();
    private final Map<String, Long> lastExchangeTickTimestamp = new ConcurrentHashMap<>();
    private final Set<String> missingFullTickTimestampWarnings = ConcurrentHashMap.newKeySet();

    // One FIFO worker preserves the arrival order of trailing decisions while
    // keeping position/state persistence completely off the Kite callback thread.
    // The bounded queue applies backpressure rather than silently dropping a tick.
    private static final int TRAILING_TICK_QUEUE_CAPACITY = 8192;
    private static final AtomicLong TICK_TASK_SEQUENCE = new AtomicLong();
    private volatile ThreadPoolExecutor trailingTickExecutor;

    @javax.annotation.PostConstruct
    public void startTrailingTickWorker() {
        ThreadFactory factory = task -> {
            Thread thread = new Thread(task, "kite-trailing-tick-worker");
            thread.setDaemon(true);
            return thread;
        };
        trailingTickExecutor = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(TRAILING_TICK_QUEUE_CAPACITY),
                factory,
                (task, executor) -> {
                    // Never discard an accepted market tick. Under exceptional
                    // overload, wait for queue capacity; normal ingestion remains
                    // non-blocking and FIFO ordering is preserved.
                    if (executor.isShutdown()) {
                        throw new RejectedExecutionException("Trailing tick worker is shutting down");
                    }
                    try {
                        executor.getQueue().put(task);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new RejectedExecutionException("Interrupted while applying tick backpressure", interrupted);
                    }
                });
    }

    @javax.annotation.PreDestroy
    public void stopTrailingTickWorker() {
        ThreadPoolExecutor executor = trailingTickExecutor;
        if (executor != null) executor.shutdown();
    }

    private void dispatchTrailingTick(String symbol, double price, long receivedAtNanos, int batchSize) {
        ThreadPoolExecutor executor = trailingTickExecutor;
        if (executor == null || executor.isShutdown()) return;
        long sequence = TICK_TASK_SEQUENCE.incrementAndGet();
        executor.execute(() -> {
            long startedAtNanos = System.nanoTime();
            momentumTrailingExitService.onPriceTick(symbol, price);
            long completedAtNanos = System.nanoTime();
            long queueWaitNanos = startedAtNanos - receivedAtNanos;
            long processingNanos = completedAtNanos - startedAtNanos;
            if (queueWaitNanos > TimeUnit.MILLISECONDS.toNanos(10)
                    || processingNanos > TimeUnit.MILLISECONDS.toNanos(10)) {
                log.warn("[KiteTick] trailing-worker latency symbol={} sequence={} queueWaitUs={} processingUs={} batchSize={} queueDepth={}",
                        symbol, sequence,
                        TimeUnit.NANOSECONDS.toMicros(queueWaitNanos),
                        TimeUnit.NANOSECONDS.toMicros(processingNanos),
                        batchSize, executor.getQueue().size());
            }
        });
    }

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

            // The callback only validates and publishes market data. Trailing
            // state evaluation and any persistence run on the dedicated FIFO worker.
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
                        log.error("[KiteTick] Stale exchange tick rejected for trailing symbol={} delayMs={}",
                                symbol, deliveryDelayMs);
                        continue;
                    }
                }

                LatestPriceHelper.updatePrice(symbol, price, sourceTimestampMillis);
                // Publish the selection LTP now (cheap map put) so slow trailing-state
                // persistence for one symbol cannot delay fresh prices for the others.
                // Stale/out-of-order ticks never reach this point.
                updatePriceEverywhere(symbol, price);
                // Most subscribed instruments have no open positions. Avoid
                // consuming worker-queue capacity for strategy-irrelevant ticks.
                if (!positionManager.getPositionsForSymbol(symbol).isEmpty()) {
                    dispatchTrailingTick(symbol, price, System.nanoTime(), ticks.size());
                }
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
    }

}
