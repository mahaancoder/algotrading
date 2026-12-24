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
import java.util.concurrent.atomic.LongAdder;

import static com.satyam.trading2.datamodel.Nifty500Stocks.getInstrumentFromToken;

@Slf4j
@Service
@RequiredArgsConstructor
public class WebSocketService {

    private final com.satyam.trading2.domain.service.PositionManager positionManager;
    private final com.satyam.trading2.service.MomentumTrailingExitService momentumTrailingExitService;
    private final StockSelectionService stockSelectionService;
    private final com.satyam.trading2.service.ShortCohortPaperAnalysisService shortCohortPaperAnalysisService;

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

    // Five-second interval telemetry. Buckets are upper bounds in microseconds.
    private static final long[] LATENCY_BUCKET_US = {
            50L, 100L, 250L, 500L, 1_000L, 2_000L, 5_000L, 10_000L,
            20_000L, 50_000L, 100_000L, 250_000L, 500_000L, 1_000_000L, Long.MAX_VALUE
    };
    private final LongAdder acceptedTicks = new LongAdder();
    private final LongAdder processedTicks = new LongAdder();
    private final LongAdder workerErrors = new LongAdder();
    private final LongAdder queueWaitTotalNanos = new LongAdder();
    private final LongAdder processingTotalNanos = new LongAdder();
    private final LongAdder enqueueBlockedCount = new LongAdder();
    private final LongAdder enqueueBlockedTotalNanos = new LongAdder();
    private final AtomicLong maxQueueWaitNanos = new AtomicLong();
    private final AtomicLong maxProcessingNanos = new AtomicLong();
    private final AtomicLong maxEnqueueBlockedNanos = new AtomicLong();
    private final AtomicLong queueHighWaterMark = new AtomicLong();
    private final LongAdder[] queueWaitBuckets = createLatencyBuckets();
    private final LongAdder[] processingBuckets = createLatencyBuckets();
    private volatile long lastTelemetryNanos = System.nanoTime();

    private static LongAdder[] createLatencyBuckets() {
        LongAdder[] buckets = new LongAdder[LATENCY_BUCKET_US.length];
        for (int i = 0; i < buckets.length; i++) buckets[i] = new LongAdder();
        return buckets;
    }

    private static void recordLatency(LongAdder[] buckets, long nanos) {
        long micros = TimeUnit.NANOSECONDS.toMicros(Math.max(0L, nanos));
        for (int i = 0; i < LATENCY_BUCKET_US.length; i++) {
            if (micros <= LATENCY_BUCKET_US[i]) {
                buckets[i].increment();
                return;
            }
        }
    }

    private static long percentileMicros(LongAdder[] buckets, long count, double percentile) {
        if (count <= 0L) return 0L;
        long target = Math.max(1L, (long) Math.ceil(count * percentile));
        long cumulative = 0L;
        for (int i = 0; i < buckets.length; i++) {
            cumulative += buckets[i].sumThenReset();
            if (cumulative >= target) return LATENCY_BUCKET_US[i];
        }
        return LATENCY_BUCKET_US[LATENCY_BUCKET_US.length - 1];
    }

    private static long drainBucketsCount(LongAdder[] buckets) {
        long count = 0L;
        for (LongAdder bucket : buckets) count += bucket.sum();
        return count;
    }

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
        long enqueueStartedNanos = System.nanoTime();
        executor.execute(() -> {
            long startedAtNanos = System.nanoTime();
            long queueWaitNanos = startedAtNanos - receivedAtNanos;
            try {
                momentumTrailingExitService.onPriceTick(symbol, price);
            } catch (RuntimeException failure) {
                workerErrors.increment();
                log.error("[KiteTick] trailing worker failed symbol={} sequence={}", symbol, sequence, failure);
            } finally {
                long completedAtNanos = System.nanoTime();
                long processingNanos = completedAtNanos - startedAtNanos;
                queueWaitTotalNanos.add(queueWaitNanos);
                processingTotalNanos.add(processingNanos);
                maxQueueWaitNanos.accumulateAndGet(queueWaitNanos, Math::max);
                maxProcessingNanos.accumulateAndGet(processingNanos, Math::max);
                recordLatency(queueWaitBuckets, queueWaitNanos);
                recordLatency(processingBuckets, processingNanos);
                processedTicks.increment();
            }
        });
        long enqueueDurationNanos = System.nanoTime() - enqueueStartedNanos;
        acceptedTicks.increment();
        if (enqueueDurationNanos > TimeUnit.MICROSECONDS.toNanos(100)) {
            enqueueBlockedCount.increment();
            enqueueBlockedTotalNanos.add(enqueueDurationNanos);
            maxEnqueueBlockedNanos.accumulateAndGet(enqueueDurationNanos, Math::max);
        }
        queueHighWaterMark.accumulateAndGet(executor.getQueue().size(), Math::max);
    }

    /**
     * Emits interval throughput and latency metrics. Percentiles are approximate
     * histogram upper bounds, not sampled per-tick log events.
     */
    @Scheduled(fixedDelay = 5000L)
    public void logTrailingTickThroughput() {
        long now = System.nanoTime();
        long elapsedNanos = Math.max(1L, now - lastTelemetryNanos);
        lastTelemetryNanos = now;
        long accepted = acceptedTicks.sumThenReset();
        long processed = processedTicks.sumThenReset();
        long errors = workerErrors.sumThenReset();
        long queueCount = drainBucketsCount(queueWaitBuckets);
        long processingCount = drainBucketsCount(processingBuckets);
        long queueAvg = queueCount == 0L ? 0L : TimeUnit.NANOSECONDS.toMicros(queueWaitTotalNanos.sumThenReset() / queueCount);
        long processingAvg = processingCount == 0L ? 0L : TimeUnit.NANOSECONDS.toMicros(processingTotalNanos.sumThenReset() / processingCount);
        long queueP50 = percentileMicros(queueWaitBuckets, queueCount, 0.50d);
        long queueP95 = percentileMicros(queueWaitBuckets, queueCount, 0.95d);
        long queueP99 = percentileMicros(queueWaitBuckets, queueCount, 0.99d);
        long processingP50 = percentileMicros(processingBuckets, processingCount, 0.50d);
        long processingP95 = percentileMicros(processingBuckets, processingCount, 0.95d);
        long processingP99 = percentileMicros(processingBuckets, processingCount, 0.99d);
        double seconds = elapsedNanos / 1_000_000_000.0d;
        ThreadPoolExecutor executor = trailingTickExecutor;
        int queueDepth = executor == null ? 0 : executor.getQueue().size();
        System.out.println(String.format(java.util.Locale.ROOT,
                "[KiteTickMetrics] intervalSec=%.2f acceptedPerSec=%.2f processedPerSec=%.2f accepted=%d processed=%d " +
                        "queueDepth=%d queueHighWater=%d queueWaitUs[avg/p50/p95/p99/max]=%d/%d/%d/%d/%d " +
                        "processingUs[avg/p50/p95/p99/max]=%d/%d/%d/%d/%d enqueueBlocked=%d enqueueBlockedTotalUs=%d " +
                        "enqueueBlockedMaxUs=%d workerErrors=%d",
                seconds, accepted / seconds, processed / seconds, accepted, processed, queueDepth,
                queueHighWaterMark.getAndSet(queueDepth),
                queueAvg, queueP50, queueP95, queueP99,
                TimeUnit.NANOSECONDS.toMicros(maxQueueWaitNanos.getAndSet(0L)),
                processingAvg, processingP50, processingP95, processingP99,
                TimeUnit.NANOSECONDS.toMicros(maxProcessingNanos.getAndSet(0L)),
                enqueueBlockedCount.sumThenReset(),
                TimeUnit.NANOSECONDS.toMicros(enqueueBlockedTotalNanos.sumThenReset()),
                TimeUnit.NANOSECONDS.toMicros(maxEnqueueBlockedNanos.getAndSet(0L)),
                errors));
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
            // The callback validates and publishes market data. Trailing state
            // evaluation and persistence run on the dedicated FIFO worker.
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
                // Kite QUOTE/FULL ticks include session OHLC; retain the first valid
                // open observed today as the cohort baseline.
                stockSelectionService.setOpenPrice(symbol, tick.getOpenPrice());
                shortCohortPaperAnalysisService.observe(symbol,
                        stockSelectionService.getPreviousClose(symbol),
                        stockSelectionService.getOpenPrice(symbol), price);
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
            System.out.println("[KiteTick] Enabled exchange-timestamped FULL mode for " + addFull.size() + " active Kite position symbols");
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
