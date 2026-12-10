package com.satyam.trading2.infrastructure.ratelimit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.EnumMap;
import java.util.Map;

/**
 * Kite's documented endpoint-specific rate limits, enforced centrally across
 * all application threads and both REST/SDK callers:
 * quote 1/s, historical candles 3/s, other endpoints 10/s, order placement
 * 10/s and 400/min. Application order writes are capped at 9/s and 350/min;
 * BUY writes are additionally capped at 7/s and 300/min to reserve capacity for SELLs.
 * A 429 applies a bounded account-wide cooldown. No order is retried here.
 */
@Slf4j
@Component
public class RateLimiter {
    private enum Bucket {
        QUOTE(1, 0),
        HISTORICAL(3, 0),
        ORDER_PLACE(9, 350),
        OTHER(9, 0);

        final int perSecond;
        final int perMinute;
        Bucket(int perSecond, int perMinute) {
            this.perSecond = perSecond;
            this.perMinute = perMinute;
        }
    }

    private static final long SECOND_WINDOW_MS = 1000L;
    private static final long MINUTE_WINDOW_MS = 60000L;
    private static final long BASE_429_BACKOFF_MS = 10000L;
    private static final long MAX_429_BACKOFF_MS = 30000L;

    private final Map<Bucket, Deque<Long>> requests = new EnumMap<>(Bucket.class);
    // Subset of ORDER_PLACE timestamps used to reserve two writes/second for SELLs.
    private final Deque<Long> buyOrderRequests = new ArrayDeque<>();
    private static final int MAX_BUY_ORDER_WRITES_PER_SECOND = 7;
    private static final int MAX_BUY_ORDER_WRITES_PER_MINUTE = 300;
    private long circuitBreakerUntil;
    private int consecutive429;
    private long totalRequests, throttledRequests, circuitBreakerTrips;

    public RateLimiter() {
        for (Bucket bucket : Bucket.values()) requests.put(bucket, new ArrayDeque<>());
    }

    public synchronized void acquire(String apiName) {
        Bucket bucket = bucketFor(apiName);
        Deque<Long> timestamps = requests.get(bucket);
        while (true) {
            long now = System.currentTimeMillis();
            long cooldown = circuitBreakerUntil - now;
            if (cooldown > 0) {
                waitFor(cooldown, apiName, "Kite 429 cooldown");
                continue;
            }
            cleanup(timestamps, now);
            cleanup(buyOrderRequests, now);
            long sec = count(timestamps, now, SECOND_WINDOW_MS);
            long min = bucket.perMinute > 0 ? count(timestamps, now, MINUTE_WINDOW_MS) : 0;
            boolean buyOrderWrite = bucket == Bucket.ORDER_PLACE
                    && apiName != null && apiName.toLowerCase(java.util.Locale.ROOT).contains("buy");
            long buySec = buyOrderWrite ? count(buyOrderRequests, now, SECOND_WINDOW_MS) : 0;
            long buyMin = buyOrderWrite ? count(buyOrderRequests, now, MINUTE_WINDOW_MS) : 0;
            boolean secondLimited = sec >= bucket.perSecond;
            boolean minuteLimited = bucket.perMinute > 0 && min >= bucket.perMinute;
            boolean buySecondLimited = buyOrderWrite && buySec >= MAX_BUY_ORDER_WRITES_PER_SECOND;
            boolean buyMinuteLimited = buyOrderWrite && buyMin >= MAX_BUY_ORDER_WRITES_PER_MINUTE;
            if (!secondLimited && !minuteLimited && !buySecondLimited && !buyMinuteLimited) {
                timestamps.addLast(now);
                if (buyOrderWrite) buyOrderRequests.addLast(now);
                totalRequests++;
                return;
            }
            long waitSec = secondLimited ? untilOldestExpires(timestamps, now, SECOND_WINDOW_MS) : 0L;
            long waitBuySecond = buySecondLimited
                    ? untilOldestExpires(buyOrderRequests, now, SECOND_WINDOW_MS) : 0L;
            long waitBuyMinute = buyMinuteLimited
                    ? untilOldestExpires(buyOrderRequests, now, MINUTE_WINDOW_MS) : 0L;
            long waitMin = minuteLimited ? untilOldestExpires(timestamps, now, MINUTE_WINDOW_MS) : 0L;
            throttledRequests++;
            waitFor(Math.max(1L, Math.max(Math.max(waitSec, waitMin),
                            Math.max(waitBuySecond, waitBuyMinute)) + 10L), apiName,
                    (buySecondLimited || buyMinuteLimited) ? "BUY reserved order-write quota"
                            : bucket.name() + " endpoint quota");
        }
    }

    private Bucket bucketFor(String apiName) {
        String name = apiName == null ? "" : apiName.toLowerCase(java.util.Locale.ROOT);
        if (name.contains("historical")) return Bucket.HISTORICAL;
        if (name.contains("quote") || name.contains("previousclose")
                || name.contains("circuitlimit")) return Bucket.QUOTE;
        if (name.contains("placeorder") || name.contains("orderplacement")
                || name.contains("cancelorder") || name.contains("modifyorder")
                || name.contains("updateorder")) return Bucket.ORDER_PLACE;
        return Bucket.OTHER;
    }

    private void waitFor(long millis, String apiName, String reason) {
        log.info("[RATE-OBS] KITE_REQUEST_THROTTLED waitMs={} endpoint={} reason={} thread={}",
                millis, apiName, reason, Thread.currentThread().getName());
        log.debug("[KiteRateLimiter] waitMs={} endpoint={} bucketReason={}", millis, apiName, reason);
        try { wait(millis); }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while rate limiting Kite request " + apiName, e);
        }
    }

    private void cleanup(Deque<Long> timestamps, long now) {
        while (!timestamps.isEmpty() && now - timestamps.peekFirst() >= MINUTE_WINDOW_MS)
            timestamps.removeFirst();
    }

    private long count(Deque<Long> timestamps, long now, long window) {
        long result = 0;
        for (Long timestamp : timestamps) if (now - timestamp < window) result++;
        return result;
    }

    private long untilOldestExpires(Deque<Long> timestamps, long now, long window) {
        for (Long timestamp : timestamps)
            if (now - timestamp < window) return Math.max(1L, timestamp + window - now);
        return 1L;
    }

    public synchronized void tripCircuitBreaker() { tripCircuitBreaker(0L); }

    public synchronized void tripCircuitBreaker(long retryAfterMillis) {
        consecutive429 = Math.min(8, consecutive429 + 1);
        long exponential = Math.min(MAX_429_BACKOFF_MS,
                BASE_429_BACKOFF_MS * (1L << Math.min(consecutive429 - 1, 2)));
        long cooldown = Math.min(MAX_429_BACKOFF_MS, Math.max(exponential, retryAfterMillis));
        circuitBreakerUntil = Math.max(circuitBreakerUntil, System.currentTimeMillis() + cooldown);
        circuitBreakerTrips++;
        log.warn("[KiteRateLimiter] 429/rate-limit response; pausing new REST/SDK requests {}ms (consecutive={})",
                cooldown, consecutive429);
        notifyAll();
    }

    public synchronized void recordSuccessfulResponse() { consecutive429 = 0; }
    public synchronized boolean isCircuitBreakerActive() { return System.currentTimeMillis() < circuitBreakerUntil; }
    public synchronized long getCircuitBreakerRemainingMs() { return Math.max(0L, circuitBreakerUntil - System.currentTimeMillis()); }

    public synchronized int getCurrentWindowSize() {
        long now = System.currentTimeMillis();
        return requests.values().stream().mapToInt(q -> (int) count(q, now, SECOND_WINDOW_MS)).sum();
    }

    public synchronized int getCurrentMinuteWindowSize() {
        long now = System.currentTimeMillis();
        return requests.values().stream().mapToInt(q -> (int) count(q, now, MINUTE_WINDOW_MS)).sum();
    }

    public synchronized int getTotalRequests() { return (int) Math.min(Integer.MAX_VALUE, totalRequests); }
    public synchronized int getThrottledRequests() { return (int) Math.min(Integer.MAX_VALUE, throttledRequests); }
    public synchronized int getCircuitBreakerTrips() { return (int) Math.min(Integer.MAX_VALUE, circuitBreakerTrips); }

    public synchronized void resetCounters() {
        totalRequests = throttledRequests = circuitBreakerTrips = 0;
        consecutive429 = 0;
        circuitBreakerUntil = 0;
        requests.values().forEach(Deque::clear);
        buyOrderRequests.clear();
        notifyAll();
    }

    public synchronized String getStats() {
        long now = System.currentTimeMillis();
        return String.format("KiteRateLimiter: total=%d throttled=%d 429Trips=%d perBucket=%s cooldownMs=%d",
                totalRequests, throttledRequests, circuitBreakerTrips,
                requests.entrySet().stream().collect(java.util.stream.Collectors.toMap(
                        e -> e.getKey().name(), e -> count(e.getValue(), now, SECOND_WINDOW_MS))),
                getCircuitBreakerRemainingMs());
    }
}
