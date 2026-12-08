package com.satyam.trading2.infrastructure.ratelimit;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;

/** Shared account-wide Kite REST limiter with bounded 429 backoff. */
@Slf4j
@Component
public class RateLimiter {
    private static final int MAX_REQUESTS_PER_SECOND = 8;
    private static final int MAX_REQUESTS_PER_MINUTE = 350;
    private static final long SECOND_WINDOW_MS = 1000L;
    private static final long MINUTE_WINDOW_MS = 60000L;
    private static final long BASE_429_BACKOFF_MS = 5000L;
    private static final long MAX_429_BACKOFF_MS = 30000L;

    private final Deque<Long> requestTimestamps = new ArrayDeque<>();
    private long circuitBreakerUntil;
    private int consecutive429;
    private long totalRequests, throttledRequests, circuitBreakerTrips;

    public synchronized void acquire(String apiName) {
        while (true) {
            long now = System.currentTimeMillis();
            long cooldown = circuitBreakerUntil - now;
            if (cooldown > 0) {
                waitFor(cooldown, apiName, "Kite 429 cooldown");
                continue;
            }
            cleanup(now);
            long sec = count(now, SECOND_WINDOW_MS), min = count(now, MINUTE_WINDOW_MS);
            if (sec < MAX_REQUESTS_PER_SECOND && min < MAX_REQUESTS_PER_MINUTE) {
                requestTimestamps.addLast(now);
                totalRequests++;
                return;
            }
            long waitSec = sec >= MAX_REQUESTS_PER_SECOND ? untilOldestExpires(now, SECOND_WINDOW_MS) : 0;
            long waitMin = min >= MAX_REQUESTS_PER_MINUTE ? untilOldestExpires(now, MINUTE_WINDOW_MS) : 0;
            throttledRequests++;
            waitFor(Math.max(1L, Math.max(waitSec, waitMin) + 10L), apiName, "rolling-window throttle");
        }
    }

    private void waitFor(long millis, String apiName, String reason) {
        log.debug("[KiteRateLimiter] waitMs={} endpoint={} reason={}", millis, apiName, reason);
        try { wait(millis); }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while rate limiting Kite request " + apiName, e);
        }
    }

    private void cleanup(long now) {
        while (!requestTimestamps.isEmpty() && now - requestTimestamps.peekFirst() >= MINUTE_WINDOW_MS)
            requestTimestamps.removeFirst();
    }

    private long count(long now, long window) {
        long result = 0;
        for (Long timestamp : requestTimestamps) if (now - timestamp < window) result++;
        return result;
    }

    private long untilOldestExpires(long now, long window) {
        for (Long timestamp : requestTimestamps)
            if (now - timestamp < window) return Math.max(1L, timestamp + window - now);
        return 1L;
    }

    public synchronized void tripCircuitBreaker() { tripCircuitBreaker(0L); }

    public synchronized void tripCircuitBreaker(long retryAfterMillis) {
        consecutive429 = Math.min(8, consecutive429 + 1);
        long exponential = Math.min(MAX_429_BACKOFF_MS,
                BASE_429_BACKOFF_MS * (1L << Math.min(consecutive429 - 1, 3)));
        long cooldown = Math.min(MAX_429_BACKOFF_MS, Math.max(exponential, retryAfterMillis));
        circuitBreakerUntil = Math.max(circuitBreakerUntil, System.currentTimeMillis() + cooldown);
        circuitBreakerTrips++;
        log.warn("[KiteRateLimiter] 429/rate-limit response; pausing new requests {}ms (consecutive={})",
                cooldown, consecutive429);
        notifyAll();
    }

    public synchronized void recordSuccessfulResponse() { consecutive429 = 0; }
    public synchronized boolean isCircuitBreakerActive() { return System.currentTimeMillis() < circuitBreakerUntil; }
    public synchronized long getCircuitBreakerRemainingMs() { return Math.max(0, circuitBreakerUntil - System.currentTimeMillis()); }

    public synchronized int getCurrentWindowSize() {
        long now = System.currentTimeMillis(); cleanup(now); return (int) count(now, SECOND_WINDOW_MS);
    }
    public synchronized int getCurrentMinuteWindowSize() {
        long now = System.currentTimeMillis(); cleanup(now); return (int) count(now, MINUTE_WINDOW_MS);
    }
    public synchronized int getTotalRequests() { return (int) Math.min(Integer.MAX_VALUE, totalRequests); }
    public synchronized int getThrottledRequests() { return (int) Math.min(Integer.MAX_VALUE, throttledRequests); }
    public synchronized int getCircuitBreakerTrips() { return (int) Math.min(Integer.MAX_VALUE, circuitBreakerTrips); }

    public synchronized void resetCounters() {
        totalRequests = throttledRequests = circuitBreakerTrips = 0;
        consecutive429 = 0; circuitBreakerUntil = 0; requestTimestamps.clear(); notifyAll();
    }

    public synchronized String getStats() {
        long now = System.currentTimeMillis();
        return String.format("KiteRateLimiter: total=%d throttled=%d 429Trips=%d current=%d/%d sec %d/%d min cooldownMs=%d",
                totalRequests, throttledRequests, circuitBreakerTrips,
                count(now, SECOND_WINDOW_MS), MAX_REQUESTS_PER_SECOND,
                count(now, MINUTE_WINDOW_MS), MAX_REQUESTS_PER_MINUTE,
                getCircuitBreakerRemainingMs());
    }
}
