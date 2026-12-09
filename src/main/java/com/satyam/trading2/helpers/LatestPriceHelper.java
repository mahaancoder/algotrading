package com.satyam.trading2.helpers;

import lombok.Getter;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class LatestPriceHelper {

    @Getter
    private static final Map<String, Double> latestPriceMap = new ConcurrentHashMap<>();
    private static final Map<String, PriceSnapshot> latestSnapshots = new ConcurrentHashMap<>();

    /** Immutable, atomically published price + source timestamp for trailing decisions. */
    public static final class PriceSnapshot {
        private final double price;
        private final long sourceTimestampMillis;

        private PriceSnapshot(double price, long sourceTimestampMillis) {
            this.price = price;
            this.sourceTimestampMillis = sourceTimestampMillis;
        }

        public double getPrice() { return price; }
        public long getSourceTimestampMillis() { return sourceTimestampMillis; }
    }

    public static void updatePrice(String symbol, double price) {
        updatePrice(symbol, price, System.currentTimeMillis());
    }

    /**
     * Store the source timestamp when the feed supplies one. For Kite FULL ticks
     * this is the exchange tick timestamp, allowing stale-feed checks to detect
     * delayed delivery instead of treating an old tick as freshly received.
     */
    public static void updatePrice(String symbol, double price, long sourceTimestampMillis) {
        if (symbol == null || !Double.isFinite(price) || price <= 0 || sourceTimestampMillis <= 0) return;
        // One concurrent-map publication makes the price and its exchange
        // timestamp an indivisible snapshot for readers on the trailing path.
        latestSnapshots.put(symbol, new PriceSnapshot(price, sourceTimestampMillis));
        latestPriceMap.put(symbol, price);
    }

    public static PriceSnapshot getSnapshot(String symbol) {
        return symbol == null ? null : latestSnapshots.get(symbol);
    }

    public static double getLatestPrice(String symbol) {
        PriceSnapshot snapshot = getSnapshot(symbol);
        return snapshot != null ? snapshot.getPrice() : 0.0;
    }

    /** Timestamp of the actual market tick, not a periodic dashboard rebroadcast. */
    public static long getLastPriceUpdateTime(String symbol) {
        PriceSnapshot snapshot = getSnapshot(symbol);
        return snapshot != null ? snapshot.getSourceTimestampMillis() : 0L;
    }

}
