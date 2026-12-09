package com.satyam.trading2.datamodel;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class MarketContext {
    @Override
    public String toString() {
        return "MarketContext{" +
                "symbol='" + symbol + '\'' +
                ", currentTime=" + currentTime +
                '}';
    }

    private final String symbol;
    private double previousClose;

    // ---- Market Time ----
    private final java.time.LocalTime currentTime;

    public java.time.LocalTime getTime() { return currentTime; }

}
