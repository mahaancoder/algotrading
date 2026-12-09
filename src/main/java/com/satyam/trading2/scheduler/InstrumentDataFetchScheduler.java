package com.satyam.trading2.scheduler;

import com.satyam.trading2.config.KiteConfig;
import com.satyam.trading2.infrastructure.ratelimit.RateLimiter;
import com.satyam.trading2.datamodel.Instrument;
import com.satyam.trading2.datamodel.Nifty500Stocks;
import com.satyam.trading2.service.*;
import com.zerodhatech.kiteconnect.KiteConnect;
import com.zerodhatech.kiteconnect.kitehttp.exceptions.KiteException;
import com.zerodhatech.models.HistoricalData;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.satyam.trading2.datamodel.Nifty500Stocks.*;

@Service
@RequiredArgsConstructor
public class InstrumentDataFetchScheduler {

    private final OrderServiceV2 orderServiceV2;
    private final EMAService emaService;
    private final RelativeStrengthService relativeStrengthService;
    private final StockSelectionService stockSelectionService;
    private final KiteConfig kiteConfig;
    private final RateLimiter rateLimiter;


    @Scheduled(cron = "0 03 09 * * MON-FRI", zone = "Asia/Kolkata")
    public void fetchInstrumentsTokenCircuitLimitTodayOpen() {
        fetchInstrumentTokenCircuitLimitsTodayOpen();
    }

    @Scheduled(cron = "0 10 09 * * MON-FRI", zone = "Asia/Kolkata")
    public void fetchPreviousCloseData() {
        loadPreviousCloseForNIfty500(Nifty500Stocks.Nifty500tokenToInstrument.keySet());
    }


    public void fetchInstrumentTokenCircuitLimitsTodayOpen(){
        // Step 1: Load basic instrument data from /instruments endpoint
        List<Instrument> instrumentList = orderServiceV2.populateInstrumentsData();
        instrumentList.forEach(instrument -> {
            if(tradingSymbols.contains(instrument.getTradingSymbol())) {
                Nifty500Stocks.Nifty500tokenToInstrument.put(Long.valueOf(instrument.getInstrumentToken()), instrument);
                Nifty500Stocks.Nifty500SymbolToInstrument.put(instrument.getTradingSymbol(), instrument);

                // Step 1.5: Populate EMA service and RelativeStrengthService with instrument tokens
                Nifty500Stocks.setInstrumentToken(instrument.getTradingSymbol(), instrument.getInstrumentToken());
                relativeStrengthService.setInstrumentToken(instrument.getTradingSymbol(), instrument.getInstrumentToken());
            }
        });
        fetchCircuitLimitsAndTodayOpenPrice();
    }

    public void loadPreviousCloseForNIfty500(Set<Long> symbols) {
        if (symbols == null || symbols.isEmpty()) {
            System.err.println("❌ Cannot load previous close: instrument token set is empty. "
                    + "Verify the 09:03 instrument-loading job completed successfully.");
            return;
        }

        System.out.println("📊 Loading previous close for " + symbols.size() + " Nifty 500 symbols...");

        List<String> nseSymbols = new ArrayList<>();
        Map<String, String> symbolByQuoteKey = new HashMap<>();
        for (Long token : symbols) {
            String symbol = Nifty500Stocks.getSymbolFromToken(token);
            if (symbol == null || symbol.trim().isEmpty()) {
                continue;
            }
            String quoteKey = "NSE:" + symbol;
            nseSymbols.add(quoteKey);
            symbolByQuoteKey.put(quoteKey, symbol);
        }

        if (nseSymbols.isEmpty()) {
            System.err.println("❌ No valid NSE symbols could be resolved from instrument tokens.");
            return;
        }

        System.out.println("🔍 First 5 NSE symbols: "
                + nseSymbols.stream().limit(5).collect(Collectors.toList()));

        Map<String, Double> quotes = extracted(nseSymbols);
        int loadedCount = 0;
        List<String> failedSymbols = new ArrayList<>();

        for (String quoteKey : nseSymbols) {
            Double previousClose = quotes.get(quoteKey);
            String symbol = symbolByQuoteKey.get(quoteKey);

            if (previousClose == null || !Double.isFinite(previousClose) || previousClose <= 0) {
                if (failedSymbols.size() < 20) {
                    failedSymbols.add(quoteKey);
                }
                continue;
            }

            stockSelectionService.setPreviousClose(symbol, previousClose);
            loadedCount++;
        }

        int failedCount = nseSymbols.size() - loadedCount;
        System.out.println("========================================");
        System.out.println("📊 Previous-close loading completed:");
        System.out.println("   Requested: " + nseSymbols.size());
        System.out.println("   ✅ Valid prices loaded: " + loadedCount);
        System.out.println("   ❌ Missing/invalid prices: " + failedCount);
        if (!failedSymbols.isEmpty()) {
            System.out.println("   First missing symbols: " + failedSymbols);
        }
        if (failedCount > 0) {
            System.err.println("⚠️ Previous-close data is incomplete. Symbols without valid prices "
                    + "will remain ineligible for percentage-based stock selection.");
        }
        System.out.println("========================================");
    }

    /**
     * Retry only symbols whose previous-close quote is still missing.
     * getPreviousClosePrices performs bounded API batching on every attempt.
     */
    private Map<String, Double> extracted(List<String> requestedSymbols) {
        Map<String, Double> resolved = new HashMap<>();
        if (requestedSymbols == null || requestedSymbols.isEmpty()) {
            return resolved;
        }

        Set<String> unresolved = new LinkedHashSet<>(requestedSymbols);
        final int maxAttempts = 3;

        for (int attempt = 1; attempt <= maxAttempts && !unresolved.isEmpty(); attempt++) {
            List<String> attemptSymbols = new ArrayList<>(unresolved);
            System.out.println("🔍 Previous-close attempt " + attempt + "/" + maxAttempts
                    + " for " + attemptSymbols.size() + " unresolved symbols");

            Map<String, Double> fetched = orderServiceV2.getPreviousClosePrices(attemptSymbols);
            if (fetched != null && !fetched.isEmpty()) {
                for (Map.Entry<String, Double> entry : fetched.entrySet()) {
                    Double value = entry.getValue();
                    if (entry.getKey() != null && value != null
                            && Double.isFinite(value) && value > 0) {
                        resolved.put(entry.getKey(), value);
                        unresolved.remove(entry.getKey());
                    }
                }
            }

            if (!unresolved.isEmpty() && attempt < maxAttempts) {
                System.err.println("⚠️ Still missing " + unresolved.size()
                        + " previous-close prices; retrying only unresolved symbols.");
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.err.println("❌ Interrupted during previous-close retry; stopping retries.");
                    break;
                }
            }
        }

        if (!unresolved.isEmpty()) {
            System.err.println("❌ Previous-close fetch exhausted retries. Unresolved count="
                    + unresolved.size() + ", first symbols="
                    + unresolved.stream().limit(20).collect(Collectors.toList()));
        }
        return resolved;
    }

    private Map<String, Double> extractedYesterdayHigh(List<String> newSymbols) throws InterruptedException {
        Map<String, Double> yesterdayHighPrices = new HashMap<>();

        System.out.println("🔍 Attempting to fetch yesterday's high for " + newSymbols.size() + " symbols...");

        for(int i=0;i<3;i++) {
            System.out.println("   Attempt " + (i+1) + " of 3...");
            yesterdayHighPrices = orderServiceV2.getYesterdayHighPrices(newSymbols);

            if(!yesterdayHighPrices.isEmpty()) {
                System.out.println("   ✅ Got " + yesterdayHighPrices.size() + " yesterday's high prices on attempt " + (i+1));
                return yesterdayHighPrices;
            }

            System.out.println("   ⚠️ Attempt " + (i+1) + " returned empty, retrying...");
            Thread.sleep(2000);
        }

        System.err.println("   ❌ All 3 attempts failed - returning empty map");
        return yesterdayHighPrices;
    }

    /**
     * Enrich instrument data with circuit limits and OHLC from /quote API
     * Fetches data in batches to respect API rate limits
     */
    private void fetchCircuitLimitsAndTodayOpenPrice() {
        List<String> symbols = new ArrayList<>(Nifty500Stocks.Nifty500SymbolToInstrument.keySet());

        // Process in batches of 200 symbols to avoid URL length limits
        int batchSize = 200;
        AtomicInteger enrichedCount = new AtomicInteger();

        for (int i = 0; i < symbols.size(); i += batchSize) {
            int endIndex = Math.min(i + batchSize, symbols.size());
            List<String> batch = symbols.subList(i, endIndex);

            // Prepend "NSE:" to each symbol for quote API
            List<String> nseSymbols = batch.stream()
                    .map(s -> "NSE:" + s)
                    .collect(Collectors.toList());

            try {
                Map<String, Instrument> quoteData = orderServiceV2.getQuoteData(nseSymbols);

                // Merge quote data into existing instruments
                quoteData.forEach((symbol, quoteInstrument) -> {
                    Instrument existing = Nifty500Stocks.Nifty500SymbolToInstrument.get(symbol);
                    if (existing != null) {
                        existing.setUpperCircuitLimit(quoteInstrument.getUpperCircuitLimit());
                        existing.setLowerCircuitLimit(quoteInstrument.getLowerCircuitLimit());
                        existing.setTodayOpenPrice(quoteInstrument.getTodayOpenPrice());
                        enrichedCount.getAndIncrement();
                    }
                });

                // Small delay between batches to respect rate limits
                if (endIndex < symbols.size()) {
                    Thread.sleep(100);
                }
            } catch (Exception e) {
                System.err.println("⚠️ Failed to fetch quote data for batch " + (i/batchSize + 1) + ": " + e.getMessage());
            }
        }
        System.out.println("📊 Enriched " + enrichedCount + " instruments with circuit limits and OHLC data");
    }

}
