package com.satyam.trading2.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.*;

/**
 * Paper-only short study for the weakest December long cohort.
 * It never creates broker orders. Entry is one share at the first qualifying
 * observed tick; exit is the last observed price at/after 15:25.
 */
@Slf4j
@Service
public class ShortCohortPaperAnalysisService {
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private final ObjectMapper mapper;

    @Value("${momentum.short-paper.file:./data/short_cohort_paper_trades.json}")
    private String filePath;

    private final Map<String, PaperTrade> tradesByDayAndSymbol = new LinkedHashMap<>();

    public ShortCohortPaperAnalysisService(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @PostConstruct
    public synchronized void load() {
        Path file = Path.of(filePath);
        if (!Files.exists(file)) return;
        try {
            PaperTrade[] stored = mapper.readValue(file.toFile(), PaperTrade[].class);
            if (stored != null) for (PaperTrade trade : stored) {
                if (trade != null && trade.getTradingDate() != null && trade.getSymbol() != null) {
                    tradesByDayAndSymbol.put(key(trade.getTradingDate(), trade.getSymbol()), trade);
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Unable to load short paper-trade history from " + file, e);
        }
    }

    /** Called from the market-data callback; no broker API calls are made. */
    public synchronized void observe(String symbol, double previousClose, double open, double ltp) {
        if (symbol == null || !valid(previousClose) || !valid(open) || !valid(ltp)) return;
        String date = LocalDate.now(ZONE).toString();
        String key = key(date, symbol);
        PaperTrade existing = tradesByDayAndSymbol.get(key);
        if (existing != null && "OPEN".equals(existing.getStatus())) {
            // Mark-to-market continues even after price leaves the entry cohort.
            existing.setLastPrice(ltp);
            return;
        }

        LocalTime now = LocalTime.now(ZONE);
        if (now.isBefore(LocalTime.of(9, 15)) || !now.isBefore(LocalTime.of(15, 25))) return;
        double openingGap = (open / previousClose - 1.0) * 100.0;
        double entryVsOpen = (ltp / open - 1.0) * 100.0;
        // Weakest long cohort: open gap [-0.5%, 0%), buy displacement [-0.5%, 0%).
        if (openingGap < -0.5 || openingGap >= 0.0 || entryVsOpen < -0.5 || entryVsOpen >= 0.0) return;

        PaperTrade trade = new PaperTrade();
        trade.setTradingDate(date);
        trade.setSymbol(symbol);
        trade.setCohortId("DEC_SHORT_PAPER_C1");
        trade.setEntryPrice(ltp);
        trade.setLastPrice(ltp);
        trade.setEntryTimeEpochMs(System.currentTimeMillis());
        trade.setQuantity(1);
        trade.setStatus("OPEN");
        tradesByDayAndSymbol.put(key, trade);
        persist();
        log.info("[ShortPaper] ENTRY symbol={} entry={} openGapPct={} entryVsOpenPct={} qty=1",
                symbol, ltp, openingGap, entryVsOpen);
    }

    @Scheduled(fixedDelay = 30000L)
    public synchronized void persistMarkToMarketSnapshots() {
        if (!tradesByDayAndSymbol.isEmpty()) persist();
    }

    /** EOD close: one-share paper short is marked at the last observed LTP. */
    @Scheduled(cron = "0 25 15 * * MON-FRI", zone = "Asia/Kolkata")
    public synchronized void closeOpenPaperTrades() {
        boolean changed = false;
        for (PaperTrade trade : tradesByDayAndSymbol.values()) {
            if ("OPEN".equals(trade.getStatus())
                    && LocalDate.now(ZONE).toString().equals(trade.getTradingDate())
                    && valid(trade.getLastPrice())) {
                trade.setExitPrice(trade.getLastPrice());
                trade.setExitTimeEpochMs(System.currentTimeMillis());
                trade.setPnlPerShare(trade.getEntryPrice() - trade.getExitPrice());
                trade.setReturnPercent((trade.getEntryPrice() - trade.getExitPrice())
                        / trade.getEntryPrice() * 100.0);
                trade.setStatus("CLOSED_EOD");
                changed = true;
                log.info("[ShortPaper] EOD_EXIT symbol={} entry={} exit={} pnlPerShare={} returnPct={}",
                        trade.getSymbol(), trade.getEntryPrice(), trade.getExitPrice(),
                        trade.getPnlPerShare(), trade.getReturnPercent());
            }
        }
        if (changed) persist();
    }

    public synchronized Map<String, Object> getAnalytics() {
        List<PaperTrade> all = new ArrayList<>(tradesByDayAndSymbol.values());
        List<PaperTrade> closed = new ArrayList<>();
        for (PaperTrade trade : all) if (trade != null && trade.getStatus() != null
                && trade.getStatus().startsWith("CLOSED")) closed.add(trade);
        int wins = 0, losses = 0;
        double totalPnlPerShare = 0.0, totalReturn = 0.0;
        for (PaperTrade trade : closed) {
            if (trade.getPnlPerShare() > 0) wins++;
            else if (trade.getPnlPerShare() < 0) losses++;
            totalPnlPerShare += trade.getPnlPerShare();
            totalReturn += trade.getReturnPercent();
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("mode", "PAPER_ONLY_NO_BROKER_ORDERS");
        result.put("cohortId", "DEC_SHORT_PAPER_C1");
        result.put("entryRule", "Open gap [-0.5%,0%); LTP vs open [-0.5%,0%)");
        result.put("exitRule", "EOD at 15:25 using last observed LTP; no SL/target");
        result.put("quantityPerTrade", 1);
        result.put("totalSignals", all.size());
        result.put("openTrades", all.size() - closed.size());
        result.put("closedTrades", closed.size());
        result.put("wins", wins);
        result.put("losses", losses);
        result.put("winRatePercent", closed.isEmpty() ? 0.0 : wins * 100.0 / closed.size());
        result.put("totalPnlPerShare", totalPnlPerShare);
        result.put("averageReturnPercent", closed.isEmpty() ? 0.0 : totalReturn / closed.size());
        result.put("trades", all);
        return result;
    }

    private boolean valid(double value) { return Double.isFinite(value) && value > 0.0; }
    private String key(String date, String symbol) { return date + "|" + symbol.toUpperCase(Locale.ROOT); }

    private void persist() {
        try {
            Path file = Path.of(filePath);
            Path parent = file.getParent();
            if (parent != null) Files.createDirectories(parent);
            Path temp = file.resolveSibling(file.getFileName().toString() + ".tmp");
            mapper.writeValue(temp.toFile(), tradesByDayAndSymbol.values());
            try { Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE); }
            catch (IOException e) { Files.move(temp, file, StandardCopyOption.REPLACE_EXISTING); }
        } catch (IOException e) {
            throw new IllegalStateException("Unable to persist short paper-trade history", e);
        }
    }

    @Data
    public static class PaperTrade {
        private String tradingDate;
        private String symbol;
        private String cohortId;
        private int quantity;
        private double entryPrice;
        private double lastPrice;
        private double exitPrice;
        private double pnlPerShare;
        private double returnPercent;
        private long entryTimeEpochMs;
        private long exitTimeEpochMs;
        private String status;
    }
}
