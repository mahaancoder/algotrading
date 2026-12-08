package com.satyam.trading2.broker;

import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.TradeSide;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.service.OrderServiceV2;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalTime;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class BrokerInventoryAuditService {
    private final OrderServiceV2 orderServiceV2;
    private final PositionManager positionManager;
    private final PendingOrderRepository pendingOrderRepository;

    /** Kite-only audit: at most one MIS and one CNC snapshot per cycle. */
    @Scheduled(fixedDelay = 300000L, initialDelay = 60000L)
    public void auditDuringMarketHours() {
        LocalTime now = LocalTime.now();
        if (now.isBefore(LocalTime.of(9, 20)) || now.isAfter(LocalTime.of(15, 30))) return;

        List<Position> positions = positionManager.getAllOpenPositions();
        List<PendingOrder> unresolved = pendingOrderRepository.findOrdersRequiringReconciliation();
        Set<String> misSymbols = new HashSet<>(), cncSymbols = new HashSet<>();
        Map<String, Long> localMis = new HashMap<>(), localCnc = new HashMap<>();

        for (Position p : positions) {
            if (p == null || !p.isOpen() || p.isExitProcessed() || p.getSymbol() == null) continue;
            if (p.getBroker() != null && !"KITE".equalsIgnoreCase(p.getBroker())) continue;
            String symbol = normalize(p.getSymbol());
            if (p.getPositionType() == Position.PositionType.INTRADAY) {
                misSymbols.add(symbol);
                localMis.merge(symbol, (long) Math.max(0, p.getTotalQuantity()), Long::sum);
            } else if (p.getPositionType() == Position.PositionType.HOLDING) {
                cncSymbols.add(symbol);
                localCnc.merge(symbol, (long) Math.max(0, p.getTotalQuantity()), Long::sum);
            }
        }
        if (misSymbols.isEmpty() && cncSymbols.isEmpty()) return;

        // One REST request per product for the whole audit cycle, not one per symbol.
        Map<String, Integer> mis = misSymbols.isEmpty() ? Map.of()
                : orderServiceV2.getNetSellableQuantities(false);
        Map<String, Integer> cnc = cncSymbols.isEmpty() ? Map.of()
                : orderServiceV2.getNetSellableQuantities(true);

        int checked = 0, mismatched = 0, unavailable = 0, skipped = 0;
        for (String symbol : misSymbols) {
            if (hasUnresolvedSell(unresolved, symbol, Position.PositionType.INTRADAY)) { skipped++; continue; }
            if (mis == null) { unavailable++; continue; }
            long local = localMis.getOrDefault(symbol, 0L);
            int broker = mis.getOrDefault(symbol, 0);
            checked++;
            if (local != broker) {
                mismatched++;
                log.error("[KiteInventoryAudit] MISMATCH symbol={} product=MIS local={} broker={}; SELL remains fail-closed",
                        symbol, local, broker);
            } else log.debug("[KiteInventoryAudit] MATCH symbol={} product=MIS qty={}", symbol, broker);
        }
        for (String symbol : cncSymbols) {
            if (hasUnresolvedSell(unresolved, symbol, Position.PositionType.HOLDING)) { skipped++; continue; }
            if (cnc == null) { unavailable++; continue; }
            long local = localCnc.getOrDefault(symbol, 0L);
            int broker = cnc.getOrDefault(symbol, 0);
            checked++;
            if (local != broker) {
                mismatched++;
                log.error("[KiteInventoryAudit] MISMATCH symbol={} product=CNC local={} broker={}; SELL remains fail-closed",
                        symbol, local, broker);
            } else log.debug("[KiteInventoryAudit] MATCH symbol={} product=CNC qty={}", symbol, broker);
        }
        log.info("[KiteInventoryAudit] cycle symbols={} checked={} mismatched={} unavailable={} skippedUnresolvedSell={} MIS={} CNC={}",
                misSymbols.size() + cncSymbols.size(), checked, mismatched, unavailable, skipped,
                mis == null ? "UNAVAILABLE" : "OK", cnc == null ? "UNAVAILABLE" : "OK");
    }

    private boolean hasUnresolvedSell(List<PendingOrder> orders, String symbol, Position.PositionType type) {
        for (PendingOrder order : orders) {
            if (order == null || order.getSide() != TradeSide.SELL || order.isCompletionProcessed()) continue;
            if (order.getBroker() != null && !"KITE".equalsIgnoreCase(order.getBroker())) continue;
            if (order.getSymbol() != null && symbol.equals(normalize(order.getSymbol()))
                    && order.getPositionType() == type) return true;
        }
        return false;
    }

    private static String normalize(String symbol) {
        return symbol.trim().toUpperCase(Locale.ROOT);
    }
}
