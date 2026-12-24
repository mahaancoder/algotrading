package com.satyam.trading2.broker;

import com.satyam.trading2.service.ReconciliationService;
import lombok.RequiredArgsConstructor;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalTime;
import java.time.ZoneId;

/**
 * Periodic Kite MIS position and CNC holdings reconciliation.
 *
 * Broker WebSockets remain the primary order update path; this 15-minute
 * snapshot is a safety net for missed Kite events and local inventory drift.
 * Non-Kite brokers are intentionally out of scope.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BrokerReconciliationService {

    private final ReconciliationService reconciliationService; // Kite legacy
    private final Optional<FlattradeBroker> flattradeBroker;

    /**
     * Reconcile Kite MIS positions and CNC holdings. Runs every 15 minutes during trading hours.
     */
    @Scheduled(fixedDelay = 900000)
    public void reconcileAll() {
        LocalTime now = LocalTime.now(ZoneId.of("Asia/Kolkata"));
        if (now.isBefore(LocalTime.of(9, 20)) || now.isAfter(LocalTime.of(15, 0))) {
            return;
        }

        log.info("🔄 [BrokerReconciliationService] Starting Kite MIS + CNC holdings reconciliation cycle");
        try {
            reconciliationService.reconcile();
        } catch (Exception e) {
            log.error("❌ [BrokerReconciliationService] Kite inventory reconciliation failed: {}", e.getMessage(), e);
        }
        flattradeBroker.ifPresent(broker -> {
            try { broker.reconcileOrders(); }
            catch (Exception e) {
                log.error("[BrokerReconciliationService] FlatTrade reconciliation failed: {}", e.getMessage(), e);
            }
        });
        log.info("✅ [BrokerReconciliationService] Broker inventory reconciliation cycle complete");
    }

    /**
     * Only Kite MIS positions + CNC holdings reconciliation is supported.
     * Other broker routes are deliberately ignored.
     */
    public void reconcile(ExecutionRoute route) {
        if (route == ExecutionRoute.KITE) {
            reconciliationService.reconcile();
            return;
        }
        if (route == ExecutionRoute.FLATTRADE) {
            flattradeBroker.orElseThrow(() -> new IllegalStateException("FlatTrade broker is not enabled"))
                    .reconcileOrders();
            return;
        }
        log.info("[BrokerReconciliationService] No active reconciliation adapter for {}", route);
    }

    /** Manual trigger for a specific broker (dashboard / admin). */
    public void reconcileBroker(ExecutionRoute route) {
        log.info("[BrokerReconciliationService] Manual reconciliation for {}", route);
        reconcile(route);
    }
}
