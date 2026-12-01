package com.satyam.trading2.broker;

import com.satyam.trading2.service.ReconciliationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalTime;

/**
 * Periodic Kite-only MIS position reconciliation.
 *
 * Broker WebSockets remain the primary order update path; this 15-minute
 * snapshot is a safety net for missed Kite events and local MIS drift.
 * CNC holdings and non-Kite brokers are intentionally out of scope.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BrokerReconciliationService {

    private final ReconciliationService reconciliationService; // Kite legacy

    /**
     * Reconcile Kite MIS positions only. Runs every 15 minutes during trading hours.
     */
    @Scheduled(fixedDelay = 900000)
    public void reconcileAll() {
        LocalTime now = LocalTime.now();
        if (now.isBefore(LocalTime.of(9, 20)) || now.isAfter(LocalTime.of(15, 0))) {
            return;
        }

        log.info("🔄 [BrokerReconciliationService] Starting Kite MIS reconciliation cycle");
        try {
            reconciliationService.reconcile();
        } catch (Exception e) {
            log.error("❌ [BrokerReconciliationService] Kite MIS reconciliation failed: {}", e.getMessage(), e);
        }
        log.info("✅ [BrokerReconciliationService] Kite MIS reconciliation cycle complete");
    }

    /**
     * Only Kite MIS reconciliation is supported. Other broker routes are
     * deliberately ignored; this service does not reconcile CNC holdings.
     */
    public void reconcile(ExecutionRoute route) {
        if (route != ExecutionRoute.KITE) {
            log.info("[BrokerReconciliationService] Ignoring non-Kite reconciliation request for {}", route);
            return;
        }
        reconciliationService.reconcile();
    }

    /** Manual trigger for a specific broker (dashboard / admin). */
    public void reconcileBroker(ExecutionRoute route) {
        log.info("[BrokerReconciliationService] Manual reconciliation for {}", route);
        reconcile(route);
    }
}
