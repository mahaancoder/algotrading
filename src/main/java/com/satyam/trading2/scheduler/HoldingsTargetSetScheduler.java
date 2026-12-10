package com.satyam.trading2.scheduler;

import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.domain.service.OrderExecutor;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.order.BrokerOrderRouter;
import com.satyam.trading2.order.SellLifecycleLockRegistry;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.service.DipAccumulatorService;
import com.satyam.trading2.service.ExecutionEngine;
import com.satyam.trading2.service.OrderServiceV2;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.HashSet;
import java.util.Set;

@Service
@RequiredArgsConstructor
public class HoldingsTargetSetScheduler {

    private final PositionManager positionManager;
    private final OrderServiceV2 orderServiceV2;
    private final ExecutionEngine executionEngine;
    private final OrderExecutor orderExecutor;
    private final PendingOrderRepository pendingOrderRepository;
    private final DipAccumulatorService dipAccumulatorService;
    private final com.satyam.trading2.service.KillSwitchService killSwitchService;
    private final BrokerOrderRouter brokerOrderRouter;
    private final com.satyam.trading2.service.ReconciliationService reconciliationService;


    // Default true so a process restart between 9:05 and the retry window does not lose recovery.
    private volatile boolean morningRecoveryRequired = true;

    /**
     * First morning target pass. Reconcile the complete broker snapshot before
     * attempting any SELL so the router never sees a half-restored local book.
     */
    @Scheduled(cron = "0 05 9 * * MON-FRI")
    public void morningHoldingCheck_905() {
        System.out.println("🕐 [9:05 AM] Running Kite holdings reconciliation and target placement");
        morningRecoveryRequired = !morningHoldingCheckWithTarget(1.003);
    }

    /**
     * If the first pass could not establish a complete broker/local view or
     * some target placements were refused, retry twice during the morning window.
     * Each retry re-reads authoritative broker state; it never relaxes SELL guards.
     */
    @Scheduled(cron = "0 10,15 9 * * MON-FRI")
    public void recoverMorningHoldingTargets() {
        if (!morningRecoveryRequired) {
            return;
        }
        System.out.println("🔄 [HoldingsTargetSetScheduler] Retrying incomplete morning holdings target pass");
        morningRecoveryRequired = !morningHoldingCheckWithTarget(1.003);
    }

    /**
     * A successful full Kite reconciliation is a prerequisite for any 9:05
     * holdings SELL. The second holdings read supplies the exact symbol set for
     * this pass; local quantities/strategy allocations come from the completed
     * reconciliation rather than being partially rebuilt one symbol at a time.
     *
     * @return true when the snapshot is authoritative and every eligible holding
     *         already has, or successfully receives, its target SELL.
     */
    private boolean morningHoldingCheckWithTarget(double targetMultiplier) {
        if (killSwitchService.isActive()) {
            System.out.println("🛑 [HoldingsTargetSetScheduler] Skipped - Kill switch is ACTIVE");
            return true;
        }

        if (!reconciliationService.syncBrokerPositions(false)) {
            System.err.println("🛑 [HoldingsTargetSetScheduler] Kite MIS + CNC + order-book reconciliation incomplete; no holding SELLs will be attempted.");
            return false;
        }

        List<Position> brokerHoldings = orderServiceV2.getHoldings();
        if (brokerHoldings == null) {
            System.err.println("🛑 [HoldingsTargetSetScheduler] Kite holdings snapshot unavailable after reconciliation; no holding SELLs will be attempted.");
            return false;
        }

        Set<String> brokerHoldingSymbols = new HashSet<>();
        for (Position brokerHolding : brokerHoldings) {
            if (brokerHolding != null && brokerHolding.getSymbol() != null
                    && brokerHolding.getTotalQuantity() > 0) {
                brokerHoldingSymbols.add(brokerHolding.getSymbol().trim().toUpperCase(java.util.Locale.ROOT));
            }
        }

        // Reconciliation has already restored all strategy allocations and applied
        // broker-confirmed quantities. Do not overwrite one strategy allocation
        // with an aggregate broker quantity when multiple strategies own a symbol.
        boolean allTargetsReady = true;
        for (Position holding : positionManager.getAllHoldings()) {
            if (holding == null || holding.getSymbol() == null
                    || !(holding.getBroker() == null || "KITE".equalsIgnoreCase(holding.getBroker()))
                    || !holding.isOpen() || holding.isExitProcessed()
                    || holding.getTotalQuantity() <= 0
                    || !brokerHoldingSymbols.contains(
                            holding.getSymbol().trim().toUpperCase(java.util.Locale.ROOT))) {
                continue;
            }

            // A live/reconciled target already protects this allocation.
            if (holding.isTargetPlaced() && holding.getTargetOrderId() != null) {
                continue;
            }

            if (!placeTargetForHolding(holding, targetMultiplier)) {
                allTargetsReady = false;
            }
        }
        return allTargetsReady;
    }

    /**
     * Place target order for a holding with default 0.3% target (public method for external use)
     */
    public void placeTargetForHolding(Position holding) {
        placeTargetForHolding(holding, 1.003); // Default 0.3% target
    }

    /**
     * Place target order for a holding with custom target multiplier
     */
    private boolean placeTargetForHolding(Position holding, double targetMultiplier) {
        try {
            synchronized (SellLifecycleLockRegistry.lockFor(holding)) {
                if (!holding.isOpen() || holding.isExitProcessed() || holding.getTotalQuantity() <= 0) {
                    return true;
                }
                if (holding.isTargetPlaced() && holding.getTargetOrderId() != null) {
                    return true;
                }

                double target = holding.getAveragePrice() * targetMultiplier;
                if (!com.satyam.trading2.helpers.CircuitLimitChecker
                        .isSpecificTargetWithinCircuitLimits(holding.getSymbol(), target)) {
                    System.out.println("❌ [HoldingsTargetSetScheduler] SKIPPED placing target for "
                            + holding.getSymbol() + " - target would hit upper circuit limit. Target: ₹"
                            + String.format("%.2f", target));
                    return false;
                }

                Thread.sleep(100);
                String orderId = brokerOrderRouter.placeTargetSell(
                        holding, holding.getSymbol(), target, holding.getTotalQuantity(),
                        null, true, holding.getStrategy());

                if (orderId == null) {
                    System.err.println("🛑 [HoldingsTargetSetScheduler] Target SELL was not accepted for "
                            + holding.getSymbol() + "; retaining local inventory and scheduling a later recovery pass.");
                    return false;
                }

                PendingOrder po = brokerOrderRouter.createSellPending(
                        holding, orderId, holding.getSymbol(), holding.getStrategy(),
                        holding.getTotalQuantity(), target, true);
                pendingOrderRepository.save(po);

                holding.setTargetOrderId(orderId);
                holding.setTargetPlaced(true);
                positionManager.updatePosition(holding);
                dipAccumulatorService.remove(holding.getSymbol(), holding.getStrategy());

                System.out.println("✅ [HoldingsTargetSetScheduler] Target placed successfully for "
                        + holding.getSymbol() + " with orderId: " + orderId);
                return true;
            }
        } catch (Exception e) {
            System.err.println("❌ [HoldingsTargetSetScheduler] Exception placing target for "
                    + holding.getSymbol() + ": " + e.getMessage());
            return false;
        }
    }

}
