package com.satyam.trading2.scheduler;

import com.satyam.trading2.broker.Broker;
import com.satyam.trading2.broker.BrokerRouter;
import com.satyam.trading2.broker.ExecutionRoute;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.TradeSide;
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
import java.util.Map;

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
    private final BrokerRouter brokerRouter;


    /**
     * First run at 9:05 AM with 1% target
     */
    @Scheduled(cron = "0 05 9 * * MON-FRI")
    public void morningHoldingCheck_905() throws Exception {
        System.out.println("🕐 [9:05 AM] Running Holdings Target Set with 1.0% target");
        morningHoldingCheckWithTarget(1.003); // 0.3% target
    }

    /**
     * Retry Kite holdings that did not receive a target during the 9:05 pass.
     * This covers transient API/rate-limit responses and short-lived inventory
     * mismatches without cancelling or replacing targets that are already live.
     * The regular Kite target reconciliation cycle starts at 9:20 AM.
     */
    @Scheduled(fixedDelay = 30000)
    public void retryMissingKiteHoldingTargets() {
        java.time.LocalTime now = java.time.LocalTime.now();
        if (now.isBefore(java.time.LocalTime.of(9, 5))
                || !now.isBefore(java.time.LocalTime.of(9, 20))
                || killSwitchService.isActive()) {
            return;
        }

        try {
            List<Position> brokerHoldings = orderServiceV2.getHoldings();
            if (brokerHoldings == null || brokerHoldings.isEmpty()) {
                // An empty response is not proof that the account has no holdings.
                // Retry on the next bounded pass in case this was a transient API failure.
                return;
            }

            for (Position brokerHolding : brokerHoldings) {
                if (brokerHolding == null || brokerHolding.getSymbol() == null
                        || brokerHolding.getTotalQuantity() <= 0) {
                    continue;
                }
                Position existing = findExistingHolding(
                        brokerHolding.getSymbol(), brokerHolding.getBroker());
                Position holding = existing != null ? existing : brokerHolding;

                // Refresh local quantity from the latest Kite holdings snapshot.
                holding.setTotalQuantity(brokerHolding.getTotalQuantity());
                holding.setAveragePrice(brokerHolding.getAveragePrice());
                positionManager.addPosition(holding);

                // Retry only genuinely missing targets. Never churn a live or
                // unresolved SELL order during this recovery pass.
                if (holding.getTargetOrderId() != null
                        || holding.getSecondaryTargetOrderId() != null
                        || holding.isExitProcessed()
                        || !holding.isOpen()) {
                    continue;
                }
                placeTargetForHolding(holding, 1.003);
            }
        } catch (Exception e) {
            System.err.println("⚠️ [HoldingsTargetSetScheduler] Retry of missing morning holding targets failed: "
                    + e.getMessage());
        }
    }

    /**
     * Retry non-KITE holdings whose morning target was missed because the
     * first broker reconciliation was late or temporarily incomplete.
     * Every retry refreshes the owning broker and requires its fresh sellable
     * inventory to exactly match the local holding before attempting a SELL.
     */
    @Scheduled(fixedDelay = 30000)
    public void retryMissingNonKiteHoldingTargets() {
        java.time.LocalTime now = java.time.LocalTime.now();
        if (now.isBefore(java.time.LocalTime.of(9, 5))
                || !now.isBefore(java.time.LocalTime.of(9, 20))
                || killSwitchService.isActive()) {
            return;
        }

        for (Broker broker : brokerRouter.getAllBrokers()) {
            if (broker.getRoute() == ExecutionRoute.KITE) {
                continue;
            }
            try {
                // Reconcile before examining local positions; never interpret a
                // failed broker response as an empty holdings snapshot.
                broker.reconcileOrders();

                for (Position holding : positionManager.getAllHoldings()) {
                    if (holding == null || !broker.getBrokerName().equalsIgnoreCase(
                            holding.getBroker() != null ? holding.getBroker() : "KITE")) {
                        continue;
                    }
                    if (holding.getTotalQuantity() <= 0 || !holding.isOpen()
                            || holding.isExitProcessed()
                            || holding.getTargetOrderId() != null
                            || holding.getSecondaryTargetOrderId() != null) {
                        continue;
                    }

                    Integer brokerSellable = broker.getNetSellableQuantity(
                            holding.getSymbol(), true);
                    if (brokerSellable == null || brokerSellable != holding.getTotalQuantity()) {
                        System.err.println("[HoldingsTargetSetScheduler] Holding target retry deferred for "
                                + holding.getSymbol() + " via " + broker.getBrokerName()
                                + ": local qty=" + holding.getTotalQuantity()
                                + ", broker sellable qty=" + brokerSellable);
                        continue;
                    }
                    placeTargetForHolding(holding, 1.003);
                }
            } catch (Exception e) {
                System.err.println("[HoldingsTargetSetScheduler] Non-KITE holding target retry failed for "
                        + broker.getBrokerName() + ": " + e.getMessage());
            }
        }
    }

    /**
     * Second run at 9:15 AM with 0.3% target
     */

 /*   @Scheduled(cron = "0 15 9 * * MON-FRI")
    public void morningHoldingCheck_915() throws Exception {
        System.out.println("🕐 [9:15 AM] Running Holdings Target Set with 0.3% target");
        morningHoldingCheckWithTarget(1.003); // 0.3% target
    }
*/
    /**
     * Common method to check holdings and set targets with specified multiplier
     */
    private void morningHoldingCheckWithTarget(double targetMultiplier) throws Exception {

        // 🛑 KILL SWITCH CHECK
        if (killSwitchService.isActive()) {
            System.out.println("🛑 [HoldingsTargetSetScheduler] Skipped - Kill switch is ACTIVE");
            return;
        }

        // Fetch fresh holdings from the KITE broker API (Kite is the only holdings
        // source; Shoonya/INDstocks holdings are tracked in PositionManager and are
        // handled in the non-KITE loop below).
        List<Position> brokerHoldings = orderServiceV2.getHoldings();

        // Process each KITE holding from the broker
        for (Position brokerHolding : brokerHoldings) {
            String symbol = brokerHolding.getSymbol();

            // Reconcile with existing in-memory KITE position to get strategy and metadata
            Position existingPosition = findExistingHolding(symbol, brokerHolding.getBroker());

            // Use existing position if found, otherwise use broker holding with default strategy
            Position holding = existingPosition != null ? existingPosition : brokerHolding;

            // Update quantity and average price from broker (source of truth)
            holding.setTotalQuantity(brokerHolding.getTotalQuantity());
            holding.setAveragePrice(brokerHolding.getAveragePrice());

            // ===== PRESERVE METADATA: If using broker holding, preserve entryType that was enriched in OrderServiceV2 =====
            if (existingPosition == null && brokerHolding.getEntryType() != null) {
                // brokerHolding was already enriched with metadata in OrderServiceV2.getHoldings()
                holding.setEntryType(brokerHolding.getEntryType());
                holding.setConvertedToHolding(brokerHolding.isConvertedToHolding());
                holding.setConversionTime(brokerHolding.getConversionTime());
            }

            // Update in position manager
            positionManager.addPosition(holding);

            // Place target order with specified multiplier
            placeTargetForHolding(holding, targetMultiplier);

        }

        // ===== Non-KITE holdings (Shoonya/INDstocks) =====
        // Kite getHoldings() only returns Kite holdings, so process broker holdings
        // tracked in PositionManager separately, routing targets to their owning broker.
        //
        // This scheduler runs at 9:05 AM, but the periodic reconciliation that loads
        // Shoonya/INDstocks holdings into PositionManager is gated to 9:20 AM+. Pull a
        // fresh sync from each non-KITE broker here so their holdings exist before we
        // look them up — otherwise getAllHoldings() has no non-KITE rows yet and their
        // targets are silently skipped.
        refreshNonKiteHoldings();

        for (Position holding : positionManager.getAllHoldings()) {
            if (brokerOrderRouter.isKite(holding)) {
                continue; // KITE holdings already handled from the broker API above
            }
            placeTargetForHolding(holding, targetMultiplier);
        }

    }

    /**
     * Reconcile each non-KITE broker so its holdings/positions are loaded into
     * PositionManager before we place targets. Safe to call independently of the
     * periodic reconciliation cycle; each broker skips itself if not authenticated.
     */
    private void refreshNonKiteHoldings() {
        for (Broker broker : brokerRouter.getAllBrokers()) {
            if (broker.getRoute() == ExecutionRoute.KITE) {
                continue; // KITE holdings come straight from orderServiceV2.getHoldings()
            }
            try {
                broker.reconcileOrders();
            } catch (Exception e) {
                System.out.println("⚠️ [HoldingsTargetSetScheduler] Failed to refresh holdings for "
                        + broker.getBrokerName() + ": " + e.getMessage());
            }
        }
    }

    /**
     * Find existing holding in position manager by symbol at the given broker.
     * The same symbol can be held at multiple brokers as independent rows, so a
     * broker-aware lookup is required to avoid merging into another broker's holding.
     */
    private Position findExistingHolding(String symbol, String broker) {
        return positionManager.findHoldingBySymbolAndBroker(symbol, broker);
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
    private void placeTargetForHolding(Position holding, double targetMultiplier) {
        try {
            synchronized (SellLifecycleLockRegistry.lockFor(holding)) {
            // Before touching an existing order, require a fresh broker snapshot
            // to match this non-KITE holding. This prevents a late/incomplete
            // reconciliation from cancelling a valid SELL based on stale local qty.
            if (!brokerOrderRouter.isKite(holding)) {
                Broker owner = brokerRouter.getBroker(holding.getExecutionRoute());
                if (owner == null) {
                    System.err.println("[HoldingsTargetSetScheduler] Deferring target for "
                            + holding.getSymbol() + ": owning broker is unavailable.");
                    return;
                }
                Integer brokerSellable = owner.getNetSellableQuantity(holding.getSymbol(), true);
                if (brokerSellable == null || brokerSellable != holding.getTotalQuantity()) {
                    System.err.println("[HoldingsTargetSetScheduler] Deferring target for "
                            + holding.getSymbol() + " via " + owner.getBrokerName()
                            + ": local qty=" + holding.getTotalQuantity()
                            + ", broker sellable qty=" + brokerSellable);
                    return;
                }
            }

            // If primary target already exists, cancel it first to place new one
            if (holding.getTargetOrderId() != null) {
                System.out.println("🔄 [HoldingsTargetSetScheduler] Canceling existing target for " + holding.getSymbol() +
                                 " to update with new target (multiplier: " + targetMultiplier + ")");
                if (brokerOrderRouter.cancelAndConfirmSell(holding, holding.getTargetOrderId(), 2500L)) {
                    holding.setTargetOrderId(null);
                    holding.setTargetPlaced(false);
                } else {
                    System.err.println("🛑 [HoldingsTargetSetScheduler] Existing target for "
                            + holding.getSymbol() + " is not confirmed cancelled with zero fills; refusing replacement.");
                    return;
                }
            }
            // Also cancel any existing secondary (quick-exit) sell order
            if (holding.getSecondaryTargetOrderId() != null) {
                System.out.println("🔄 [HoldingsTargetSetScheduler] Canceling existing quick-exit sell for " + holding.getSymbol());
                if (brokerOrderRouter.cancelAndConfirmSell(holding, holding.getSecondaryTargetOrderId(), 2500L)) {
                    holding.setSecondaryTargetOrderId(null);
                    holding.setSecondaryTargetQty(0);
                    holding.setSecondaryTargetPlaced(false);
                } else {
                    System.err.println("🛑 [HoldingsTargetSetScheduler] Legacy secondary SELL for "
                            + holding.getSymbol() + " is not confirmed cancelled with zero fills; refusing replacement.");
                    return;
                }
            }

            double target = holding.getAveragePrice() * targetMultiplier;
            double targetPercent = (targetMultiplier - 1.0) * 100;

            System.out.println("📊 [HoldingsTargetSetScheduler] Setting target for " + holding.getSymbol() +
                             " @ ₹" + String.format("%.2f", target) +
                             " (" + String.format("%.1f", targetPercent) + "% above avg price ₹" +
                             String.format("%.2f", holding.getAveragePrice()) + ")");

            // ===== CIRCUIT LIMIT CHECK =====
            if (!com.satyam.trading2.helpers.CircuitLimitChecker.isSpecificTargetWithinCircuitLimits(holding.getSymbol(), target)) {
                System.out.println("❌ [HoldingsTargetSetScheduler] SKIPPED placing target for " + holding.getSymbol() +
                                 " - target would hit upper circuit limit. Target: ₹" + String.format("%.2f", target));
                return;
            }
            Thread.sleep(100);
            // Route the target sell to the broker that owns this holding. KITE keeps
            // updateTargetOrder (dedup); non-KITE places a fresh LIMIT SELL at that broker.
            String orderId = brokerOrderRouter.placeTargetSell(
                    holding,
                    holding.getSymbol(),
                    target,
                    holding.getTotalQuantity(),
                    null,
                    true, // isHolding = true
                    holding.getStrategy()
            );

            // ✅ FIX: Add target order to PendingOrderRepository so webhooks can be processed
            if (orderId != null) {
                // Broker-tagged PendingOrder so the fill event is matched to the
                // owning broker (KITE/SHOONYA/INDSTOCKS)
                PendingOrder po = brokerOrderRouter.createSellPending(
                        holding,
                        orderId,
                        holding.getSymbol(),
                        holding.getStrategy(),
                        holding.getTotalQuantity(),
                        target,
                        true // isHolding = true
                );
                pendingOrderRepository.save(po);

                // Update the holding object
                holding.setTargetOrderId(orderId);
                holding.setTargetPlaced(true);

                // ✅ CRITICAL: Update the Position in PositionManager
                positionManager.updatePosition(holding);

                dipAccumulatorService.remove(holding.getSymbol(), holding.getStrategy());

                System.out.println("✅ [HoldingsTargetSetScheduler] Target placed successfully for " + holding.getSymbol() +
                                 " with orderId: " + orderId);
            }
            }
        } catch (Exception e) {
            System.out.println("❌ [HoldingsTargetSetScheduler] Exception placing target for " + holding.getSymbol() +
                             ": " + e.getMessage());
        }
    }

}
