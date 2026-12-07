package com.satyam.trading2.scheduler;

import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.helpers.LatestPriceHelper;
import com.satyam.trading2.order.BrokerOrderRouter;
import com.satyam.trading2.order.SellLifecycleLockRegistry;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.service.ReconciliationService;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static com.satyam.trading2.datamodel.Position.PositionType.HOLDING;
import static com.satyam.trading2.datamodel.Position.PositionType.INTRADAY;

@Service
@RequiredArgsConstructor
public class TrailingStopScheduler {
    @org.springframework.beans.factory.annotation.Autowired
    private org.springframework.core.env.Environment environment;


    private final PositionManager positionManager;
    private final ReconciliationService reconciliationService;
    private final com.satyam.trading2.service.KillSwitchService killSwitchService;
    private final PendingOrderRepository pendingOrderRepository;
    private final BrokerOrderRouter brokerOrderRouter;
    private final com.satyam.trading2.service.MomentumTrailingStateRepository momentumTrailingStateRepository;

    private volatile long lastPositionSyncAtMillis = 0L;
    private static final long POSITION_SYNC_INTERVAL_MILLIS = 60_000L;
    private static final double MIN_TARGET_CHANGE_FRACTION = 0.001; // 0.1%

    @Scheduled(cron = "0/10 * * * * MON-FRI")
    public void updateTrailingStops() {
        if (killSwitchService.isActive()) {
            System.out.println("🛑 [TrailingStopScheduler] Skipped - Kill switch is ACTIVE");
            return;
        }

        // NSE regular market session in India Standard Time. Use an explicit
        // timezone so an EC2 host configured for UTC cannot shift the window.
        LocalTime now = LocalTime.now(ZoneId.of("Asia/Kolkata"));
        if (now.isBefore(LocalTime.of(9, 15)) || !now.isBefore(LocalTime.of(15, 30))) {
            return;
        }

        double threshold;
        if (!now.isBefore(LocalTime.of(14, 30))) { // >= 14:30
            threshold = 0.1;
        } else if (!now.isBefore(LocalTime.of(14, 0))) { // >= 14:00
            threshold = 0.2;
        } else if (!now.isBefore(LocalTime.of(13, 0))) { // >= 13:00
            threshold = 0.3;
        } else if (!now.isBefore(LocalTime.of(12, 0))) { // >= 12:00
            threshold = 0.4;
        } else if (!now.isBefore(LocalTime.of(11, 0))) { // >= 11:00
            threshold = 0.5;
        } else if (!now.isBefore(LocalTime.of(10, 0))) { // >= 10:00
            threshold = 0.6;
        } else {
            threshold = 0.7;
        }

//        System.out.println("🔄 [TrailingStop] Running at " + now + " - threshold: " + threshold + "%");

        long nowMillis = System.currentTimeMillis();
        if (nowMillis - lastPositionSyncAtMillis >= POSITION_SYNC_INTERVAL_MILLIS) {
            try {
                boolean positionSyncSucceeded = reconciliationService.syncBrokerPositions(false);
                // Throttle retries even when the broker snapshot is unavailable;
                // otherwise a failed sync would be retried every 10-second trail tick.
                lastPositionSyncAtMillis = System.currentTimeMillis();
                if (!positionSyncSucceeded) {
                    System.err.println("⚠️ [TrailingStop] Position sync was not authoritative; skipping this cycle.");
                    return;
                }
            } catch (Exception syncException) {
                System.err.println("⚠️ [TrailingStop] Broker position sync failed; skipping this trailing cycle to avoid acting on stale quantities: "
                        + syncException.getMessage());
                return;
            }
        }
        try {
            // Process ONLY intraday positions
            List<Position> openPositions = positionManager.getAllOpenPositions().stream()
                    .filter(p -> p.isOpen())
                    .filter(p -> p.getPositionType() == INTRADAY)
                    // Momentum has its own SL-LIMIT trailing lifecycle; never let the
                    // legacy target-price scheduler replace that protective order.
                    .filter(p -> !com.satyam.trading2.service.MomentumTrailingPolicy.isKiteMomentumExitOwned(p))
                    .filter(p -> !com.satyam.trading2.service.MomentumTrailingPolicy.isLivePolicyReady(
                            p, pendingOrderRepository, environment, brokerOrderRouter.supportsSellStopLossLimit(p), momentumTrailingStateRepository))
                    .filter(p -> !p.isExitProcessed())
                    .collect(Collectors.toList());

            if (openPositions.isEmpty()) {
                System.out.println("⏭️ [TrailingStop] No open positions found - skipping");
                return;
            }

            long intradayCount = openPositions.stream().filter(p -> p.getPositionType() == INTRADAY).count();
            System.out.println("📊 [TrailingStop] Found " + intradayCount + " INTRADAY");

            int updatedCount = 0;
            int skippedCount = 0;
            int failedCount = 0;

            // ===== PHASE 1: decide + cancel. For every position that qualifies for
            // trailing, cancel its existing primary target sell and record a decision.
            // All cancels are issued first so PHASE 2 can verify them with a SINGLE
            // fetchOrders() snapshot instead of one GET /orders per position.
            List<TrailDecision> decisions = new ArrayList<>();
            for (Position position : openPositions) {
                try {
                    boolean isHolding = position.getPositionType() == HOLDING;

                    String symbol = position.getSymbol();
                    double avgPrice = position.getAveragePrice();
                    int qty = position.getTotalQuantity();
                    if (avgPrice <= 0 || qty <= 0) {
                        skippedCount++;
                        System.err.println("⚠️ [TrailingStop] " + symbol
                                + ": invalid entry price/quantity (avgPrice=" + avgPrice + ", qty=" + qty + "), skipping");
                        continue;
                    }

                    double ltp = LatestPriceHelper.getLatestPrice(symbol);

                    if (ltp <= 0) {
                        System.out.println("⚠️ [TrailingStop] " + symbol + ": LTP not available, skipping");
                        skippedCount++;
                        continue;
                    }

                    double profitPercent = ((ltp - avgPrice) / avgPrice) * 100.0;

                    if (profitPercent < threshold) {
                        skippedCount++;
                        continue;
                    }

                    // Do not cancel/replace for tiny price movements. Replacing an
                    // order has broker rate-limit and race costs, so require at least a
                    // 0.1% change from the currently recorded target.
                    String oldOrderId = position.getTargetOrderId();
                    double currentTarget = position.getTarget();
                    // A trailing target must only move upward. Using abs() here
                    // also allowed a falling LTP to pull an already-raised SELL target
                    // downward, surrendering the protection the trail is meant to keep.
                    if (oldOrderId != null && currentTarget > 0
                            && ltp <= currentTarget * (1.0 + MIN_TARGET_CHANGE_FRACTION)) {
                        skippedCount++;
                        continue;
                    }

                    // CNC/HOLDING updates ONLY the primary target sell (A); the secondary
                    // quick-exit sell (B) is left at its original 1% price. INTRADAY/MIS
                    // cancels the prior target. Either way we cancel only the primary
                    // targetOrderId here and place the replacement in PHASE 2, after the
                    // short-sell guard has re-checked the cancelled order's status.
                    // Do not send cancellation during collection. Cancellation and
                    // replacement must happen atomically under the shared position lock
                    // in phase 2, with broker-confirmed zero fills between the two.
                    decisions.add(new TrailDecision(position, symbol, avgPrice, qty, ltp, profitPercent, isHolding, oldOrderId));

                } catch (Exception e) {
                    failedCount++;
                    System.err.println("❌ [TrailingStop] Error processing " + position.getSymbol() +
                            ": " + e.getMessage());
                }
            }

            if (decisions.isEmpty()) {
                System.out.println("📊 " + String.format(
                        "[TrailingStop] Complete - Updated: %d, Skipped: %d, Failed: %d",
                        updatedCount, skippedCount, failedCount));
                return;
            }

            // ===== PHASE 2: atomically cancel-confirm and replace each target SELL.
            for (TrailDecision d : decisions) {
                try {
                    synchronized (SellLifecycleLockRegistry.lockFor(d.position)) {
                        if (d.oldOrderId != null
                                && !brokerOrderRouter.cancelAndConfirmSell(d.position, d.oldOrderId, 2500L)) {
                            skippedCount++;
                            System.err.println("🛑 [TrailingStop] " + d.symbol
                                    + ": previous SELL " + d.oldOrderId
                                    + " is not confirmed terminal with zero fills; replacement blocked.");
                            continue;
                        }

                        String newOrderId = brokerOrderRouter.placeTargetSell(
                                d.position, d.symbol, d.ltp, d.qty, d.oldOrderId,
                                d.isHolding, d.position.getStrategy());

                    if (newOrderId != null) {
                        d.position.setTargetOrderId(newOrderId);
                        d.position.setTarget(d.ltp);
                        positionManager.updatePosition(d.position);

                        // Broker-tagged SELL PendingOrder so the fill event is matched to the
                        // owning broker (KITE/SHOONYA/INDSTOCKS) and routed to onSellCompleted()
                        // — P&L recorded, dashboard updated, exit metrics written.
                        PendingOrder targetPO = brokerOrderRouter.createSellPending(
                                d.position, newOrderId, d.symbol,
                                d.position.getStrategy(), d.qty, d.ltp, d.isHolding);
                        pendingOrderRepository.save(targetPO);

                        updatedCount++;
                        System.out.println("✅ [TrailingStop] " + d.symbol + (d.isHolding ? " (CNC)" : "") +
                                ": Updated " + (d.isHolding ? "primary" : "target") + " sell to LTP ₹" + String.format("%.2f", d.ltp) +
                                " (Profit: " + String.format("%.2f", d.profitPercent) + "%, " +
                                "Entry: ₹" + String.format("%.2f", d.avgPrice) + ")");
                    } else {
                        failedCount++;
                        System.err.println("❌ [TrailingStop] " + d.symbol + ": Failed to update " +
                                (d.isHolding ? "primary" : "target") + " sell");
                    }

                    Thread.sleep(100);
                    }

                } catch (Exception e) {
                    failedCount++;
                    System.err.println("❌ [TrailingStop] Error processing " + d.position.getSymbol() +
                            ": " + e.getMessage());
                }
            }

            String summary = String.format(
                    "[TrailingStop] Complete - Updated: %d, Skipped: %d, Failed: %d",
                    updatedCount, skippedCount, failedCount
            );
            System.out.println("📊 " + summary);

        } catch (Exception e) {
            System.err.println("❌ [TrailingStop] Error in updateTrailingStops: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * Per-position trailing decision captured in PHASE 1 (after the cancel is issued)
     * and consumed in PHASE 2 (after the single orders snapshot is taken).
     */
    private static final class TrailDecision {
        final Position position;
        final String symbol;
        final double avgPrice;
        final int qty;
        final double ltp;
        final double profitPercent;
        final boolean isHolding;
        final String oldOrderId;

        TrailDecision(Position position, String symbol, double avgPrice, int qty, double ltp,
                      double profitPercent, boolean isHolding, String oldOrderId) {
            this.position = position;
            this.symbol = symbol;
            this.avgPrice = avgPrice;
            this.qty = qty;
            this.ltp = ltp;
            this.profitPercent = profitPercent;
            this.isHolding = isHolding;
            this.oldOrderId = oldOrderId;
        }
    }
}
