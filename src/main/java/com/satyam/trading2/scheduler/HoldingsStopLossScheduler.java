package com.satyam.trading2.scheduler;

import com.satyam.trading2.datamodel.Instrument;
import com.satyam.trading2.datamodel.Order;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.Nifty500Stocks;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.helpers.LatestPriceHelper;
import com.satyam.trading2.order.BrokerOrderRouter;
import com.satyam.trading2.order.PendingOrderRepository;
import com.satyam.trading2.order.SellLifecycleLockRegistry;
import com.satyam.trading2.service.KillSwitchService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;

/**
 * Holdings-only protective exit manager.
 *
 * Activates after a 0.5% gain and places a SELL SL-LIMIT 0.35% below the
 * activation high-water mark. Thereafter the high-water mark trails upward;
 * each 0.1% advance from the last successful amendment reference may tighten
 * the existing broker order in place. MIS exits remain separate.
 */
@Slf4j
@Service
@ConditionalOnProperty(name = "holdings.sl-limit.enabled", havingValue = "true", matchIfMissing = false)
@RequiredArgsConstructor
public class HoldingsStopLossScheduler {
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private static final double ACTIVATION_GAIN = 0.005;
    private static final double STOP_DISTANCE = 0.0035;
    private static final double TRAIL_STEP = 0.001;

    private final PositionManager positionManager;
    private final BrokerOrderRouter brokerOrderRouter;
    private final PendingOrderRepository pendingOrderRepository;
    private final KillSwitchService killSwitchService;

    @Scheduled(fixedDelayString = "${holdings.sl-limit.poll-ms:1000}")
    public void protectRecoveredHoldings() {
        if (killSwitchService.isActive()) return;
        LocalTime now = LocalTime.now(ZONE);
        if (now.isBefore(LocalTime.of(9, 15)) || !now.isBefore(LocalTime.of(15, 30))) return;

        List<Position> holdings = positionManager.getAllOpenPositions();
        for (Position position : holdings) {
            if (position == null || !position.isOpen() || position.isExitProcessed()
                    || position.getPositionType() != Position.PositionType.HOLDING) continue;
            try {
                protectHolding(position);
            } catch (Exception e) {
                log.error("[HoldingsSL] Failed to process {} broker={} strategy={}: {}",
                        position.getSymbol(), position.getBroker(), position.getStrategy(), e.getMessage(), e);
            }
        }
    }

    private void protectHolding(Position position) throws IOException {
        String symbol = position.getSymbol();
        double buyPrice = position.getAveragePrice();
        int quantity = position.getTotalQuantity();
        if (symbol == null || symbol.trim().isEmpty() || !Double.isFinite(buyPrice)
                || buyPrice <= 0 || quantity <= 0) return;

        synchronized (SellLifecycleLockRegistry.lockFor(position)) {
            // Remove legacy target orders before transferring exit ownership to the SL.
            if (position.getTargetOrderId() != null) {
                if (!brokerOrderRouter.cancelAndConfirmSell(position, position.getTargetOrderId(), 2500L)) return;
                position.setTargetOrderId(null);
                position.setTargetPlaced(false);
                positionManager.updatePosition(position);
            }
            if (position.getSecondaryTargetOrderId() != null) {
                if (!brokerOrderRouter.cancelAndConfirmSell(position, position.getSecondaryTargetOrderId(), 2500L)) return;
                position.setSecondaryTargetOrderId(null);
                position.setSecondaryTargetQty(0);
                position.setSecondaryTargetPlaced(false);
                positionManager.updatePosition(position);
            }

            if (!brokerOrderRouter.supportsSellStopLossLimit(position)) return;
            double ltp = LatestPriceHelper.getLatestPrice(symbol);
            if (!Double.isFinite(ltp) || ltp <= 0) return;

            Instrument instrument = Nifty500Stocks.Nifty500SymbolToInstrument.get(
                    symbol.toUpperCase(java.util.Locale.ROOT));
            if (instrument == null || !Double.isFinite(instrument.getTickSize())
                    || instrument.getTickSize() <= 0) {
                log.warn("[HoldingsSL] Missing valid instrument tick size for {}; no order submitted", symbol);
                return;
            }
            double tick = instrument.getTickSize();

            String existingOrderId = position.getStopLossOrderId();
            if (existingOrderId != null && !existingOrderId.trim().isEmpty()) {
                trailExistingStop(position, existingOrderId, ltp, tick, quantity);
                return;
            }

            if (ltp <= buyPrice * (1.0 + ACTIVATION_GAIN)) return;
            double highWater = Math.max(ltp, position.getHoldingsSlHighWaterMark());
            double trigger = floorToTick(highWater * (1.0 - STOP_DISTANCE), tick);
            double limit = roundToTick(trigger - tick, tick);
            if (trigger <= limit || limit <= 0 || trigger >= ltp) {
                log.warn("[HoldingsSL] Invalid/stale initial SL prices for {} ltp={} trigger={} limit={}",
                        symbol, ltp, trigger, limit);
                return;
            }

            String orderId = brokerOrderRouter.placeStopLossSell(
                    position, symbol, trigger, limit, quantity, position.getStrategy());
            if (orderId == null) return;

            PendingOrder pending = brokerOrderRouter.createSellPending(
                    position, orderId, symbol, position.getStrategy(), quantity, limit, true);
            pendingOrderRepository.save(pending);

            position.setStopLossOrderId(orderId);
            position.setTargetOrderId(null);
            position.setTargetPlaced(false);
            position.setHoldingsSlHighWaterMark(highWater);
            position.setHoldingsSlLastTrailReference(highWater);
            position.setHoldingsSlTriggerPrice(trigger);
            position.setHoldingsSlLimitPrice(limit);
            positionManager.updatePosition(position);
            log.info("[HoldingsSL] Protective SL-LIMIT placed symbol={} qty={} buy={} ltp={} hwm={} trigger={} limit={} orderId={}",
                    symbol, quantity, buyPrice, ltp, highWater, trigger, limit, orderId);
        }
    }

    private void trailExistingStop(Position position, String orderId, double ltp,
                                   double tick, int quantity) throws IOException {
        // A pre-existing order may have been created before trailing metadata was
        // introduced. Bootstrap only from broker-confirmed order prices; never guess
        // its current trigger/limit or risk moving protection downward.
        if (position.getHoldingsSlTriggerPrice() <= 0
                || position.getHoldingsSlLimitPrice() <= 0
                || position.getHoldingsSlLastTrailReference() <= 0
                || position.getHoldingsSlHighWaterMark() <= 0) {
            Order brokerOrder = brokerOrderRouter.getStopLossOrderSnapshot(position, orderId);
            if (brokerOrder == null || brokerOrder.getTriggerPrice() == null
                    || brokerOrder.getPrice() == null || brokerOrder.getFilledQuantity() == null
                    || brokerOrder.getFilledQuantity() != 0 || brokerOrder.getQuantity() == null
                    || brokerOrder.getQuantity() != quantity
                    || !("OPEN".equalsIgnoreCase(brokerOrder.getStatus())
                        || "TRIGGER PENDING".equalsIgnoreCase(brokerOrder.getStatus()))) {
                log.warn("[HoldingsSL] Cannot bootstrap trailing state from broker order symbol={} orderId={}",
                        position.getSymbol(), orderId);
                return;
            }
            position.setHoldingsSlTriggerPrice(brokerOrder.getTriggerPrice());
            position.setHoldingsSlLimitPrice(brokerOrder.getPrice());
            position.setHoldingsSlHighWaterMark(ltp);
            position.setHoldingsSlLastTrailReference(ltp);
            positionManager.updatePosition(position);
            log.info("[HoldingsSL] Bootstrapped trailing state from broker order symbol={} orderId={} hwm={} trigger={} limit={}",
                    position.getSymbol(), orderId, ltp, brokerOrder.getTriggerPrice(), brokerOrder.getPrice());
            return;
        }

        double highWater = Math.max(position.getHoldingsSlHighWaterMark(), ltp);
        if (highWater > position.getHoldingsSlHighWaterMark()) {
            position.setHoldingsSlHighWaterMark(highWater);
            positionManager.updatePosition(position);
        }

        double reference = position.getHoldingsSlLastTrailReference();
        if (highWater < reference * (1.0 + TRAIL_STEP)) return;

        double newTrigger = floorToTick(highWater * (1.0 - STOP_DISTANCE), tick);
        double newLimit = roundToTick(newTrigger - tick, tick);
        // Tick rounding can collapse a 0.1% move to the same price. Wait for a
        // sufficiently large HWM advance; do not reset the reference prematurely.
        if (newTrigger <= position.getHoldingsSlTriggerPrice()
                || newLimit <= position.getHoldingsSlLimitPrice()
                || newTrigger <= newLimit || newLimit <= 0) return;

        double oldTrigger = position.getHoldingsSlTriggerPrice();
        double oldLimit = position.getHoldingsSlLimitPrice();
        boolean modifiedAndConfirmed = brokerOrderRouter.modifyStopLossSellIfHigher(
                position, orderId, newTrigger, newLimit, quantity);
        if (!modifiedAndConfirmed) {
            log.warn("[HoldingsSL] SL amendment not broker-confirmed; retaining old trail reference symbol={} orderId={} requestedTrigger={} requestedLimit={}",
                    position.getSymbol(), orderId, newTrigger, newLimit);
            return;
        }

        position.setHoldingsSlLastTrailReference(highWater);
        position.setHoldingsSlTriggerPrice(newTrigger);
        position.setHoldingsSlLimitPrice(newLimit);
        positionManager.updatePosition(position);
        log.info("[HoldingsSL] SL-LIMIT trailed symbol={} orderId={} hwm={} oldTrigger={} newTrigger={} oldLimit={} newLimit={} trailStepPct=0.1",
                position.getSymbol(), orderId, highWater,
                oldTrigger, newTrigger, oldLimit, newLimit);
    }

    private static double floorToTick(double price, double tick) {
        return BigDecimal.valueOf(price).divide(BigDecimal.valueOf(tick), 0, RoundingMode.FLOOR)
                .multiply(BigDecimal.valueOf(tick)).setScale(2, RoundingMode.HALF_UP).doubleValue();
    }

    private static double roundToTick(double price, double tick) {
        return BigDecimal.valueOf(price).divide(BigDecimal.valueOf(tick), 0, RoundingMode.HALF_UP)
                .multiply(BigDecimal.valueOf(tick)).setScale(2, RoundingMode.HALF_UP).doubleValue();
    }
}
