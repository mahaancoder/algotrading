package com.satyam.trading2.scheduler;

import com.satyam.trading2.datamodel.Instrument;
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

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;

/**
 * Holdings-only protective exit manager.
 *
 * Once LTP is more than 0.5% above the blended buy price, submits a broker-native
 * SELL SL-LIMIT with a trigger 0.35% below the activation-time LTP and a limit one tick
 * below that trigger. MIS positions continue to use their ordinary LIMIT exits.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class HoldingsStopLossScheduler {
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private static final double ACTIVATION_GAIN = 0.005;
    private static final double STOP_DISTANCE = 0.0035;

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
            // Never allow the old fixed target / quick-exit order to overlap with
            // the protective SL-LIMIT. Cancellation must be broker-confirmed zero-fill.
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

            // An existing protective order owns the holding exit. Never duplicate it.
            if (position.getStopLossOrderId() != null
                    && !position.getStopLossOrderId().trim().isEmpty()) return;

            // Only brokers that explicitly advertise SELL SL-LIMIT are eligible.
            if (!brokerOrderRouter.supportsSellStopLossLimit(position)) return;

            double ltp = LatestPriceHelper.getLatestPrice(symbol);
            if (!Double.isFinite(ltp) || ltp <= buyPrice * (1.0 + ACTIVATION_GAIN)) return;

            Instrument instrument = Nifty500Stocks.Nifty500SymbolToInstrument.get(symbol.toUpperCase(java.util.Locale.ROOT));
            if (instrument == null || !Double.isFinite(instrument.getTickSize()) || instrument.getTickSize() <= 0) {
                log.warn("[HoldingsSL] Missing valid instrument tick size for {}; no order submitted", symbol);
                return;
            }
            double tick = instrument.getTickSize();
            double trigger = floorToTick(ltp * (1.0 - STOP_DISTANCE), tick);
            double limit = roundToTick(trigger - tick, tick);
            if (trigger <= limit || limit <= 0 || trigger >= ltp) {
                log.warn("[HoldingsSL] Invalid/stale SL prices for {} ltp={} trigger={} limit={}",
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
            positionManager.updatePosition(position);
            log.info("[HoldingsSL] Protective SL-LIMIT placed symbol={} qty={} buy={} ltp={} trigger={} limit={} orderId={}",
                    symbol, quantity, buyPrice, ltp, trigger, limit, orderId);
        }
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
