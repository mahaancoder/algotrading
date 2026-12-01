package com.satyam.trading2.domain.service;

import com.satyam.trading2.datamodel.Instrument;
import com.satyam.trading2.datamodel.OrderRequest;
import com.satyam.trading2.datamodel.TradeSide;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Objects;

import static com.satyam.trading2.datamodel.Nifty500Stocks.Nifty500SymbolToInstrument;

@Service
@RequiredArgsConstructor
public class DefaultOrderSanitizer implements OrderSanitizer {

    @Override
    public OrderRequest sanitize(OrderRequest request) {
        Instrument instrument = Nifty500SymbolToInstrument.get(request.getSymbol());
//        sanitizeQuantity(request, instrument);
        sanitizePrice(request, instrument);
        validateOrder(request);
        return request;
    }

    private void sanitizeQuantity(OrderRequest request, Instrument instrument) {
        return;
/*        int lotSize = instrument.getLotSize();
//        if (lotSize > 1) {
//            int qty = request.getQuantity();
//            if (qty % lotSize != 0) {
//                int correctedQty = (qty / lotSize) * lotSize;
//                request.setQuantity(correctedQty);
//            }
   }
 */
    }

    private void sanitizePrice(OrderRequest request, Instrument instrument) {
        if (Objects.equals(request.getOrderType(), "MARKET")) return;
        if (instrument == null || instrument.getTickSize() <= 0) {
            throw new IllegalArgumentException("Missing valid instrument tick size for " + request.getSymbol());
        }
        double tick = instrument.getTickSize();
        if (request.getPrice() > 0) {
            double rounded = request.getSide() == TradeSide.BUY
                    ? Math.floor(request.getPrice() / tick) * tick
                    : Math.ceil(request.getPrice() / tick) * tick;
            request.setPrice(rounded);
        }
        // Kite validates SL trigger prices against the same instrument tick grid
        // as the limit price. Keep the trigger direction intact for SELL SL orders.
        if (request.getTriggerPrice() != null && request.getTriggerPrice() > 0) {
            double roundedTrigger = Math.ceil(request.getTriggerPrice() / tick) * tick;
            request.setTriggerPrice(roundedTrigger);
        }
    }

    private void validateOrder(OrderRequest request) {
        if (request.getQuantity() <= 0) throw new IllegalArgumentException("Invalid quantity");
        String type = request.getOrderType();
        if (("LIMIT".equals(type) || "SL".equals(type) || "SL-M".equals(type))
                && request.getPrice() <= 0 && !"SL-M".equals(type)) {
            throw new IllegalArgumentException("Invalid limit price");
        }
        if (("SL".equals(type) || "SL-M".equals(type))
                && (request.getTriggerPrice() == null || request.getTriggerPrice() <= 0)) {
            throw new IllegalArgumentException("Valid trigger price required for " + type);
        }
        if ("SL".equals(type) && request.getSide() == TradeSide.SELL
                && request.getPrice() >= request.getTriggerPrice()) {
            throw new IllegalArgumentException("SELL SL-LIMIT price must be below its trigger price");
        }
        if ("SL".equals(type) && request.getSide() == TradeSide.BUY
                && request.getPrice() <= request.getTriggerPrice()) {
            throw new IllegalArgumentException("BUY SL-LIMIT price must be above its trigger price");
        }
    }
}