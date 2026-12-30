package com.satyam.trading2.broker;

import com.fasterxml.jackson.databind.JsonNode;
import com.satyam.trading2.broker.model.BrokerFunds;
import com.satyam.trading2.broker.model.BrokerOrderResponse;
import com.satyam.trading2.broker.model.BrokerOrderStatus;
import com.satyam.trading2.broker.model.OrderRequest;
import com.satyam.trading2.order.SellOrderAuthorizationContext;
import com.satyam.trading2.broker.model.OrderType;
import com.satyam.trading2.broker.model.ProductType;
import com.satyam.trading2.broker.model.TransactionType;
import com.satyam.trading2.broker.ws.BrokerOrderEventListener;
import com.satyam.trading2.broker.ws.FlattradeOrderWebSocketClient;
import com.satyam.trading2.config.FlattradeConfig;
import com.satyam.trading2.datamodel.PendingOrder;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.TradeSide;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.order.PendingOrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;


import java.util.HashMap;
import java.util.List;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Flattrade (Finvasia) execution broker — Group 2.
 *
 * REST format: POST application/x-www-form-urlencoded with
 *   jData=<JSON payload>&jKey=<accessToken>
 * Flattrade returns HTTP 200 for both accepted and rejected orders — always
 * check the "stat" field ("Ok" / "Not_Ok") before trusting "norenordno".
 *
 * Symbol mapping: our system uses Kite-style symbols (e.g. "RELIANCE").
 * Flattrade uses "<SYMBOL>-EQ" for NSE equity. toFlattradeSymbol() appends "-EQ".
 *
 * Product mapping: DELIVERY→"C" (CNC), INTRADAY→"I" (MIS), MARGIN→"M" (NRML).
 * Order type mapping: LIMIT→"LMT". Flattrade rejects MKT orders.
 *
 * Activated only when broker.flattrade.enabled=true.
 * Flattrade is EXECUTION-ONLY — market data always comes from Kite.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(name = "broker.flattrade.enabled", havingValue = "true")
public class FlattradeBroker extends AbstractRestBroker {
    @org.springframework.beans.factory.annotation.Autowired
    private org.springframework.core.env.Environment environment;


    private final FlattradeConfig flattradeConfig;
    private final BrokerOrderEventProcessor brokerOrderEventProcessor;
    private final PositionManager positionManager;

    // Field-injected (no cycle: PendingOrderRepository has no broker deps) so the
    // reconcile safety net can persist the recovered target SELL for fill matching.
    @Autowired
    private PendingOrderRepository pendingOrderRepository;

    // PositionBook carries no strategy, so a reconciled-in position uses this default.
    private static final String DEFAULT_STRATEGY = "Dip-Accumulator-Momentum";

    // WebSocket client for order updates — created on startOrderUpdates()
    private volatile FlattradeOrderWebSocketClient wsClient;

    // ─────────────────────────────────────────────────────────────────────
    // Identity
    // ─────────────────────────────────────────────────────────────────────

    @Override
    public String getBrokerName() { return "FLATTRADE"; }

    @Override
    public ExecutionRoute getRoute() { return ExecutionRoute.FLATTRADE; }

    // ─────────────────────────────────────────────────────────────────────
    // placeOrder — POST /PlaceOrder
    // ─────────────────────────────────────────────────────────────────────

    private String unsupportedOrderReason(OrderRequest request) {
        if (request == null || request.getOrderType() == null) return "Order request/type is required";
        if (request.getOrderType() == OrderType.MARKET
                || request.getOrderType() == OrderType.STOP_LOSS_MARKET) {
            return "FlatTrade Pi API supports LIMIT and STOP-LOSS LIMIT only; MARKET and SL-MARKET are not supported";
        }
        if (request.getOrderType() != OrderType.LIMIT && request.getOrderType() != OrderType.STOP_LOSS) {
            return "Unsupported FlatTrade order type: " + request.getOrderType();
        }
        if (request.getOrderType() == OrderType.STOP_LOSS
                && (request.getTriggerPrice() == null || request.getTriggerPrice() <= 0)) {
            return "STOP-LOSS LIMIT requires a positive trigger price";
        }
        return null;
    }

    @Override
    public BrokerOrderResponse placeOrder(OrderRequest request) {
        String unsupported = unsupportedOrderReason(request);
        if (unsupported != null) {
            return BrokerOrderResponse.builder().brokerName(getBrokerName())
                    .accepted(false).rejectionReason(unsupported).build();
        }
        if (request != null && request.getTransactionType() == TransactionType.SELL
                && !SellOrderAuthorizationContext.isAuthorized()) {
            log.error("[FlattradeBroker] Refusing direct SELL submission outside BrokerOrderRouter; "
                    + "all SELLs must pass broker inventory and reservation checks.");
            return BrokerOrderResponse.builder()
                    .brokerName(getBrokerName())
                    .accepted(false)
                    .rejectionReason("SELL requires BrokerOrderRouter inventory/reservation authorization")
                    .build();
        }
        if (!flattradeConfig.isAuthenticated()) {
            return BrokerOrderResponse.builder()
                    .brokerName(getBrokerName())
                    .accepted(false)
                    .rejectionReason("Flattrade not authenticated — no access token")
                    .build();
        }

        try {
            // Build the jData payload per Flattrade PlaceOrder spec
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("actid", flattradeConfig.getActid());
            payload.put("exch", request.getExchange() != null ? request.getExchange() : "NSE");
            payload.put("tsym", toFlattradeSymbol(request.getSymbol()));
            payload.put("qty", String.valueOf(request.getQuantity()));
            payload.put("dscqty", "0");
            // Snap limit price to tick size (same as the Kite path) so Flattrade
            // doesn't reject with "price is not a multiple of tick size".
            boolean isBuy = request.getTransactionType() == TransactionType.BUY;
            String prc = (request.getOrderType() == OrderType.MARKET)
                    ? String.valueOf(request.getPrice())
                    : toTickPrice(request.getSymbol(), request.getPrice(), isBuy);
            payload.put("prc", prc);
            payload.put("prd", toFlattradeProduct(request.getProductType()));
            payload.put("prctyp", toFlattradeOrderType(request.getOrderType()));
            payload.put("trantype", toFlattradeTranType(request.getTransactionType()));
            payload.put("ret", "DAY");
            payload.put("ordersource", "API");
            // remarks = strategy/signalId for reconciliation
            String remarks = request.getStrategyId() != null ? request.getStrategyId() : "";
            if (request.getSignalId() != null) {
                remarks = remarks + "/" + request.getSignalId();
            }
            if (remarks.length() > 100) remarks = remarks.substring(0, 100);
            payload.put("remarks", remarks);

            // SL-LMT orders need a trigger price
            if (request.getOrderType() == OrderType.STOP_LOSS
                    || request.getOrderType() == OrderType.STOP_LOSS_MARKET) {
                if (request.getTriggerPrice() != null) {
                    payload.put("trgprc",
                            toTickPriceNearest(request.getSymbol(), request.getTriggerPrice()));
                }
            }

            String jData = objectMapper.writeValueAsString(payload);
            String body = norenBody(jData);

            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "PlaceOrder", body);
            String stat = textOr(resp, "stat", "");
            String raw = resp.toString();

            if ("Ok".equals(stat)) {
                String norenordno = textOr(resp, "norenordno", null);
                log.info("[FlattradeBroker] Order placed: {} {} {} qty={} → norenordno={}",
                        request.getTransactionType(), request.getSymbol(),
                        request.getPrice(), request.getQuantity(), norenordno);
                return BrokerOrderResponse.builder()
                        .brokerName(getBrokerName())
                        .brokerOrderId(norenordno)
                        .accepted(true)
                        .rawResponse(raw)
                        .build();
            } else {
                String emsg = textOr(resp, "emsg", "Unknown rejection");
                log.warn("[FlattradeBroker] Order rejected: {} {} → {}", request.getSymbol(),
                        request.getTransactionType(), emsg);
                return BrokerOrderResponse.builder()
                        .brokerName(getBrokerName())
                        .accepted(false)
                        .rejectionReason(emsg)
                        .rawResponse(raw)
                        .build();
            }
        } catch (Exception e) {
            log.error("[FlattradeBroker] placeOrder exception: {} {}", request.getSymbol(), e.getMessage(), e);
            return BrokerOrderResponse.builder()
                    .brokerName(getBrokerName())
                    .accepted(false)
                    .rejectionReason("Exception: " + e.getMessage())
                    .build();
        }
    }

    @Override
    public boolean supportsSellStopLossLimit() {
        return true;
    }

    // ─────────────────────────────────────────────────────────────────────
    // cancelOrder — POST /CancelOrder
    // ─────────────────────────────────────────────────────────────────────

    @Override
    public void cancelOrder(String brokerOrderId) {
        if (!flattradeConfig.isAuthenticated()) {
            log.warn("[FlattradeBroker] cancelOrder skipped — not authenticated. orderId={}", brokerOrderId);
            return;
        }
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("norenordno", brokerOrderId);

            String jData = objectMapper.writeValueAsString(payload);
            String body = norenBody(jData);

            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "CancelOrder", body);
            String stat = textOr(resp, "stat", "");
            if ("Ok".equals(stat)) {
                log.info("[FlattradeBroker] Order cancelled: {}", brokerOrderId);
            } else {
                log.warn("[FlattradeBroker] Cancel failed: {} → {}", brokerOrderId, textOr(resp, "emsg", ""));
            }
        } catch (Exception e) {
            log.error("[FlattradeBroker] cancelOrder exception: {} {}", brokerOrderId, e.getMessage(), e);
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // modifyOrder — POST /ModifyOrder
    // ─────────────────────────────────────────────────────────────────────

    @Override
    public void modifyOrder(String brokerOrderId, OrderRequest request) {
        if (request != null && request.getTransactionType() == TransactionType.SELL
                && !SellOrderAuthorizationContext.isAuthorized()) {
            log.error("[FlattradeBroker] Refusing direct SELL modification outside BrokerOrderRouter.");
            return;
        }
        String unsupported = unsupportedOrderReason(request);
        if (unsupported != null) {
            log.warn("[FlattradeBroker] Refusing unsupported modify: {}", unsupported);
            return;
        }
        if (!flattradeConfig.isAuthenticated()) {
            log.warn("[FlattradeBroker] modifyOrder skipped — not authenticated. orderId={}", brokerOrderId);
            return;
        }
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("actid", flattradeConfig.getActid());
            payload.put("norenordno", brokerOrderId);
            payload.put("exch", request.getExchange() != null ? request.getExchange() : "NSE");
            payload.put("tsym", toFlattradeSymbol(request.getSymbol()));
            payload.put("qty", String.valueOf(request.getQuantity()));
            // Snap modified limit price to tick size (see placeOrder).
            String mprc = (request.getOrderType() == OrderType.MARKET)
                    ? String.valueOf(request.getPrice())
                    : toTickPrice(request.getSymbol(), request.getPrice(),
                            request.getTransactionType() == TransactionType.BUY);
            payload.put("prc", mprc);
            payload.put("prctyp", toFlattradeOrderType(request.getOrderType()));
            if (request.getOrderType() == OrderType.STOP_LOSS) {
                payload.put("trgprc", toTickPriceNearest(request.getSymbol(), request.getTriggerPrice()));
            }
            payload.put("ret", "DAY");

            String jData = objectMapper.writeValueAsString(payload);
            String body = norenBody(jData);

            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "ModifyOrder", body);
            String stat = textOr(resp, "stat", "");
            if ("Ok".equals(stat)) {
                log.info("[FlattradeBroker] Order modified: {}", brokerOrderId);
            } else {
                log.warn("[FlattradeBroker] Modify failed: {} → {}", brokerOrderId, textOr(resp, "emsg", ""));
            }
        } catch (Exception e) {
            log.error("[FlattradeBroker] modifyOrder exception: {} {}", brokerOrderId, e.getMessage(), e);
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // getOrderStatus — POST /SingleOrdStatus
    // ─────────────────────────────────────────────────────────────────────

    @Override
    public BrokerOrderStatus getOrderStatus(String brokerOrderId) {
        if (!flattradeConfig.isAuthenticated()) {
            log.warn("[FlattradeBroker] getOrderStatus skipped — not authenticated. orderId={}", brokerOrderId);
            return null;
        }
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("norenordno", brokerOrderId);

            String jData = objectMapper.writeValueAsString(payload);
            String body = norenBody(jData);

            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "SingleOrdStatus", body);
            String stat = textOr(resp, "stat", "");
            if ("Not_Ok".equals(stat)) {
                log.warn("[FlattradeBroker] getOrderStatus failed: {} → {}", brokerOrderId, textOr(resp, "emsg", ""));
                return null;
            }
            // Flattrade order status field: "OPEN", "PENDING", "COMPLETE", "REJECTED", "CANCELLED"
            return mapFlattradeStatus(textOr(resp, "status", ""));
        } catch (Exception e) {
            log.error("[FlattradeBroker] getOrderStatus exception: {} {}", brokerOrderId, e.getMessage(), e);
            return null;
        }
    }

    @Override
    public Integer getOrderFilledQuantity(String brokerOrderId) {
        if (!flattradeConfig.isAuthenticated()) return null;
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("norenordno", brokerOrderId);
            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "SingleOrdStatus",
                    norenBody(objectMapper.writeValueAsString(payload)));
            if ("Not_Ok".equals(textOr(resp, "stat", ""))) return null;
            for (String field : new String[]{"fillshares", "filled_quantity", "filled_qty", "flqty"}) {
                JsonNode value = resp.get(field);
                if (value != null && !value.isNull()) {
                    try {
                        return (int) Math.round(Double.parseDouble(value.asText().trim()));
                    } catch (NumberFormatException ignored) {
                        return null;
                    }
                }
            }
            return null;
        } catch (Exception e) {
            log.warn("[FlattradeBroker] Unable to verify filled quantity for {}: {}",
                    brokerOrderId, e.getMessage());
            return null;
        }
    }

    @Override
    public Double getOrderAveragePrice(String brokerOrderId) {
        if (!flattradeConfig.isAuthenticated()) return null;
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("norenordno", brokerOrderId);
            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "SingleOrdStatus",
                    norenBody(objectMapper.writeValueAsString(payload)));
            if ("Not_Ok".equals(textOr(resp, "stat", ""))) return null;
            for (String field : new String[]{"avgprc", "average_price", "avg_price", "averagePrice"}) {
                double value = doubleOr(resp, field, -1);
                if (value > 0) return value;
            }
            return null;
        } catch (Exception e) {
            log.warn("[FlattradeBroker] Unable to verify average fill price for {}: {}",
                    brokerOrderId, e.getMessage());
            return null;
        }
    }

    @Override
    public List<com.satyam.trading2.broker.model.BrokerOrderSnapshot> getOrderBookSnapshot() {
        if (!flattradeConfig.isAuthenticated()) return null;
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            String body = norenBody(objectMapper.writeValueAsString(payload));
            JsonNode rows = postFlattrade(flattradeConfig.getBaseUrl() + "OrderBook", body, SLOW_REQUEST_TIMEOUT_MS);
            if (rows == null || !rows.isArray()) return null;
            List<com.satyam.trading2.broker.model.BrokerOrderSnapshot> result = new java.util.ArrayList<>();
            for (JsonNode row : rows) {
                String id = textOr(row, "norenordno", null);
                if (id == null || id.trim().isEmpty()) return null;
                String side = textOr(row, "trantype", "");
                String product = textOr(row, "prd", "");
                String status = textOr(row, "status", "");
                if ("REJECT".equalsIgnoreCase(status)) status = "REJECTED";
                if ("CANCELED".equalsIgnoreCase(status)) status = "CANCELLED";
                String timestamp = textOr(row, "ordenttm",
                        textOr(row, "norentm", textOr(row, "exch_tm", null)));
                Integer filled = null;
                String filledText = textOr(row, "fillshares", null);
                if (filledText != null) {
                    try { filled = (int) Math.round(Double.parseDouble(filledText)); }
                    catch (NumberFormatException e) { return null; }
                }
                result.add(com.satyam.trading2.broker.model.BrokerOrderSnapshot.builder()
                        .orderId(id)
                        .transactionType("B".equalsIgnoreCase(side) ? "BUY"
                                : "S".equalsIgnoreCase(side) ? "SELL" : side)
                        .product("I".equalsIgnoreCase(product) ? "MIS" : product)
                        .status(status)
                        .orderTimestamp(timestamp)
                        .filledQuantity(filled)
                        .build());
            }
            return result;
        } catch (Exception e) {
            log.warn("[FlattradeBroker] Order book snapshot unavailable: {}", e.getMessage());
            return null;
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // getFunds — POST /Limits
    // ─────────────────────────────────────────────────────────────────────

    /**
     * Fresh sellable inventory from Flattrade. Null indicates an unauthoritative
     * response; a valid response with no matching row is a confirmed zero.
     * Holdings use the same sellable-quantity calculation as the portfolio sync.
     */
    @Override
    public Integer getNetSellableQuantity(String symbol, boolean holding) {
        if (symbol == null || symbol.trim().isEmpty() || !flattradeConfig.isAuthenticated()) return null;
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("actid", flattradeConfig.getActid());
            if (holding) {
                payload.put("prd", "C");
                JsonNode rows = postFlattrade(flattradeConfig.getBaseUrl() + "Holdings",
                        norenBody(objectMapper.writeValueAsString(payload)), SLOW_REQUEST_TIMEOUT_MS);
                if (!rows.isArray()) return null;
                for (JsonNode row : rows) {
                    if ("Not_Ok".equalsIgnoreCase(textOr(row, "stat", "Ok"))) return null;
                    String tsym = nseTradingSymbol(row.get("exch_tsym"));
                    if (tsym == null || !symbol.equalsIgnoreCase(fromFlattradeSymbol(tsym))) continue;
                    int holdQty = strictInt(row, "holdqty");
                    int dpQty = strictInt(row, "dpqty");
                    int npoadQty = strictInt(row, "npoadqty");
                    int benQty = strictInt(row, "benqty");
                    int unplgdQty = strictInt(row, "unplgdqty");
                    int brkcolQty = strictInt(row, "brkcolqty");
                    int btstQty = strictInt(row, "btstqty");
                    int usedQty = strictInt(row, "usedqty");
                    if (holdQty < 0 || dpQty < 0 || npoadQty < 0 || benQty < 0
                            || unplgdQty < 0 || brkcolQty < 0 || btstQty < 0 || usedQty < 0) return null;
                    // Flattrade's documented salable quantity is:
                    // btstqty + holdqty + unplgdqty + benqty + dpqty - usedqty.
                    // Do not include brkcolqty (collateral is not directly sellable)
                    // or substitute max(npoadqty, dpqty), which is for valuation.
                    return Math.max(0, holdQty + unplgdQty + benQty + dpQty + btstQty - usedQty);
                }
                return 0;
            }

            JsonNode rows = postFlattrade(flattradeConfig.getBaseUrl() + "PositionBook",
                    norenBody(objectMapper.writeValueAsString(payload)));
            if (!rows.isArray()) return null;
            for (JsonNode row : rows) {
                String tsym = textOr(row, "tsym", null);
                if (tsym == null || !symbol.equalsIgnoreCase(fromFlattradeSymbol(tsym))) continue;
                if (!"I".equalsIgnoreCase(textOr(row, "prd", ""))) continue;
                int qty = strictInt(row, "netqty");
                if (qty == Integer.MIN_VALUE) return null;
                return Math.max(0, qty);
            }
            return 0;
        } catch (Exception e) {
            log.warn("[FlattradeBroker] Unable to confirm sellable inventory for {}: {}",
                    symbol, e.getMessage());
            return null;
        }
    }

    /** Strict integer parser: malformed/missing values must not become zero. */
    private int strictInt(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        if (value == null || value.isNull()) return Integer.MIN_VALUE;
        try {
            return (int) Math.round(Double.parseDouble(value.asText().trim()));
        } catch (Exception e) {
            return Integer.MIN_VALUE;
        }
    }

    @Override
    public BrokerFunds getFunds() {
        if (!flattradeConfig.isAuthenticated()) {
            System.out.println("⚠️ [FlattradeBroker] getFunds skipped — not authenticated (no jKey set)");
            return BrokerFunds.builder()
                    .brokerName(getBrokerName())
                    .availableMargin(0).usedMargin(0).freeCash(0)
                    .build();
        }
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("actid", flattradeConfig.getActid());

            String jData = objectMapper.writeValueAsString(payload);
            String body = norenBody(jData);

            JsonNode resp = postFlattrade(flattradeConfig.getBaseUrl() + "Limits", body, SLOW_REQUEST_TIMEOUT_MS);
            // Diagnostic: print the raw Limits response so a ₹0 dashboard can be
            // traced to an API error vs. a field-name mismatch (does NOT include
            // the jKey — only the balance payload).
            System.out.println("🔍 [FlattradeBroker] /Limits raw response → " + resp);
            String stat = textOr(resp, "stat", "");
            if ("Not_Ok".equals(stat)) {
                System.out.println("⚠️ [FlattradeBroker] getFunds failed: " + textOr(resp, "emsg", ""));
                return BrokerFunds.builder()
                        .brokerName(getBrokerName())
                        .availableMargin(0).usedMargin(0).freeCash(0)
                        .build();
            }
            // Noren /Limits balance model: funds can arrive via several credit
            // fields (an account that deposited today shows the amount under
            // 'payin', not 'cash'), so summing only 'cash' wrongly reads ₹0.
            //   credit    = cash + payin + brkcollamt   (available capital in)
            //   debit     = marginused + payout          (consumed / withdrawn)
            //   available = credit - debit               (net deployable)
            double cash = doubleOr(resp, "cash", 0);
            double payin = doubleOr(resp, "payin", 0);
            double collateral = doubleOr(resp, "brkcollamt", 0);
            double payout = doubleOr(resp, "payout", 0);
            double marginUsed = doubleOr(resp, "marginused", 0);

            double credit = cash + payin + collateral;
            double available = credit - marginUsed + payout;
            if (available < 0) available = 0;

            if (credit == 0) {
                System.out.println("⚠️ [FlattradeBroker] getFunds: no credit (cash/payin/brkcollamt all 0) — "
                        + "check field mapping against response above (stat=" + stat + ")");
            }

            return BrokerFunds.builder()
                    .brokerName(getBrokerName())
                    .availableMargin(available)
                    .usedMargin(marginUsed)
                    .freeCash(available)
                    .build();
        } catch (Exception e) {
            System.out.println("❌ [FlattradeBroker] getFunds exception: " + e.getMessage());
            log.error("[FlattradeBroker] getFunds exception: {}", e.getMessage(), e);
            return BrokerFunds.builder()
                    .brokerName(getBrokerName())
                    .availableMargin(0).usedMargin(0).freeCash(0)
                    .build();
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // startOrderUpdates / stopOrderUpdates — WebSocket (stub for now)
    // ─────────────────────────────────────────────────────────────────────

    @Override
    public void startOrderUpdates() {
        if (!flattradeConfig.isAuthenticated()) {
            log.warn("[FlattradeBroker] startOrderUpdates skipped — not authenticated");
            return;
        }
        if (wsClient != null && wsClient.isRunning()) {
            log.info("[FlattradeBroker] Order updates already running");
            return;
        }
        log.info("[FlattradeBroker] startOrderUpdates — connecting Flattrade order WebSocket to {}",
                flattradeConfig.getWsUrl());

        // Listener: route each BrokerOrderEvent through the broker-neutral processor
        BrokerOrderEventListener listener = event -> {
            try {
                brokerOrderEventProcessor.process(event);
            } catch (Exception e) {
                log.error("[FlattradeBroker] Error processing order event: {}", e.getMessage(), e);
            }
        };

        wsClient = new FlattradeOrderWebSocketClient(flattradeConfig, listener);
        wsClient.start();
    }

    @Override
    public void stopOrderUpdates() {
        log.info("[FlattradeBroker] stopOrderUpdates — disconnecting Flattrade order WebSocket");
        if (wsClient != null) {
            wsClient.stop();
            wsClient = null;
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // reconcileOrders — POST /PositionBook + /OrderBook
    // ─────────────────────────────────────────────────────────────────────

    /**
     * Fetch only demat holdings for the 9:05 target pass. Validate the complete
     * response before mutating PositionManager; malformed rows fail the snapshot.
     */
    @Override
    public boolean refreshHoldingsForTargetScheduler() {
        if (!flattradeConfig.isAuthenticated()) {
            log.warn("[FlattradeBroker] Morning holdings refresh skipped — not authenticated");
            return false;
        }
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("uid", flattradeConfig.getUserId());
            payload.put("actid", flattradeConfig.getActid());
            payload.put("prd", "C");
            String jData = objectMapper.writeValueAsString(payload);
            JsonNode response = postFlattrade(flattradeConfig.getBaseUrl() + "Holdings",
                    norenBody(jData), SLOW_REQUEST_TIMEOUT_MS);
            if (response == null || !response.isArray()) {
                log.error("[FlattradeBroker] Morning holdings refresh failed: /Holdings response is not an array: {}",
                        response);
                return false;
            }
            for (JsonNode row : response) {
                if ("Not_Ok".equalsIgnoreCase(textOr(row, "stat", "Ok"))) return false;
                String tsym = nseTradingSymbol(row.get("exch_tsym"));
                if (tsym == null) {
                    log.error("[FlattradeBroker] Morning holdings row has no NSE trading symbol: {}", row);
                    return false;
                }
                String[] fields = {"holdqty", "dpqty", "npoadqty", "benqty",
                        "unplgdqty", "brkcolqty", "btstqty", "usedqty"};
                for (String field : fields) {
                    if (strictInt(row, field) < 0) {
                        log.error("[FlattradeBroker] Morning holdings row {} has invalid field {}",
                                tsym, field);
                        return false;
                    }
                }
                int sellableQty = Math.max(0, strictInt(row, "holdqty")
                        + strictInt(row, "unplgdqty") + strictInt(row, "benqty")
                        + strictInt(row, "dpqty") + strictInt(row, "btstqty")
                        - strictInt(row, "usedqty"));
                if (sellableQty > 0 && parseDoubleSafe(textOr(row, "upldprc", "0")) <= 0) {
                    log.error("[FlattradeBroker] Morning holdings row {} has sellable quantity but invalid upldprc",
                            tsym);
                    return false;
                }
            }
            if (!syncHoldingsIntoManager(response)) return false;
            Set<String> snapshotSymbols = new HashSet<>();
            for (JsonNode row : response) {
                String tsym = nseTradingSymbol(row.get("exch_tsym"));
                snapshotSymbols.add(fromFlattradeSymbol(tsym).trim().toUpperCase());
            }
            // Remove stale local holdings only after the entire broker snapshot
            // has passed validation and was applied successfully.
            for (Position tracked : positionManager.getAllHoldings()) {
                if (tracked != null && "FLATTRADE".equals(tracked.getBroker())
                        && !snapshotSymbols.contains(tracked.getSymbol().trim().toUpperCase())) {
                    positionManager.removePosition(tracked.getSymbol(), tracked.getStrategy(), "FLATTRADE");
                }
            }
            log.info("[FlattradeBroker] Morning holdings refresh successful: {} rows", response.size());
            return true;
        } catch (Exception e) {
            log.error("[FlattradeBroker] Morning holdings refresh failed: {}", e.getMessage(), e);
            return false;
        }
    }

    @Override
    public void reconcileOrders() {
        if (!flattradeConfig.isAuthenticated()) {
            log.warn("[FlattradeBroker] reconcileOrders skipped — not authenticated");
            return;
        }
        log.info("[FlattradeBroker] reconcileOrders — fetching positions + order book from Flattrade");
        try {
            // 1. Fetch positions (POST /PositionBook)
            Map<String, String> posPayload = new HashMap<>();
            posPayload.put("uid", flattradeConfig.getUserId());
            posPayload.put("actid", flattradeConfig.getActid());
            String posJData = objectMapper.writeValueAsString(posPayload);
            String posBody = norenBody(posJData);

            JsonNode posResp = postFlattrade(flattradeConfig.getBaseUrl() + "PositionBook", posBody);
            if (posResp.isArray()) {
                log.info("[FlattradeBroker] Reconciliation: {} open positions from Flattrade", posResp.size());
                syncPositionsIntoManager(posResp);
            }

            // 2. Fetch order book (POST /OrderBook)
            Map<String, String> ordPayload = new HashMap<>();
            ordPayload.put("uid", flattradeConfig.getUserId());
            String ordJData = objectMapper.writeValueAsString(ordPayload);
            String ordBody = norenBody(ordJData);

            JsonNode ordResp = postFlattrade(flattradeConfig.getBaseUrl() + "OrderBook", ordBody);
            if (ordResp.isArray()) {
                log.info("[FlattradeBroker] Reconciliation: {} orders from Flattrade order book", ordResp.size());
                // TODO: match each order's norenordno against PendingOrderRepository
                // by (broker=FLATTRADE, brokerOrderId) and update status if drifted.
            }

            // 3. Fetch demat holdings (POST /Holdings) — settled CNC stock that does
            //    NOT appear in the intraday PositionBook. Needed so the morning
            //    HoldingsTargetSetScheduler can place targets for overnight Flattrade
            //    holdings.
            Map<String, String> holdPayload = new HashMap<>();
            holdPayload.put("uid", flattradeConfig.getUserId());
            holdPayload.put("actid", flattradeConfig.getActid());
            holdPayload.put("prd", "C"); // CNC / delivery holdings
            String holdJData = objectMapper.writeValueAsString(holdPayload);
            String holdBody = norenBody(holdJData);

            JsonNode holdResp = postFlattrade(flattradeConfig.getBaseUrl() + "Holdings", holdBody, SLOW_REQUEST_TIMEOUT_MS);
            if (holdResp.isArray()) {
                log.info("[FlattradeBroker] Reconciliation: {} demat holdings from Flattrade", holdResp.size());
                syncHoldingsIntoManager(holdResp);
            } else {
                // Non-array = error/empty payload (e.g. {"stat":"Not_Ok","emsg":...}).
                // Log it so a missing-holdings dashboard can be traced to an API error
                // rather than a silent skip (does NOT include the jKey).
                System.out.println("🔍 [FlattradeBroker] /Holdings non-array response → " + holdResp);
            }

            // Safety net: re-arm any missing intraday target sells. A buy fill can
            // arrive on the order-update WS before its PendingOrder is saved and be
            // dropped as unmatched, so onBuyCompleted never runs and no target sell
            // is placed. Recover here off the broker order book (source of truth).
            ensureTargetSellsForOpenPositions(ordResp);
        } catch (Exception e) {
            log.error("[FlattradeBroker] reconcileOrders exception: {}", e.getMessage(), e);
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // Target-sell safety net
    //
    // For every open FLATTRADE intraday position with no resting SELL in the broker
    // order book, place the standard MIS target (avg × time-window multiplier —
    // identical to OrderCompletionProcessor.onBuyCompleted). Any non-terminal SELL
    // for the symbol blocks a re-place so we never oversell.
    // ─────────────────────────────────────────────────────────────────────

    private void ensureTargetSellsForOpenPositions(JsonNode orderBook) {
        try {
            Set<String> symbolsWithOpenSell = new HashSet<>();
            if (orderBook != null && orderBook.isArray()) {
                for (JsonNode o : orderBook) {
                    if (!"S".equalsIgnoreCase(textOr(o, "trantype", ""))) continue;
                    String st = textOr(o, "status", "").toUpperCase();
                    boolean terminal = st.equals("COMPLETE") || st.equals("FILLED")
                            || st.equals("REJECTED") || st.equals("CANCELLED") || st.equals("CANCELED");
                    if (!terminal) {
                        String sym = fromFlattradeSymbol(textOr(o, "tsym", null));
                        if (sym != null) symbolsWithOpenSell.add(sym);
                    }
                }
            }

            for (Position pos : positionManager.getAllIntradayPositions()) {
                if (pos == null || !"FLATTRADE".equals(pos.getBroker())) continue;
                if (com.satyam.trading2.service.MomentumTrailingPolicy.isLivePolicyReady(
                        pos, pendingOrderRepository, environment, supportsSellStopLossLimit())) continue;
                if (pos.getTotalQuantity() <= 0) continue;
                if (symbolsWithOpenSell.contains(pos.getSymbol())) {
                    continue; // already has a resting target sell — nothing to recover
                }
                placeRecoveredTargetSell(pos);
            }
        } catch (Exception e) {
            log.warn("[FlattradeBroker] ensureTargetSells failed: {}", e.getMessage());
        }
    }

    /** Place the MIS target SELL for a position that lost its target, then persist
     *  a broker-tagged SELL PendingOrder so the eventual fill is matched. */
    private void placeRecoveredTargetSell(Position pos) {
        String symbol = pos.getSymbol();
        int qty = pos.getTotalQuantity();
        double target = com.satyam.trading2.helpers.TargetMultiplierHelper
                .calculateTargetPrice(pos.getAveragePrice(), false);

        if (!com.satyam.trading2.helpers.CircuitLimitChecker
                .isSpecificTargetWithinCircuitLimits(symbol, target)) {
            log.warn("[FlattradeBroker] Recover target SKIPPED for {} — target ₹{} hits upper circuit",
                    symbol, String.format("%.2f", target));
            return;
        }

        OrderRequest req = OrderRequest.builder()
                .symbol(symbol)
                .exchange("NSE")
                .transactionType(TransactionType.SELL)
                .orderType(OrderType.LIMIT)
                .quantity(qty)
                .price(target)
                .productType(ProductType.INTRADAY)
                .strategyId(pos.getStrategy())
                .build();

        log.info("[FlattradeBroker] Recover target: placing SELL {} qty={} @ ₹{}",
                symbol, qty, String.format("%.2f", target));
        BrokerOrderResponse resp = placeOrder(req);
        if (resp != null && resp.isAccepted() && resp.getBrokerOrderId() != null) {
            String orderId = resp.getBrokerOrderId();
            pos.setTargetOrderId(orderId);
            pos.setTargetPlaced(true);
            positionManager.updatePosition(pos);
            try {
                PendingOrder po = pendingOrderRepository.create(orderId, symbol, TradeSide.SELL,
                        pos.getStrategy(), qty, target, false, "FLATTRADE", ExecutionRoute.FLATTRADE, null);
                pendingOrderRepository.save(po);
            } catch (Exception e) {
                log.warn("[FlattradeBroker] Recover target: PendingOrder persist failed for {}: {}",
                        symbol, e.getMessage());
            }
            log.info("[FlattradeBroker] Recover target: SELL placed for {} id={}", symbol, orderId);
        } else {
            log.warn("[FlattradeBroker] Recover target: SELL REJECTED for {} ({})",
                    symbol, resp != null ? resp.getRejectionReason() : "null response");
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // Mapping helpers: our enums → Flattrade strings
    // ─────────────────────────────────────────────────────────────────────

    /** RELIANCE → RELIANCE-EQ (NSE equity convention). */
    private String toFlattradeSymbol(String kiteSymbol) {
        if (kiteSymbol == null) return null;
        return kiteSymbol.endsWith("-EQ") ? kiteSymbol : kiteSymbol + "-EQ";
    }

    private String toFlattradeProduct(ProductType productType) {
        if (productType == null) return "I"; // default MIS
        switch (productType) {
            case DELIVERY: return "C";  // CNC
            case MARGIN:   return "M";  // NRML
            case INTRADAY:
            default:       return "I";  // MIS
        }
    }

    private String toFlattradeOrderType(OrderType orderType) {
        if (orderType == null) return "LMT";
        switch (orderType) {
            case STOP_LOSS:
            case STOP_LOSS_MARKET:
                return "SL-LMT";
            case LIMIT:
            case MARKET:
            default:
                return "LMT"; // Flattrade rejects MKT — we send LMT always
        }
    }

    private String toFlattradeTranType(TransactionType tranType) {
        return tranType == TransactionType.SELL ? "S" : "B";
    }

    /** Flattrade status string → our BrokerOrderStatus enum. */
    private BrokerOrderStatus mapFlattradeStatus(String status) {
        if (status == null) return null;
        switch (status.toUpperCase()) {
            case "COMPLETE":
            case "FILLED":
                return BrokerOrderStatus.COMPLETE;
            case "REJECT":
            case "REJECTED":
                return BrokerOrderStatus.REJECTED;
            case "CANCELED":
            case "CANCELLED":
                return BrokerOrderStatus.CANCELLED;
            case "PARTIALLY_FILLED":
                return BrokerOrderStatus.PARTIALLY_FILLED;
            case "TRIGGER_PENDING":
            case "TRIGGER PENDING":
                return BrokerOrderStatus.TRIGGER_PENDING;
            case "OPEN":
            case "PENDING":
            case "PENDING_ALL":
            default:
                return BrokerOrderStatus.OPEN;
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // PositionBook → PositionManager sync (broker = FLATTRADE)
    // ─────────────────────────────────────────────────────────────────────

    /**
     * Sync Flattrade's PositionBook into PositionManager, keyed by broker=FLATTRADE.
     * Flattrade is the source of truth for qty/avg of its OWN positions. The
     * PositionBook carries no strategy, so an existing FLATTRADE position for the
     * symbol+type is updated in place; otherwise a new row is created with the
     * default strategy. A flat (netqty ≤ 0) line removes the tracked position.
     */
    private void syncPositionsIntoManager(JsonNode posResp) {
        for (JsonNode node : posResp) {
            try {
                String tsym = textOr(node, "tsym", null);
                if (tsym == null) continue;

                String symbol = fromFlattradeSymbol(tsym);
                int netQty = parseIntSafe(textOr(node, "netqty", "0"));
                double avg = parseDoubleSafe(textOr(node, "netavgprc", "0"));
                Position.PositionType type = fromFlattradeProduct(textOr(node, "prd", "I"));

                Position existing = findFlattradePosition(symbol, type);

                if (netQty <= 0) {
                    // Flat/closed at Flattrade — drop our row if we still track it.
                    if (existing != null) {
                        positionManager.removePosition(symbol, existing.getStrategy(), "FLATTRADE");
                        log.info("[FlattradeBroker] Reconcile: removed flat FLATTRADE position {} ({})",
                                symbol, existing.getStrategy());
                    }
                    continue;
                }

                if (existing != null) {
                    existing.setTotalQuantity(netQty);
                    existing.setAveragePrice(avg);
                    positionManager.updatePosition(existing);
                } else {
                    Position p = new Position(symbol, netQty, avg, 0, true,
                            DEFAULT_STRATEGY, null, null, null, type);
                    p.setBroker("FLATTRADE");
                    p.setExecutionRoute(ExecutionRoute.FLATTRADE);
                    positionManager.addPosition(p);
                    log.info("[FlattradeBroker] Reconcile: added FLATTRADE {} {} qty={} avg={}",
                            type, symbol, netQty, avg);
                }
            } catch (Exception e) {
                log.warn("[FlattradeBroker] Failed to sync a PositionBook row: {}", e.getMessage());
            }
        }
    }

    /**
     * Sync Flattrade's demat Holdings (POST /Holdings) into PositionManager as
     * HOLDING positions keyed by broker=FLATTRADE. Unlike PositionBook (intraday
     * day positions), Holdings carries the settled overnight demat stock that the
     * morning HoldingsTargetSetScheduler must place targets for.
     *
     * Sellable qty follows Flattrade's documented holding valuation quantity:
     *   holdqty + brkcolqty + unplgdqty + benqty + max(npoadqty, dpqty) + btstqty
     *   - usedqty          (usedqty = quantity already sold today)
     * A POA-free / DP-settled account reports "0" in holdqty and carries the real
     * quantity in dpqty/npoadqty, so summing only holdqty wrongly drops the holding
     * (which is why such Flattrade holdings never appeared on the dashboard). A
     * dually-listed scrip carries multiple exch_tsym entries; the NSE trading symbol
     * is used since our system is NSE Kite-symbol based. A row with no sellable qty
     * removes the tracked position.
     */
    private boolean syncHoldingsIntoManager(JsonNode holdResp) {
        for (JsonNode node : holdResp) {
            try {
                if ("Not_Ok".equalsIgnoreCase(textOr(node, "stat", "Ok"))) return false;

                String tsym = nseTradingSymbol(node.get("exch_tsym"));
                if (tsym == null) return false;

                String symbol = fromFlattradeSymbol(tsym);
                int holdQty = strictInt(node, "holdqty");
                int dpQty = strictInt(node, "dpqty");
                int npoadQty = strictInt(node, "npoadqty");
                int benQty = strictInt(node, "benqty");
                int unplgdQty = strictInt(node, "unplgdqty");
                int brkcolQty = strictInt(node, "brkcolqty");
                int btstQty = strictInt(node, "btstqty");
                int usedQty = strictInt(node, "usedqty");
                if (holdQty < 0 || dpQty < 0 || npoadQty < 0 || benQty < 0
                        || unplgdQty < 0 || brkcolQty < 0 || btstQty < 0 || usedQty < 0) {
                    List<String> invalidFields = new java.util.ArrayList<>();
                    if (holdQty < 0) invalidFields.add("holdqty");
                    if (dpQty < 0) invalidFields.add("dpqty");
                    if (npoadQty < 0) invalidFields.add("npoadqty");
                    if (benQty < 0) invalidFields.add("benqty");
                    if (unplgdQty < 0) invalidFields.add("unplgdqty");
                    if (brkcolQty < 0) invalidFields.add("brkcolqty");
                    if (btstQty < 0) invalidFields.add("btstqty");
                    if (usedQty < 0) invalidFields.add("usedqty");
                    List<String> responseKeys = new java.util.ArrayList<>();
                    node.fieldNames().forEachRemaining(responseKeys::add);
                    log.error("[FlattradeBroker] Cannot reconcile holding {}: missing/invalid fields={}, response keys={}. "
                                    + "Retaining any existing local holding; verify this payload against the broker's current Holdings schema.",
                            symbol, invalidFields, responseKeys);
                    return false;
                }
                // Use Flattrade's documented SALABLE formula, not its valuation
                // formula (which includes broker collateral and max(npoadqty, dpqty)).
                // This must match getNetSellableQuantity() exactly.
                int sellableQty = Math.max(0,
                        holdQty + unplgdQty + benQty + dpQty + btstQty - usedQty);
                double avg = parseDoubleSafe(textOr(node, "upldprc", "0"));

                Position existing = findFlattradePosition(symbol, Position.PositionType.HOLDING);

                if (sellableQty <= 0) {
                    // Nothing left to sell (fully used today) — drop our row if tracked.
                    if (existing != null) {
                        positionManager.removePosition(symbol, existing.getStrategy(), "FLATTRADE");
                        log.info("[FlattradeBroker] Reconcile: removed zero-qty FLATTRADE holding {} ({})",
                                symbol, existing.getStrategy());
                    }
                    continue;
                }

                if (existing != null) {
                    existing.setTotalQuantity(sellableQty);
                    existing.setAveragePrice(avg);
                    positionManager.updatePosition(existing);
                } else {
                    Position p = new Position(symbol, sellableQty, avg, 0, true,
                            DEFAULT_STRATEGY, null, null, null, Position.PositionType.HOLDING);
                    p.setBroker("FLATTRADE");
                    p.setExecutionRoute(ExecutionRoute.FLATTRADE);
                    positionManager.addPosition(p);
                    log.info("[FlattradeBroker] Reconcile: added FLATTRADE HOLDING {} qty={} avg={}",
                            symbol, sellableQty, avg);
                }
            } catch (Exception e) {
                log.warn("[FlattradeBroker] Failed to sync a Holdings row: {}", e.getMessage());
                return false;
            }
        }
        return true;
    }

    /** Pick the NSE trading symbol from a Flattrade exch_tsym array (fallback: first). */
    private String nseTradingSymbol(JsonNode exchTsym) {
        if (exchTsym == null || !exchTsym.isArray() || exchTsym.size() == 0) return null;
        for (JsonNode e : exchTsym) {
            if ("NSE".equalsIgnoreCase(textOr(e, "exch", ""))) {
                return textOr(e, "tsym", null);
            }
        }
        return textOr(exchTsym.get(0), "tsym", null);
    }

    /** Find a FLATTRADE position for this symbol+type across strategies, or null. */
    private Position findFlattradePosition(String symbol, Position.PositionType type) {
        Map<String, Position> strategyPositions = positionManager.getPositionsForSymbol(symbol);
        for (Position p : strategyPositions.values()) {
            if (p != null && p.getPositionType() == type
                    && "FLATTRADE".equals(p.getBroker() != null ? p.getBroker() : "KITE")) {
                return p;
            }
        }
        return null;
    }

    /** RELIANCE-EQ → RELIANCE (reverse of toFlattradeSymbol). */
    private String fromFlattradeSymbol(String flattradeSymbol) {
        if (flattradeSymbol == null) return null;
        return flattradeSymbol.endsWith("-EQ")
                ? flattradeSymbol.substring(0, flattradeSymbol.length() - 3) : flattradeSymbol;
    }

    /** Flattrade product code → PositionType: C(CNC)→HOLDING, else INTRADAY. */
    private Position.PositionType fromFlattradeProduct(String prd) {
        return "C".equalsIgnoreCase(prd)
                ? Position.PositionType.HOLDING : Position.PositionType.INTRADAY;
    }

    private int parseIntSafe(String s) {
        try { return (int) Math.round(Double.parseDouble(s.trim())); } catch (Exception e) { return 0; }
    }

    private double parseDoubleSafe(String s) {
        try { return Double.parseDouble(s.trim()); } catch (Exception e) { return 0; }
    }

    // ─────────────────────────────────────────────────────────────────────
    // JSON helpers
    // ─────────────────────────────────────────────────────────────────────

    /**
     * Build the Noren form body. The Noren API parses the substring after
     * "jData=" directly as a JSON object, so jData must be the RAW JSON string
     * — URL-encoding it makes the server reject it with
     * "jData is not valid json object". jKey (the token) is alphanumeric and is
     * likewise sent as-is.
     */
    private JsonNode postFlattrade(String url, String body) throws Exception {
        // FlatTrade Pi sends jData=<json>&jKey=<token> using application/json.
        return postJson(url, body, "application/json", null);
    }

    private JsonNode postFlattrade(String url, String body, long timeoutMs) throws Exception {
        return postJson(url, body, "application/json", null, timeoutMs);
    }

    private String norenBody(String jData) {
        return "jData=" + jData + "&jKey=" + flattradeConfig.getAccessToken();
    }

    private String textOr(JsonNode node, String field, String def) {
        JsonNode f = node.get(field);
        return (f != null && !f.isNull()) ? f.asText() : def;
    }

    private double doubleOr(JsonNode node, String field, double def) {
        JsonNode f = node.get(field);
        if (f == null || f.isNull()) return def;
        try {
            return Double.parseDouble(f.asText());
        } catch (NumberFormatException e) {
            return def;
        }
    }
}
