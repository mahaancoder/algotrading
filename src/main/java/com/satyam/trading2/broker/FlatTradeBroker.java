package com.satyam.trading2.broker;

import com.fasterxml.jackson.databind.JsonNode;
import com.satyam.trading2.broker.model.*;
import com.satyam.trading2.broker.ws.BrokerOrderEventListener;
import com.satyam.trading2.broker.ws.FlatTradeOrderWebSocketClient;
import com.satyam.trading2.config.FlatTradeConfig;
import com.satyam.trading2.order.SellOrderAuthorizationContext;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * FlatTrade PiConnect v2 execution adapter. Market data remains Kite-owned.
 * Inventory deliberately fails closed until broker inventory parsing has been
 * verified against an authenticated account response.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(name="broker.flattrade.enabled", havingValue="true")
public class FlatTradeBroker extends AbstractRestBroker {
    private final FlatTradeConfig config;
    private final BrokerOrderEventProcessor eventProcessor;
    private volatile FlatTradeOrderWebSocketClient wsClient;

    @Override public String getBrokerName(){ return "FLATTRADE"; }
    @Override public ExecutionRoute getRoute(){ return ExecutionRoute.FLATTRADE; }
    @Override public boolean supportsSellStopLossLimit(){ return true; }

    private JsonNode call(String endpoint, Map<String,String> payload) throws Exception {
        if (!config.isAuthenticated()) throw new IllegalStateException("FlatTrade is not authenticated");
        String jData=objectMapper.writeValueAsString(payload);
        String body="jData="+jData+"&jKey="+config.getAccessToken();
        return postJson(config.getBaseUrl()+"/"+endpoint,body,"application/json",null,SLOW_REQUEST_TIMEOUT_MS);
    }
    private boolean ok(JsonNode n) {
        return n!=null && "OK".equalsIgnoreCase(n.path("stat").asText(""));
    }
    private Map<String,String> base() {
        Map<String,String> p=new HashMap<>(); p.put("uid",config.getUserId()); p.put("actid",config.getActid()); return p;
    }

    /** Resolve broker tsym/token from its instrument master; never fabricate -EQ symbols. */
    private JsonNode resolve(String exchange,String symbol) throws Exception {
        Map<String,String> p=base(); p.put("exch",exchange); p.put("stext",symbol);
        JsonNode result=call("SearchScrip",p);
        if (!ok(result)) throw new IllegalStateException("FlatTrade SearchScrip failed: "+result.path("emsg").asText(""));
        JsonNode rows=result.path("values");
        if (!rows.isArray()) throw new IllegalStateException("FlatTrade SearchScrip returned no values array");
        for(JsonNode row:rows) if(symbol.equalsIgnoreCase(row.path("cname").asText(""))
                || symbol.equalsIgnoreCase(row.path("tsym").asText("")))
            return row;
        throw new IllegalStateException("No exact FlatTrade instrument mapping for "+exchange+":"+symbol);
    }

    @Override public BrokerOrderResponse placeOrder(OrderRequest r) {
        if(r==null) return rejected("Missing order request");
        if(r.getTransactionType()==TransactionType.SELL && !SellOrderAuthorizationContext.isAuthorized())
            return rejected("SELL requires BrokerOrderRouter inventory/reservation authorization");
        if(!config.isAuthenticated()) return rejected("FlatTrade is not authenticated");
        try {
            String exch=r.getExchange()==null?"NSE":r.getExchange();
            JsonNode instrument=resolve(exch,r.getSymbol());
            Map<String,String> p=base();
            p.put("exch",exch); p.put("tsym",instrument.path("tsym").asText());
            p.put("qty",String.valueOf(r.getQuantity())); p.put("dscqty","0");
            p.put("trantype",r.getTransactionType()==TransactionType.BUY?"B":"S");
            p.put("prd",product(r.getProductType())); p.put("prctyp",orderType(r.getOrderType()));
            p.put("ret","DAY"); p.put("amo","NO");
            boolean buy=r.getTransactionType()==TransactionType.BUY;
            if (r.getOrderType() == OrderType.MARKET)
                return rejected("Market orders are not enabled: PiConnect v2 order documentation for this integration only confirms LMT and SL-LMT.");
            p.put("prc",toTickPrice(r.getSymbol(),r.getPrice(),buy));
            if(r.getOrderType()==OrderType.STOP_LOSS) {
                if(r.getTriggerPrice()==null || r.getTriggerPrice()<=0) return rejected("SL-LIMIT requires a positive trigger price");
                p.put("trgprc",toTickPriceNearest(r.getSymbol(),r.getTriggerPrice()));
            } else if(r.getOrderType()==OrderType.STOP_LOSS_MARKET) {
                return rejected("FlatTrade SL-M is not enabled; only verified SL-LIMIT is supported");
            }
            if(r.getStrategyId()!=null) p.put("remarks",r.getStrategyId());
            JsonNode response=call("PlaceOrder",p);
            if(!ok(response) || response.path("norenordno").asText("").isBlank())
                return rejected(response.path("emsg").asText("FlatTrade did not acknowledge order"));
            return BrokerOrderResponse.builder().brokerName(getBrokerName()).accepted(true)
                    .brokerOrderId(response.path("norenordno").asText()).rawResponse(response.toString()).build();
        } catch(Exception e) {
            log.error("[FlatTradeBroker] Order placement failed: {}",e.getMessage());
            return rejected(e.getMessage());
        }
    }
    private BrokerOrderResponse rejected(String reason){return BrokerOrderResponse.builder().brokerName(getBrokerName()).accepted(false).rejectionReason(reason).build();}
    private String product(ProductType p){ if(p==null)return "I"; switch(p){case DELIVERY:return "C";case MARGIN:return "M";default:return "I";}}
    private String orderType(OrderType t){if(t==null)return "LMT";switch(t){case MARKET:return "MKT";case STOP_LOSS:return "SL-LMT";case LIMIT:default:return "LMT";}}

    @Override public void cancelOrder(String id) {
        try { Map<String,String> p=base(); p.put("norenordno",id); JsonNode n=call("CancelOrder",p);
            if(!ok(n)) log.warn("[FlatTradeBroker] Cancel rejected for {}: {}",id,n.path("emsg").asText(""));
        } catch(Exception e){log.error("[FlatTradeBroker] Cancel failed for {}: {}",id,e.getMessage());}
    }
    @Override public void modifyOrder(String id,OrderRequest r) {
        try {
            JsonNode inst=resolve(r.getExchange()==null?"NSE":r.getExchange(),r.getSymbol());
            Map<String,String> p=base(); p.put("norenordno",id); p.put("exch",r.getExchange()==null?"NSE":r.getExchange());
            p.put("tsym",inst.path("tsym").asText()); p.put("qty",String.valueOf(r.getQuantity()));
            p.put("prc",toTickPrice(r.getSymbol(),r.getPrice(),r.getTransactionType()==TransactionType.BUY));
            p.put("prctyp",orderType(r.getOrderType())); p.put("ret","DAY");
            p.put("rorgqty",String.valueOf(r.getQuantity()));
            if(r.getTriggerPrice()!=null)p.put("trgprc",String.valueOf(r.getTriggerPrice()));
            JsonNode n=call("ModifyOrder",p); if(!ok(n))log.warn("[FlatTradeBroker] Modify rejected: {}",n.path("emsg").asText(""));
        } catch(Exception e){log.error("[FlatTradeBroker] Modify failed: {}",e.getMessage());}
    }
    private JsonNode orderBook() {
        try { JsonNode n=call("OrderBook",base()); return ok(n)?n:null; }
        catch(Exception e){log.warn("[FlatTradeBroker] OrderBook unavailable: {}",e.getMessage());return null;}
    }
    private JsonNode findOrder(String id){JsonNode n=orderBook();if(n==null||!n.isArray())return null;for(JsonNode o:n)if(id.equals(o.path("norenordno").asText()))return o;return null;}
    @Override public BrokerOrderStatus getOrderStatus(String id){JsonNode n=findOrder(id);return n==null?null:status(n);}
    @Override public Integer getOrderFilledQuantity(String id){JsonNode n=findOrder(id);return n==null?null:n.hasNonNull("fillshares")?n.path("fillshares").asInt():null;}
    @Override public Double getOrderAveragePrice(String id){JsonNode n=findOrder(id);double v=n==null?0:n.path("avgprc").asDouble(0);return v>0?v:null;}
    private BrokerOrderStatus status(JsonNode n){String s=n.path("status").asText("").toUpperCase();int f=n.path("fillshares").asInt(0);
        if("COMPLETE".equals(s))return BrokerOrderStatus.COMPLETE;if("REJECTED".equals(s))return BrokerOrderStatus.REJECTED;
        if("CANCELED".equals(s)||"CANCELLED".equals(s))return BrokerOrderStatus.CANCELLED;
        if("TRIGGER PENDING".equals(s))return BrokerOrderStatus.TRIGGER_PENDING;
        if(f>0)return BrokerOrderStatus.PARTIALLY_FILLED;return BrokerOrderStatus.OPEN;}
    @Override public Integer getNetSellableQuantity(String symbol, boolean holding) {
        if (symbol == null || symbol.isBlank() || !config.isAuthenticated()) return null;
        try {
            if (holding) {
                Map<String,String> p = base(); p.put("prd", "C");
                JsonNode rows = call("Holdings", p);
                if (rows == null || !rows.isArray()) return null;
                for (JsonNode row : rows) {
                    if (!"OK".equalsIgnoreCase(row.path("stat").asText("OK"))) return null;
                    JsonNode symbols = row.path("exch_tsym");
                    if (!symbols.isArray()) return null;
                    boolean match = false;
                    for (JsonNode item : symbols) {
                        String tsym = item.path("tsym").asText("");
                        if (symbol.equalsIgnoreCase(stripEquitySuffix(tsym))) { match = true; break; }
                    }
                    if (!match) continue;
                    int btst = strictNonNegative(row, "btstqty");
                    int hold = strictNonNegative(row, "holdqty");
                    int unpledged = strictNonNegative(row, "unplgdqty");
                    int beneficiary = strictNonNegative(row, "benqty");
                    int dp = strictNonNegative(row, "dpqty");
                    int used = strictNonNegative(row, "usedqty");
                    if (btst < 0 || hold < 0 || unpledged < 0 || beneficiary < 0 || dp < 0 || used < 0) return null;
                    return Math.max(0, btst + hold + unpledged + beneficiary + dp - used);
                }
                return 0; // Valid complete holdings snapshot, symbol absent.
            }

            JsonNode rows = call("PositionBook", base());
            if (rows == null || !rows.isArray()) return null;
            for (JsonNode row : rows) {
                if (!"OK".equalsIgnoreCase(row.path("stat").asText("OK"))) return null;
                if (!symbol.equalsIgnoreCase(stripEquitySuffix(row.path("tsym").asText("")))) continue;
                String product = row.path("prd").asText(row.path("prarr").asText(""));
                if (product.isBlank()) return null; // Cannot prove which product owns this net quantity.
                if (!"I".equalsIgnoreCase(product)) continue;
                int net = strictInt(row, "netqty");
                int openSell = strictNonNegative(row, "opensellqty");
                if (net == Integer.MIN_VALUE || openSell < 0) return null;
                // A short/zero net position is never sellable as a long position.
                return Math.max(0, net - openSell);
            }
            return 0; // Valid complete position snapshot, no matching MIS row.
        } catch (Exception e) {
            log.warn("[FlatTradeBroker] Sellable inventory unavailable for {} (holding={}): {}",
                    symbol, holding, e.getMessage());
            return null;
        }
    }

    private int strictNonNegative(JsonNode row, String field) {
        if (!row.hasNonNull(field)) return -1;
        try {
            int value = Integer.parseInt(row.get(field).asText());
            return value >= 0 ? value : -1;
        } catch (Exception e) { return -1; }
    }

    private int strictInt(JsonNode row, String field) {
        if (!row.hasNonNull(field)) return Integer.MIN_VALUE;
        try { return Integer.parseInt(row.get(field).asText()); }
        catch (Exception e) { return Integer.MIN_VALUE; }
    }

    private String stripEquitySuffix(String symbol) {
        return symbol != null && symbol.toUpperCase().endsWith("-EQ")
                ? symbol.substring(0, symbol.length() - 3) : symbol;
    }
    @Override public BrokerFunds getFunds(){
        try {JsonNode n=call("Limits",base());if(!ok(n))return null;
            double cash=n.path("cash").asDouble(0), payin=n.path("payin").asDouble(0), used=n.path("marginused").asDouble(0);
            double available=cash+payin;return BrokerFunds.builder().brokerName(getBrokerName()).availableMargin(available).usedMargin(used).freeCash(Math.max(0,available-used)).build();
        }catch(Exception e){log.warn("[FlatTradeBroker] Limits unavailable: {}",e.getMessage());return null;}
    }
    @Override public void startOrderUpdates(){
        if(!config.isAuthenticated()){log.warn("[FlatTradeBroker] Cannot start order updates: unauthenticated");return;}
        if(wsClient!=null)wsClient.stop();
        BrokerOrderEventListener listener=e->{try{eventProcessor.process(e);}catch(Exception ex){log.error("[FlatTradeBroker] Order event processing failed: {}",ex.getMessage(),ex);}};
        wsClient=new FlatTradeOrderWebSocketClient(config,listener);wsClient.start();
    }
    @Override public void stopOrderUpdates(){if(wsClient!=null)wsClient.stop();wsClient=null;}
    @Override public void reconcileOrders(){log.info("[FlatTradeBroker] Order reconciliation is delegated to BrokerReconciliationService");}
}
