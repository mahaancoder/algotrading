package com.satyam.trading2.broker;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * BrokerRouter — maps an ExecutionRoute to the concrete Broker instance.
 *
 * This is a thin registry: it holds references to all Broker beans and
 * provides the KITE execution adapter used by order placement, SELL
 * authorization and reconciliation. BUY route selection is intentionally
 * fixed to KITE; this registry remains as a single broker-adapter boundary.
 */
@Slf4j
@Service
public class BrokerRouter {

    private final Map<ExecutionRoute, Broker> brokersByRoute = new EnumMap<>(ExecutionRoute.class);
    private final List<Broker> allBrokers;

    /**
     * Spring injects all Broker implementations. We index them by their
     * getRoute() so getBroker(route) is a simple map lookup.
     */
    public BrokerRouter(List<Broker> brokers) {
        this.allBrokers = brokers;
        for (Broker broker : brokers) {
            ExecutionRoute route = broker.getRoute();
            Broker previous = brokersByRoute.put(route, broker);
            if (previous != null) {
                log.warn("[BrokerRouter] Duplicate broker for route {} — replaced {} with {}",
                        route, previous.getBrokerName(), broker.getBrokerName());
            }
            log.info("[BrokerRouter] Registered broker {} for route {}", broker.getBrokerName(), route);
        }
    }

    /**
     * Get the Broker instance for a given route.
     * Returns null if no broker is registered for that route (e.g. INDstocks
     * or Shoonya not yet activated). Callers should handle null gracefully —
     * typically by falling back to KITE.
     */
    public Broker getBroker(ExecutionRoute route) {
        return brokersByRoute.get(route);
    }

    /**
     * Get the Broker for a route, falling back to KITE if the preferred
     * broker is not registered. This is the safe form for execution paths
     * that must always succeed.
     */
    public Broker getBrokerWithFallback(ExecutionRoute route) {
        Broker broker = brokersByRoute.get(route);
        if (broker != null) {
            return broker;
        }
        log.warn("[BrokerRouter] No broker registered for route {} — falling back to KITE", route);
        return brokersByRoute.get(ExecutionRoute.KITE);
    }

    /** Registered adapters; operational execution is Kite-only. */
    public List<Broker> getAllBrokers() {
        return allBrokers;
    }

    /** Check if a broker is available for a given route. */
    public boolean isAvailable(ExecutionRoute route) {
        return brokersByRoute.containsKey(route);
    }
}
