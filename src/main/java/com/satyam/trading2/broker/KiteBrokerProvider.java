package com.satyam.trading2.broker;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Locale;
import org.springframework.beans.factory.ObjectProvider;

/** Resolves an explicitly configured broker route; never silently falls back. */
@Service
@RequiredArgsConstructor
public class KiteBrokerProvider {

    private final KiteBroker kiteBroker;
    private final ObjectProvider<FlattradeBroker> flattradeBroker;

    @Value("${broker.execution.default-route:KITE}")
    private String defaultRoute;

    public ExecutionRoute getDefaultRoute() {
        try {
            return ExecutionRoute.valueOf(defaultRoute.trim().toUpperCase(Locale.ROOT));
        } catch (Exception e) {
            throw new IllegalStateException("Unknown broker.execution.default-route: " + defaultRoute, e);
        }
    }

    public Broker getBroker() {
        return getBroker(getDefaultRoute());
    }

    public Broker getBroker(ExecutionRoute route) {
        if (route == null) return null;
        switch (route) {
            case KITE: return kiteBroker;
            case FLATTRADE: return flattradeBroker.getIfAvailable();
            default: return null;
        }
    }
}
