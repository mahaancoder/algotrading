package com.satyam.trading2.broker;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/**
 * Single-broker access point for Kite execution.
 *
 * BUY execution is Kite-only. Non-Kite legacy route metadata deliberately
 * resolves to null so SELL authorization and order recovery fail closed
 * instead of silently submitting an order through a different broker.
 */
@Service
@RequiredArgsConstructor
public class KiteBrokerProvider {

    private final KiteBroker kiteBroker;

    public Broker getBroker() {
        return kiteBroker;
    }

    public Broker getBroker(ExecutionRoute route) {
        return route == ExecutionRoute.KITE ? kiteBroker : null;
    }
}