package com.satyam.trading2.broker;

/**
 * Persisted broker identity used for broker-specific execution and reconciliation.
 * Unknown or unavailable routes fail closed; orders are never rerouted to another broker.
 */
public enum ExecutionRoute {
    KITE,
    INDSTOCKS,
    SHOONYA,
    FLATTRADE
}
