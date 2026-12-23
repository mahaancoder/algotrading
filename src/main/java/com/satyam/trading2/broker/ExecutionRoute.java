package com.satyam.trading2.broker;

/**
 * Persisted broker identity. The active execution path supports KITE only.
 * Legacy INDSTOCKS and SHOONYA values remain readable so old persisted rows
 * can be identified and rejected safely rather than misrouted to Kite.
 */
public enum ExecutionRoute {
    KITE,
    INDSTOCKS,
    SHOONYA,
    FLATTRADE
}
