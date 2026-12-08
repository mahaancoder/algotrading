package com.satyam.trading2.controller;


import com.satyam.trading2.config.KiteAuthService;
import com.satyam.trading2.config.KiteConfig;
import com.satyam.trading2.datamodel.Position;
import com.satyam.trading2.datamodel.Trade;
import com.satyam.trading2.domain.service.PositionManager;
import com.satyam.trading2.infrastructure.messaging.BroadcastService;
import com.satyam.trading2.risk.RiskManager;
import com.satyam.trading2.scheduler.MarginFetchScheduler;
import com.satyam.trading2.service.MomentumTrailingExitService;
import com.satyam.trading2.service.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@Controller
public class DashboardController {
    @Autowired
    private MomentumTradingCoordinator momentumTradingCoordinator;

    @Autowired
    private com.satyam.trading2.historical.BreezeHistoricalDataDownloadRunner historicalDataDownloadRunner;



    @Autowired
    private PositionManager positionManager;

    @Autowired
    private KillSwitchService killSwitchService;

    @Autowired
    private ProductToggleService productToggleService;

    @Autowired
    private BrokerToggleService brokerToggleService;

    @Autowired
    private DefaultBrokerService defaultBrokerService;

    @Autowired
    private CashFlowModeService cashFlowModeService;

    @Autowired
    private BroadcastService broadcastService;

    @Autowired
    private RiskManager riskManager;

    @Autowired
    private MarginFetchScheduler marginFetchScheduler;

    @Autowired
    private MomentumTrailingExitService momentumTrailingExitService;

    @Autowired
    private ReconciliationService reconciliationService;

    @Value("${trading.paper.mode:false}")
    private boolean paperMode;

    @Value("${trading.watchlist:NSE:RELIANCE}")
    private String watchlist;

    @Value("${trading.capital.total:1200000}")
    private double totalCapital;

    // ═══════════════════════════════════════════════════════════════════════
    //  MAIN DASHBOARD
    // ═══════════════════════════════════════════════════════════════════════

    @GetMapping("/")
    public String dashboard(Model model) {

        model.addAttribute("authenticated", true);
        model.addAttribute("paperMode", true);


        // 🔥 Positions - Using PositionManager directly
        int openPositions = positionManager.getOpenPositionCount();
        model.addAttribute("openPositions", openPositions);

        // Get unique symbols from all open positions
        Set<String> openInstruments = new HashSet<>();
        for (Position p : positionManager.getAllOpenPositions()) {
            openInstruments.add(p.getSymbol());
        }
        model.addAttribute("openInstruments", openInstruments);

        // 🔥 Dummy values (until wired properly)
        model.addAttribute("authenticated", true);
        model.addAttribute("paperMode", true);
        model.addAttribute("regime", "BULL");

        return "dashboard";
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  RESERVED CAPITAL DIAGNOSTICS
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Get current reserved capital snapshot (broker-wise)
     */
    @GetMapping("/api/risk/reserved-capital")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getReservedCapital() {
        Map<String, Object> response = new HashMap<>();
        response.put("reservedByBroker", riskManager.getReservedCapitalPerBrokerSnapshot());
        response.put("timestamp", System.currentTimeMillis());
        return ResponseEntity.ok(response);
    }

    /**
     * Emergency button: release ALL reserved capital (local reservations only).
     * WARNING: This does NOT cancel broker orders.
     */
    @PostMapping("/api/risk/release-all-reserved")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> releaseAllReserved() {
        riskManager.releaseAllReservedCapital();

        Map<String, Object> response = new HashMap<>();
        response.put("status", "success");
        response.put("message", "All reserved capital cleared (strategy + symbol)");
        response.put("timestamp", System.currentTimeMillis());
        return ResponseEntity.ok(response);
    }

    @GetMapping("/api/momentum/trailing/status")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getMomentumTrailingStatus() {
        Map<String, Object> response = new HashMap<>();
        response.put("enabled", momentumTrailingExitService.isEnabled());
        response.put("liveEnabled", momentumTrailingExitService.isLiveEnabled());
        response.put("broker", "KITE");
        response.put("strategy", "Dip-Accumulator-Momentum");
        response.put("disableBehavior", momentumTrailingExitService.getDisableBehavior());
        return ResponseEntity.ok(response);
    }

    @PostMapping("/api/momentum/trailing/enabled")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setMomentumTrailingEnabled(@RequestParam boolean enabled) {
        Map<String, Object> response = new HashMap<>();
        try {
            boolean applied = momentumTrailingExitService.setEnabled(enabled);
            response.put("success", true);
            response.put("enabled", applied);
            response.put("liveEnabled", momentumTrailingExitService.isLiveEnabled());
            response.put("message", applied
                    ? "Kite momentum trailing enabled. Live order placement still requires the configured live opt-in and all policy checks."
                    : "Kite momentum trailing disabled. Existing broker SL-LIMIT orders are left active; no new trailing updates will be sent.");
            return ResponseEntity.ok(response);
        } catch (IllegalStateException e) {
            response.put("success", false);
            response.put("message", e.getMessage());
            response.put("enabled", momentumTrailingExitService.isEnabled());
            return ResponseEntity.status(500).body(response);
        }
    }

    @PostMapping("/api/margins/refresh")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> refreshMargins() {
        Map<String, Object> result = marginFetchScheduler.refreshNow();
        return Boolean.TRUE.equals(result.get("success"))
                ? ResponseEntity.ok(result) : ResponseEntity.status(503).body(result);
    }

    /**
     * Manually refresh Kite MIS positions and CNC holdings using the same
     * validated inventory + order-book reconciliation used by the scheduler.
     * This intentionally does not recreate legacy target orders.
     */
    @PostMapping("/api/positions/refresh")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> refreshPositions() {
        Map<String, Object> response = new HashMap<>();
        try {
            boolean success = reconciliationService.syncBrokerPositions(false);
            response.put("success", success);
            response.put("broker", "KITE");
            response.put("timestamp", System.currentTimeMillis());
            if (success) {
                long openKitePositions = positionManager.getAllOpenPositions().stream()
                        .filter(Objects::nonNull)
                        .filter(p -> "KITE".equalsIgnoreCase(p.getBroker() == null ? "KITE" : p.getBroker()))
                        .filter(Position::isOpen)
                        .count();
                response.put("openPositions", openKitePositions);
                response.put("message", "Kite MIS positions, CNC holdings and SELL order states refreshed. Trailing manager will process the reconciled positions on its next cycle.");
                return ResponseEntity.ok(response);
            }
            response.put("message", "Kite position refresh failed validation. Local positions were retained; check broker snapshot diagnostics.");
            return ResponseEntity.status(503).body(response);
        } catch (Exception e) {
            response.put("success", false);
            response.put("broker", "KITE");
            response.put("timestamp", System.currentTimeMillis());
            response.put("message", "Kite position refresh failed: " + e.getMessage());
            return ResponseEntity.status(503).body(response);
        }
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  KILL SWITCH API
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Toggle kill switch and broadcast the new state to all connected clients
     */
    @PostMapping("/api/killswitch/toggle")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> toggleKillSwitch() {
        boolean newState = killSwitchService.toggle();

        // Broadcast the new state to all connected WebSocket clients
        broadcastService.broadcastKillSwitch(newState);

        Map<String, Object> response = new HashMap<>();
        response.put("active", newState);
        response.put("message", newState ? "Kill switch ACTIVATED - All trading stopped" : "Kill switch DEACTIVATED - Trading resumed");

        return ResponseEntity.ok(response);
    }

    /**
     * Get current kill switch status
     */
    @GetMapping("/api/killswitch/status")
    @ResponseBody
    public ResponseEntity<Map<String, Boolean>> getKillSwitchStatus() {
        Map<String, Boolean> response = new HashMap<>();
        response.put("active", killSwitchService.isActive());
        return ResponseEntity.ok(response);
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  PRODUCT TOGGLE API (MIS/CNC)
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Toggle MIS buy orders and broadcast the new state to all connected clients
     */
    @PostMapping("/api/product/mis/toggle")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> toggleMis() {
        boolean newState = productToggleService.toggleMis();

        // Broadcast the new state to all connected WebSocket clients
        broadcastService.broadcastProductToggle("MIS", newState);

        Map<String, Object> response = new HashMap<>();
        response.put("enabled", newState);
        response.put("message", newState ? "MIS buy orders ENABLED" : "MIS buy orders DISABLED");

        return ResponseEntity.ok(response);
    }

    /**
     * Toggle CNC buy orders and broadcast the new state to all connected WebSocket clients
     */
    @PostMapping("/api/product/cnc/toggle")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> toggleCnc() {
        boolean newState = productToggleService.toggleCnc();

        // Broadcast the new state to all connected WebSocket clients
        broadcastService.broadcastProductToggle("CNC", newState);

        Map<String, Object> response = new HashMap<>();
        response.put("enabled", newState);
        response.put("message", newState ? "CNC buy orders ENABLED" : "CNC buy orders DISABLED");

        return ResponseEntity.ok(response);
    }

    /**
     * Toggle MIS-only mode (force every buy + its sell to INTRADAY) and broadcast
     * the new state to all connected WebSocket clients
     */
    @PostMapping("/api/product/mis-only/toggle")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> toggleMisOnly() {
        boolean newState = productToggleService.toggleMisOnlyMode();

        // Broadcast the new state to all connected WebSocket clients
        broadcastService.broadcastProductToggle("MIS_ONLY", newState);

        Map<String, Object> response = new HashMap<>();
        response.put("enabled", newState);
        response.put("message", newState ? "MIS-only mode ENABLED" : "MIS-only mode DISABLED");

        return ResponseEntity.ok(response);
    }

    /**
     * Get current product toggle status (MIS and CNC)
     */
    @GetMapping("/api/product/status")
    @ResponseBody
    public ResponseEntity<Map<String, Boolean>> getProductStatus() {
        Map<String, Boolean> response = new HashMap<>();
        response.put("misEnabled", productToggleService.isMisEnabled());
        response.put("cncEnabled", productToggleService.isCncEnabled());
        response.put("misOnlyMode", productToggleService.isMisOnlyMode());
        return ResponseEntity.ok(response);
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  BROKER TOGGLE API (enable/disable trading per broker)
    // ═══════════════════════════════════════════════════════════════════════

    @PostMapping("/api/broker/toggle")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> toggleBroker(@RequestParam String broker) {
        com.satyam.trading2.broker.ExecutionRoute route;
        try {
            route = com.satyam.trading2.broker.ExecutionRoute.valueOf(broker.toUpperCase());
        } catch (IllegalArgumentException e) {
            Map<String, Object> err = new HashMap<>();
            err.put("success", false);
            err.put("message", "Unknown broker: " + broker);
            return ResponseEntity.badRequest().body(err);
        }
        boolean newState = brokerToggleService.toggle(route);
        broadcastService.broadcastBrokerToggle(route.name(), newState);
        Map<String, Object> response = new HashMap<>();
        response.put("broker", route.name());
        response.put("enabled", newState);
        response.put("message", newState
                ? route + " trading ENABLED"
                : route + " trading DISABLED — new buys will fall back to KITE");
        return ResponseEntity.ok(response);
    }

    @GetMapping("/api/broker/status")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getBrokerStatus() {
        Map<String, Object> response = new HashMap<>();
        response.put("brokers", brokerToggleService.getAllStates());
        return ResponseEntity.ok(response);
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  DEFAULT BROKER API (fallback route when no group filter matches)
    // ═══════════════════════════════════════════════════════════════════════

    @GetMapping("/api/broker/default")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getDefaultBroker() {
        Map<String, Object> response = new HashMap<>();
        response.put("broker", defaultBrokerService.getDefaultRoute().name());
        return ResponseEntity.ok(response);
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  CASH-FLOW MODE API (HIGH / MEDIUM / LOW budget regime)
    // ═══════════════════════════════════════════════════════════════════════

    @GetMapping("/api/cashflow/status")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getCashFlowStatus() {
        Map<String, Object> response = new HashMap<>();
        response.put("mode", cashFlowModeService.getMode().name());
        return ResponseEntity.ok(response);
    }

    @PostMapping("/api/cashflow/mode")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setCashFlowMode(@RequestParam String mode) {
        CashFlowMode parsed;
        try {
            parsed = CashFlowMode.valueOf(mode.toUpperCase());
        } catch (IllegalArgumentException e) {
            Map<String, Object> err = new HashMap<>();
            err.put("success", false);
            err.put("message", "Unknown cash-flow mode: " + mode);
            return ResponseEntity.badRequest().body(err);
        }
        CashFlowMode applied = cashFlowModeService.setMode(parsed);
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("mode", applied.name());
        response.put("message", "Cash-flow mode set to " + applied.name());
        return ResponseEntity.ok(response);
    }

    @PostMapping("/api/broker/default")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setDefaultBroker(@RequestParam String broker) {
        com.satyam.trading2.broker.ExecutionRoute route;
        try {
            route = defaultBrokerService.setDefaultRoute(broker);
        } catch (IllegalArgumentException e) {
            Map<String, Object> err = new HashMap<>();
            err.put("success", false);
            err.put("message", "Unknown broker: " + broker);
            return ResponseEntity.badRequest().body(err);
        }
        broadcastService.broadcastDefaultBroker(route.name());
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("broker", route.name());
        response.put("message", "Default broker set to " + route.name());
        return ResponseEntity.ok(response);
    }

    /**
     * Diagnostic endpoint: Get opening range statistics
     * Shows how many stocks have opening range data calculated
     */
    @GetMapping("/api/diagnostic/opening-range")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getOpeningRangeStats() {
        Map<String, Object> stats = new HashMap<>();

        int totalStocks = com.satyam.trading2.datamodel.Nifty500Stocks.instrumentTokenMap.size();
        int withOpeningRange = MarketContextBuilder.openingRangeMap.size();

        stats.put("totalStocks", totalStocks);
        stats.put("withOpeningRange", withOpeningRange);
        stats.put("missingOpeningRange", totalStocks - withOpeningRange);
        stats.put("coveragePercent", totalStocks > 0 ?
                  String.format("%.1f%%", (withOpeningRange * 100.0 / totalStocks)) : "0%");

        // Sample of stocks WITH opening range (first 10)
        List<String> samplesWithData = MarketContextBuilder.openingRangeMap.keySet()
                .stream()
                .limit(10)
                .collect(java.util.stream.Collectors.toList());
        stats.put("sampleStocksWithData", samplesWithData);

        // Sample of stocks WITHOUT opening range (first 10)
        List<String> samplesWithoutData = com.satyam.trading2.datamodel.Nifty500Stocks.instrumentTokenMap.keySet()
                .stream()
                .filter(symbol -> !MarketContextBuilder.openingRangeMap.containsKey(symbol))
                .limit(10)
                .collect(java.util.stream.Collectors.toList());
        stats.put("sampleStocksWithoutData", samplesWithoutData);

        return ResponseEntity.ok(stats);
    }


    @PostMapping("/api/historical-data/download")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> startHistoricalDataDownload() {
        return ResponseEntity.accepted().body(historicalDataDownloadRunner.startDownload());
    }

    @GetMapping("/api/historical-data/download/status")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> historicalDataDownloadStatus() {
        return ResponseEntity.ok(historicalDataDownloadRunner.getDownloadStatus());
    }

    @GetMapping("/api/momentum/state")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getMomentumState() {
        return ResponseEntity.ok(momentumTradingCoordinator.getDashboardSnapshot());
    }

    @PostMapping("/api/momentum/execute/new")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> executeNewMomentumCandidates() {
        return ResponseEntity.ok(momentumTradingCoordinator.executeNewCandidates());
    }

    @PostMapping("/api/momentum/execute/current")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> executeCurrentMomentumSelection() {
        return ResponseEntity.ok(momentumTradingCoordinator.executeCurrentSelection());
    }

    @PostMapping("/api/momentum/blacklist")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> addMomentumBlacklist(@RequestParam String symbol) {
        try {
            momentumTradingCoordinator.addBlacklist(symbol);
            return ResponseEntity.ok(momentumActionResult("Blacklisted " + symbol));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(momentumActionResult(e.getMessage()));
        }
    }

    @PostMapping("/api/momentum/whitelist")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> addMomentumWhitelist(@RequestParam String symbol) {
        try {
            momentumTradingCoordinator.addWhitelist(symbol);
            return ResponseEntity.ok(momentumActionResult("Whitelisted " + symbol));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(momentumActionResult(e.getMessage()));
        }
    }

    @DeleteMapping("/api/momentum/whitelist")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> removeMomentumWhitelist(@RequestParam String symbol) {
        momentumTradingCoordinator.removeWhitelist(symbol);
        return ResponseEntity.ok(momentumActionResult("Removed " + symbol + " from whitelist"));
    }

    @DeleteMapping("/api/momentum/blacklist")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> removeMomentumBlacklist(@RequestParam String symbol) {
        try {
            momentumTradingCoordinator.removeBlacklist(symbol);
            return ResponseEntity.ok(momentumActionResult("Removed " + symbol + " from blacklist"));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(momentumActionResult(e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.status(409).body(momentumActionResult(e.getMessage()));
        }
    }

    @PostMapping("/api/momentum/top-count")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setMomentumTopCount(@RequestParam int count) {
        try {
            momentumTradingCoordinator.setMomentumTopCount(count);
            Map<String, Object> response = momentumActionResult("Momentum selection updated to top "
                    + count + " gainers and top " + count + " losers");
            response.put("momentumTopCount", count);
            return ResponseEntity.ok(response);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(momentumActionResult(e.getMessage()));
        }
    }

    @PostMapping("/api/momentum/threshold")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setMomentumThreshold(@RequestParam double percent) {
        try {
            momentumTradingCoordinator.setMomentumThresholdPercent(percent);
            Map<String, Object> response = momentumActionResult("Momentum threshold set to " + percent
                    + "% (gainers >= +" + percent + "%, losers <= -" + percent + "%)");
            response.put("momentumThresholdPercent", percent);
            return ResponseEntity.ok(response);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(momentumActionResult(e.getMessage()));
        }
    }

    @PostMapping("/api/momentum/gainers")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setMomentumGainers(@RequestParam boolean enabled) {
        momentumTradingCoordinator.setGainersEnabled(enabled);
        return ResponseEntity.ok(momentumActionResult("Gainers " + (enabled ? "enabled" : "disabled")));
    }

    @PostMapping("/api/momentum/losers")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setMomentumLosers(@RequestParam boolean enabled) {
        momentumTradingCoordinator.setLosersEnabled(enabled);
        return ResponseEntity.ok(momentumActionResult("Losers " + (enabled ? "enabled" : "disabled")));
    }

    @PostMapping("/api/momentum/whitelist-enabled")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> setMomentumWhitelistEnabled(@RequestParam boolean enabled) {
        momentumTradingCoordinator.setWhitelistEnabled(enabled);
        return ResponseEntity.ok(momentumActionResult("Whitelist entries " + (enabled ? "enabled" : "disabled")));
    }

    private Map<String, Object> momentumActionResult(String message) {
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", message);
        return response;
    }

}
