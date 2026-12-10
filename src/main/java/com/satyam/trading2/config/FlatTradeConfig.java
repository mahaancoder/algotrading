package com.satyam.trading2.config;

import lombok.Data;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** FlatTrade PiConnect API v2 configuration. Secrets are supplied only at runtime. */
@Component
@ConditionalOnProperty(name = "broker.flattrade.enabled", havingValue = "true")
@Data
public class FlatTradeConfig {
    @Value("${broker.flattrade.rest.url:https://piconnect.flattrade.in/PiConnectAPI}")
    private String baseUrl;
    @Value("${broker.flattrade.ws.url:wss://piconnect.flattrade.in/PiConnectWSAPI/}")
    private String wsUrl;
    @Value("${broker.flattrade.auth.url:https://auth.flattrade.in/}")
    private String authUrl;
    @Value("${broker.flattrade.token.url:https://authapi.flattrade.in/trade/apitoken}")
    private String tokenUrl;
    @Value("${broker.flattrade.api.key:}")
    private String apiKey;
    @Value("${broker.flattrade.api.secret:}")
    private String apiSecret;
    @Value("${broker.flattrade.user.id:}")
    private String userId;
    @Value("${broker.flattrade.account.id:}")
    private String accountId;
    @Value("${broker.flattrade.redirect.url:}")
    private String redirectUrl;
    private volatile String accessToken;

    public String getActid() {
        return accountId == null || accountId.isBlank() ? userId : accountId;
    }
    public boolean hasCredentials() {
        return apiKey != null && !apiKey.isBlank()
                && apiSecret != null && !apiSecret.isBlank()
                && userId != null && !userId.isBlank();
    }
    public boolean isAuthenticated() {
        return accessToken != null && !accessToken.isBlank();
    }
}
