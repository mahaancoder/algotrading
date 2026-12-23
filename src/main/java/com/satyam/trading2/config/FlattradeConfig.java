package com.satyam.trading2.config;

import lombok.Data;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** FlatTrade Pi API credentials and session configuration. */
@Component
@ConditionalOnProperty(name = "broker.flattrade.enabled", havingValue = "true")
@Data
public class FlattradeConfig {

    @Value("${broker.flattrade.base.url:https://piconnect.flattrade.in/PiConnectAPI/}")
    private String baseUrl;

    @Value("${broker.flattrade.ws.url:wss://piconnect.flattrade.in/PiConnectWSAPI/}")
    private String wsUrl;

    @Value("${broker.flattrade.user.id}")
    private String userId;

    @Value("${broker.flattrade.account.id:}")
    private String accountId;

    @Value("${broker.flattrade.api.key}")
    private String apiKey;

    @Value("${broker.flattrade.api.secret}")
    private String apiSecret;

    @Setter
    private String accessToken;

    public boolean isAuthenticated() {
        return accessToken != null && !accessToken.trim().isEmpty();
    }

    public String getActid() {
        return accountId != null && !accountId.trim().isEmpty() ? accountId : userId;
    }
}
