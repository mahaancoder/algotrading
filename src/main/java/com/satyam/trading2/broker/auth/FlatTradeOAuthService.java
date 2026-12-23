package com.satyam.trading2.broker.auth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.satyam.trading2.config.FlatTradeConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.Map;

/** Interactive PiConnect v2 request-code exchange. Never logs API secrets or tokens. */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(name = "broker.flattrade.enabled", havingValue = "true")
public class FlatTradeOAuthService {
    private final FlatTradeConfig config;
    private final ObjectMapper mapper = new ObjectMapper();
    private volatile String lastError;

    public String getAuthorizeUrl() {
        if (!config.hasCredentials()) throw new IllegalStateException("FlatTrade API key, secret and user id must be configured");
        return config.getAuthUrl() + "?app_key=" + config.getApiKey();
    }

    public String getLastError() { return lastError; }

    public boolean exchangeRequestCode(String requestCode) {
        lastError = null;
        if (!config.hasCredentials() || requestCode == null || requestCode.isBlank()) {
            lastError = "FlatTrade credentials or request_code are missing";
            return false;
        }
        try {
            String checksum = sha256(config.getApiKey() + requestCode + config.getApiSecret());
            Map<String, String> payload = new HashMap<>();
            payload.put("api_key", config.getApiKey());
            payload.put("request_code", requestCode);
            payload.put("api_secret", checksum);
            String body = mapper.writeValueAsString(payload);
            HttpRequest request = HttpRequest.newBuilder(URI.create(config.getTokenUrl()))
                    .timeout(java.time.Duration.ofSeconds(8))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> response = HttpClient.newBuilder()
                    .connectTimeout(java.time.Duration.ofSeconds(5)).build()
                    .send(request, HttpResponse.BodyHandlers.ofString());
            JsonNode json = mapper.readTree(response.body());
            String token = text(json, "token");
            if (response.statusCode() >= 200 && response.statusCode() < 300
                    && token != null && !token.isBlank()) {
                config.setAccessToken(token);
                log.info("[FlatTradeAuth] PiConnect access token acquired");
                return true;
            }
            lastError = "Token exchange rejected (HTTP " + response.statusCode() + "): "
                    + text(json, "emsg");
            log.warn("[FlatTradeAuth] {}", lastError);
            return false;
        } catch (Exception e) {
            lastError = e.getClass().getSimpleName() + ": " + e.getMessage();
            log.error("[FlatTradeAuth] Token exchange failed: {}", e.getMessage());
            return false;
        }
    }

    public void logout() { config.setAccessToken(null); }

    private static String text(JsonNode node, String field) {
        return node != null && node.hasNonNull(field) ? node.get(field).asText() : null;
    }
    private static String sha256(String value) throws Exception {
        byte[] bytes = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        StringBuilder result = new StringBuilder();
        for (byte b : bytes) result.append(String.format("%02x", b & 0xff));
        return result.toString();
    }
}
