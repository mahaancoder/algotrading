package com.satyam.trading2.broker.auth;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.satyam.trading2.config.FlattradeConfig;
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
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * FlatTrade Pi browser-login token exchange.
 * The callback request_code is short-lived and is exchanged immediately.
 * api_secret sent to the token endpoint is SHA-256(api_key + request_code + api_secret).
 */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(name = "broker.flattrade.enabled", havingValue = "true")
public class FlattradeOAuthService {

    private final FlattradeConfig config;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();
    private volatile String lastError;

    public String getAuthorizeUrl() {
        return "https://auth.flattrade.in/?app_key="
                + java.net.URLEncoder.encode(config.getApiKey(), StandardCharsets.UTF_8);
    }

    public String getLastError() { return lastError; }

    public boolean exchangeRequestCode(String requestCode) {
        lastError = null;
        if (requestCode == null || requestCode.trim().isEmpty()) {
            lastError = "request_code is empty";
            return false;
        }
        if (config.getApiKey() == null || config.getApiKey().isEmpty()
                || config.getApiSecret() == null || config.getApiSecret().isEmpty()) {
            lastError = "FlatTrade API key/secret is not configured";
            return false;
        }
        try {
            Map<String, String> payload = new HashMap<>();
            payload.put("api_key", config.getApiKey());
            payload.put("request_code", requestCode);
            payload.put("api_secret", sha256(config.getApiKey() + requestCode + config.getApiSecret()));
            String json = objectMapper.writeValueAsString(payload);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("https://authapi.flattrade.in/trade/apitoken"))
                    .timeout(Duration.ofSeconds(5))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json))
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                lastError = "Token endpoint HTTP " + response.statusCode();
                return false;
            }
            JsonNode result = objectMapper.readTree(response.body());
            String status = result.path("status").asText("");
            String token = result.path("token").asText("");
            if ("Ok".equalsIgnoreCase(status) && !token.trim().isEmpty()) {
                config.setAccessToken(token);
                log.info("[FlattradeOAuth] FlatTrade session token acquired");
                return true;
            }
            lastError = result.path("emsg").asText("Token exchange rejected: " + status);
            log.warn("[FlattradeOAuth] Token exchange rejected: {}", lastError);
            return false;
        } catch (Exception e) {
            lastError = e.getClass().getSimpleName() + ": " + e.getMessage();
            log.error("[FlattradeOAuth] Token exchange failed: {}", e.getMessage(), e);
            return false;
        }
    }

    private static String sha256(String value) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(value.getBytes(StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder(digest.length * 2);
        for (byte b : digest) hex.append(String.format("%02x", b & 0xff));
        return hex.toString();
    }
}
