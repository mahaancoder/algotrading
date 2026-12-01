package com.satyam.trading2.historical;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.opencsv.CSVReader;
import org.apache.avro.Schema;
import org.apache.http.HttpEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpEntityEnclosingRequestBase;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

import java.io.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Opt-in, standalone historical-data downloader. It is deliberately disabled by default
 * and does not interact with the order execution or strategy lifecycle.
 */
@Service
public class BreezeHistoricalDataDownloadRunner {

    private static final String API_BASE = "https://breezeapi.icicidirect.com/api/v2/historicalcharts";
    private static final String CUSTOMER_DETAILS_URL = "https://api.icicidirect.com/breezeapi/api/v1/customerdetails";
    private static final String SECURITY_MASTER_URL =
            "https://traderweb.icicidirect.com/Content/File/txtFile/ScripFile/StockScriptNew.csv";
    private static final ZoneId IST = ZoneId.of("Asia/Kolkata");
    private static final DateTimeFormatter API_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
    private static final DateTimeFormatter SOURCE_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final LocalTime START_TIME = LocalTime.of(9, 15);
    private static final LocalTime END_TIME = LocalTime.of(15, 0);
    private static final int MAX_CANDLES_PER_REQUEST = 1000;
    private static final int MAX_RETRIES = 3;

    private static final Schema PARQUET_SCHEMA = new Schema.Parser().parse(
            "{\"type\":\"record\",\"name\":\"BreezeSecondCandle\",\"namespace\":\"com.satyam.trading2.historical\","
            + "\"fields\":["
            + "{\"name\":\"symbol\",\"type\":\"string\"},"
            + "{\"name\":\"breezeStockCode\",\"type\":\"string\"},"
            + "{\"name\":\"tradingDate\",\"type\":\"string\"},"
            + "{\"name\":\"timestampIst\",\"type\":\"string\"},"
            + "{\"name\":\"open\",\"type\":\"double\"},"
            + "{\"name\":\"high\",\"type\":\"double\"},"
            + "{\"name\":\"low\",\"type\":\"double\"},"
            + "{\"name\":\"close\",\"type\":\"double\"},"
            + "{\"name\":\"volume\",\"type\":\"long\"}"
            + "]}");

    private final ObjectMapper mapper = new ObjectMapper();
    private final RestTemplate restTemplate = new RestTemplate();

    @Value("${breeze.api.key:}")
    private String apiKey;

    /** API_Session value copied from the ICICI login redirect URL. */
    @Value("${breeze.api.session:}")
    private String apiSession;

    @Value("${breeze.history.data.dir:./data/breeze-history}")
    private String dataDirectory;

    @Value("${breeze.history.daily.request.limit:4500}")
    private int dailyRequestLimit;

    @Value("${breeze.history.request.delay.ms:650}")
    private long requestDelayMs;

    private Path root;
    private Path usageFile;
    private int requestsUsedToday;
    private long lastRequestNanos;

    @Autowired
    @Qualifier("historicalDownloadExecutor")
    private java.util.concurrent.Executor downloadExecutor;

    private volatile String downloadStatus = "IDLE";
    private volatile String downloadMessage = "Historical data collection has not been started.";
    private volatile long downloadStartedAt;
    private volatile long downloadFinishedAt;

    /** Starts collection only after an explicit dashboard action. */
    public synchronized Map<String, Object> startDownload() {
        if ("RUNNING".equals(downloadStatus)) return downloadSnapshot();
        downloadStatus = "RUNNING";
        downloadMessage = "Historical data collection is running.";
        downloadStartedAt = System.currentTimeMillis();
        downloadFinishedAt = 0L;
        try {
            downloadExecutor.execute(() -> {
                try {
                    downloadInternal();
                    downloadStatus = "COMPLETED";
                    downloadMessage = "Historical data collection completed. Existing complete files were skipped; incomplete chunks can be resumed by starting another run.";
                } catch (Exception e) {
                    downloadStatus = "FAILED";
                    downloadMessage = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    System.err.println("[BreezeHistory] Download failed: " + downloadMessage);
                    e.printStackTrace(System.err);
                } finally {
                    downloadFinishedAt = System.currentTimeMillis();
                }
            });
        } catch (RuntimeException rejected) {
            downloadStatus = "FAILED";
            downloadMessage = "Could not start historical data worker: " + rejected.getMessage();
            downloadFinishedAt = System.currentTimeMillis();
        }
        return downloadSnapshot();
    }

    public Map<String, Object> getDownloadStatus() { return downloadSnapshot(); }

    private Map<String, Object> downloadSnapshot() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", downloadStatus);
        result.put("message", downloadMessage);
        result.put("startedAt", downloadStartedAt);
        result.put("finishedAt", downloadFinishedAt);
        result.put("running", "RUNNING".equals(downloadStatus));
        return result;
    }

    private void downloadInternal() throws Exception {
        if (isBlank(apiKey) || isBlank(apiSession)) {
            throw new IllegalStateException("Breeze download enabled but BREEZE_API_KEY or BREEZE_API_SESSION is missing. "
                    + "Set the values as environment variables; do not commit credentials.");
        }

        root = Paths.get(dataDirectory).toAbsolutePath().normalize();
        Files.createDirectories(root);
        loadDailyUsageCounter();

        Map<String, String> stockCodeByExchangeSymbol = loadBreezeStockCodeMap();
        List<String> symbols = loadRequestedSymbols();
        if (symbols.size() != 364) {
            throw new IllegalStateException("Expected exactly 364 unique BUY symbols from the supplied tradebook; found "
                    + symbols.size() + ". Refusing to run with an incomplete/changed universe.");
        }

        String sessionToken = resolveSessionToken();
        System.out.println("Breeze historical download starting: symbols=" + symbols.size()
                + ", dates=2026-11-25..2026-11-27, window=09:15-15:00 IST, interval=1second");
        System.out.println("Output: " + root.resolve("parquet"));
        System.out.println("Daily Breeze API request budget: " + dailyRequestLimit
                + " (current usage: " + requestsUsedToday + ")");

        int completed = 0;
        int skipped = 0;
        int unresolved = 0;
        boolean quotaReached = false;
        List<String> unresolvedSymbols = new ArrayList<>();
        List<String> failedStockDays = new ArrayList<>();

        for (String symbol : symbols) {
            if (quotaReached) {
                break;
            }
            String breezeCode = stockCodeByExchangeSymbol.get(symbol);
            if (isBlank(breezeCode)) {
                unresolved++;
                unresolvedSymbols.add(symbol);
                continue;
            }

            for (LocalDate date : downloadDates()) {
                Path output = parquetPath(symbol, date);
                if (isNonEmptyParquet(output)) {
                    skipped++;
                    continue;
                }
                try {
                    if (downloadOneSymbolDate(symbol, breezeCode, date, sessionToken)) {
                        completed++;
                    } else {
                        System.err.println("Incomplete download retained for resume: " + symbol + " " + date);
                        if (requestsUsedToday >= dailyRequestLimit) {
                            quotaReached = true;
                            break;
                        }
                    }
                } catch (DailyLimitReachedException e) {
                    quotaReached = true;
                    break;
                } catch (Exception e) {
                    String failure = symbol + "," + date + "," + e.getClass().getSimpleName() + "," + e.getMessage();
                    failedStockDays.add(failure);
                    System.err.println("Failed " + symbol + " " + date + "; will retry on next run: " + e.getMessage());
                }
            }
        }

        Files.write(root.resolve("unresolved-symbols.txt"), unresolvedSymbols,
                StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        Files.write(root.resolve("failed-stock-days.csv"), failedStockDays,
                StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        System.out.println("Breeze historical download pass finished. Completed stock-days=" + completed
                + ", already complete=" + skipped + ", unresolved symbols=" + unresolved
                + ", failed stock-days=" + failedStockDays.size()
                + ", API calls used today=" + requestsUsedToday + "/" + dailyRequestLimit
                + (quotaReached ? " (daily quota cap reached; rerun next quota day)" : ""));
        if (unresolved > 0) {
            System.err.println("Some tradebook symbols were not found in the ICICI security master. "
                    + "See " + root.resolve("unresolved-symbols.txt"));
        }
        System.out.println("A later manual run resumes from successful chunk files and skips completed Parquet files.");
    }

    private String resolveSessionToken() throws Exception {
        Map<String, String> body = new LinkedHashMap<>();
        body.put("SessionToken", apiSession.trim());
        body.put("AppKey", apiKey.trim());

        String payload = mapper.writeValueAsString(body);
        HttpGetWithEntity request = new HttpGetWithEntity();
        request.setURI(URI.create(CUSTOMER_DETAILS_URL));
        request.setHeader("Accept", "application/json");
        request.setHeader("Content-Type", "application/json");
        request.setEntity(new StringEntity(payload, ContentType.APPLICATION_JSON));
        String responseBody;
        try (CloseableHttpClient client = HttpClients.createDefault();
             CloseableHttpResponse response = client.execute(request)) {
            HttpEntity responseEntity = response.getEntity();
            responseBody = responseEntity == null ? "" : EntityUtils.toString(responseEntity, StandardCharsets.UTF_8);
        }
        JsonNode json = mapper.readTree(responseBody);
        JsonNode success = json.path("Success");
        if (success.isTextual()) {
            success = mapper.readTree(success.asText());
        }
        JsonNode token = success.path("session_token");
        if (token.isMissingNode() || token.isNull() || isBlank(token.asText())) {
            throw new IllegalStateException("Breeze CustomerDetails did not return a session_token: "
                    + safeError(json));
        }
        return token.asText();
    }

    private Map<String, String> loadBreezeStockCodeMap() throws Exception {
        Path cached = root.resolve("StockScriptNew.csv");
        if (!Files.exists(cached) || Files.size(cached) == 0) {
            String csv = restTemplate.getForObject(SECURITY_MASTER_URL, String.class);
            if (isBlank(csv)) {
                throw new IOException("Could not download ICICI Direct NSE security master.");
            }
            Files.write(cached, csv.getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        }

        Map<String, String> result = new HashMap<>();
        try (CSVReader reader = new CSVReader(new InputStreamReader(
                Files.newInputStream(cached), StandardCharsets.UTF_8))) {
            String[] row;
            boolean header = true;
            while ((row = reader.readNext()) != null) {
                if (header) {
                    header = false;
                    continue;
                }
                // This column mapping matches the official Breeze Java SDK getNames() implementation:
                // ISEC stock code at column 1, exchange/NSE symbol at column 60.
                if (row.length <= 60) {
                    continue;
                }
                String isecCode = unquote(row[1]);
                String exchangeSymbol = unquote(row[60]);
                if (!isBlank(isecCode) && !isBlank(exchangeSymbol)) {
                    result.put(exchangeSymbol.toUpperCase(Locale.ROOT), isecCode.toUpperCase(Locale.ROOT));
                }
            }
        }
        if (result.isEmpty()) {
            throw new IOException("ICICI security master was downloaded but no NSE symbol mappings were parsed.");
        }
        return result;
    }

    private List<String> loadRequestedSymbols() throws Exception {
        List<String> symbols = new ArrayList<>();
        try (InputStream in = getClass().getResourceAsStream(
                "/historical/buy-symbols-2026-11-25_27.csv")) {
            if (in == null) {
                throw new FileNotFoundException("Missing bundled BUY-symbol universe CSV.");
            }
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                boolean header = true;
                Set<String> unique = new LinkedHashSet<>();
                while ((line = reader.readLine()) != null) {
                    if (header) {
                        header = false;
                        continue;
                    }
                    String symbol = line.trim().toUpperCase(Locale.ROOT);
                    if (!symbol.isEmpty()) {
                        unique.add(symbol);
                    }
                }
                symbols.addAll(unique);
            }
        }
        return symbols;
    }

    private boolean downloadOneSymbolDate(String symbol, String breezeCode, LocalDate date,
                                          String sessionToken) throws Exception {
        LocalDateTime start = LocalDateTime.of(date, START_TIME);
        LocalDateTime endExclusive = LocalDateTime.of(date, END_TIME);
        List<Path> chunkFiles = new ArrayList<>();
        int chunk = 0;

        while (start.isBefore(endExclusive)) {
            // Use inclusive endpoints with a one-second overlap. Deduplication during Parquet
            // assembly removes the overlap and keeps each second exactly once.
            LocalDateTime end = start.plusSeconds(MAX_CANDLES_PER_REQUEST - 1L);
            if (end.isAfter(endExclusive)) {
                end = endExclusive;
            }

            Path chunkFile = chunkPath(symbol, date, chunk);
            chunkFiles.add(chunkFile);
            if (!isValidChunkFile(chunkFile)) {
                if (requestsUsedToday >= dailyRequestLimit) {
                    System.err.println("Daily API budget reached. Stop now; rerun on the next quota day to resume.");
                    return false;
                }
                String response = fetchChunk(breezeCode, start, end, sessionToken);
                JsonNode json = mapper.readTree(response);
                JsonNode success = json.path("Success");
                if (!success.isArray() || success.isEmpty()) {
                    throw new IOException("Breeze returned zero candles for " + symbol + " " + date + " chunk " + chunk
                            + ". Check timestamp format, stock code and API response. " + safeError(json));
                }
                Files.createDirectories(chunkFile.getParent());
                Files.write(chunkFile, response.getBytes(StandardCharsets.UTF_8),
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }

            chunk++;
            if (!end.isBefore(endExclusive)) {
                break;
            }
            start = end; // overlap the boundary second so endpoint inclusivity cannot create a gap
        }

        writeParquet(symbol, breezeCode, date, chunkFiles, parquetPath(symbol, date));
        return true;
    }

    private String fetchChunk(String stockCode, LocalDateTime from, LocalDateTime to,
                              String sessionToken) throws Exception {
        Exception last = null;
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            if (requestsUsedToday >= dailyRequestLimit) {
                throw new DailyLimitReachedException("Daily Breeze API request budget reached.");
            }
            waitForRateLimit();
            consumeDailyRequest();
            try {
                URI uri = UriComponentsBuilder.fromHttpUrl(API_BASE)
                        .queryParam("interval", "1second")
                        .queryParam("from_date", toUtc(from))
                        .queryParam("to_date", toUtc(to))
                        .queryParam("stock_code", stockCode)
                        .queryParam("exchange_code", "NSE")
                        .queryParam("product_type", "cash")
                        .build().encode().toUri();

                HttpHeaders headers = new HttpHeaders();
                headers.setContentType(MediaType.APPLICATION_JSON);
                headers.set("apikey", apiKey.trim());
                headers.set("X-SessionToken", sessionToken);
                ResponseEntity<String> response = restTemplate.exchange(
                        uri, HttpMethod.GET, new org.springframework.http.HttpEntity<>(headers), String.class);
                JsonNode json = mapper.readTree(response.getBody());
                if (json.path("Status").asInt(200) != 200 || !json.path("Error").isNull()) {
                    throw new IOException("Breeze historical API error: " + safeError(json));
                }
                JsonNode success = json.path("Success");
                if (!success.isArray()) {
                    throw new IOException("Breeze historical API returned no Success array: " + safeError(json));
                }
                if (success.isEmpty()) {
                    throw new IOException("Breeze returned an empty candle array (Status=200), stock code " + stockCode
                            + ", requested " + from + " to " + to + ". " + safeError(json));
                }
                return response.getBody();
            } catch (RestClientException | IOException e) {
                if (e instanceof DailyLimitReachedException) {
                    throw e;
                }
                last = e;
                if (attempt < MAX_RETRIES) {
                    Thread.sleep(attempt * 1500L);
                }
            }
        }
        throw new IOException("Breeze historical request failed after " + MAX_RETRIES + " attempts.", last);
    }

    private void writeParquet(String symbol, String breezeCode, LocalDate date,
                              List<Path> chunkFiles, Path destination) throws Exception {
        TreeMap<LocalDateTime, JsonNode> candles = new TreeMap<>();
        LocalDateTime lower = LocalDateTime.of(date, START_TIME);
        LocalDateTime upper = LocalDateTime.of(date, END_TIME);

        for (Path chunkFile : chunkFiles) {
            JsonNode json = mapper.readTree(chunkFile.toFile());
            JsonNode rows = json.path("Success");
            if (!rows.isArray()) {
                throw new IOException("Invalid cached Breeze chunk: " + chunkFile);
            }
            for (JsonNode row : rows) {
                String rawTime = row.path("datetime").asText("");
                if (rawTime.isEmpty()) {
                    continue;
                }
                LocalDateTime timestamp;
                try {
                    timestamp = LocalDateTime.parse(rawTime, SOURCE_TIME);
                } catch (Exception ignored) {
                    // Some Breeze responses may use ISO-8601; parse that without assuming a timezone.
                    timestamp = LocalDateTime.parse(rawTime.replace("Z", ""));
                }
                if (!timestamp.isBefore(lower) && timestamp.isBefore(upper)) {
                    candles.put(timestamp, row);
                }
            }
        }

        if (candles.isEmpty()) {
            throw new IOException("Refusing to create an empty Parquet file for " + symbol + " " + date
                    + ". No candles fell inside [09:15, 15:00) IST; inspect cached JSON and timestamps.");
        }

        Path parent = destination.getParent();
        Files.createDirectories(parent);
        Path temporary = destination.resolveSibling(destination.getFileName().toString() + ".tmp");
        Files.deleteIfExists(temporary);

        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(
                new org.apache.hadoop.fs.Path(temporary.toUri()))
                .withSchema(PARQUET_SCHEMA)
                .withConf(new Configuration())
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .build()) {
            for (Map.Entry<LocalDateTime, JsonNode> entry : candles.entrySet()) {
                JsonNode row = entry.getValue();
                GenericRecord record = new GenericData.Record(PARQUET_SCHEMA);
                record.put("symbol", symbol);
                record.put("breezeStockCode", breezeCode);
                record.put("tradingDate", date.toString());
                record.put("timestampIst", entry.getKey().format(SOURCE_TIME));
                record.put("open", numeric(row.path("open")));
                record.put("high", numeric(row.path("high")));
                record.put("low", numeric(row.path("low")));
                record.put("close", numeric(row.path("close")));
                record.put("volume", (long) numeric(row.path("volume")));
                writer.write(record);
            }
        }

        try {
            Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(temporary, destination, StandardCopyOption.REPLACE_EXISTING);
        }
        System.out.println("Saved " + candles.size() + " 1-second candles: " + destination);
    }

    private boolean isValidChunkFile(Path path) {
        if (!Files.exists(path) || path.toFile().length() == 0) {
            return false;
        }
        try {
            JsonNode json = mapper.readTree(path.toFile());
            JsonNode success = json.path("Success");
            return success.isArray() && !success.isEmpty()
                    && json.path("Status").asInt(200) == 200
                    && (json.path("Error").isNull() || json.path("Error").isMissingNode());
        } catch (Exception e) {
            return false;
        }
    }

    private void loadDailyUsageCounter() throws IOException {
        String today = LocalDate.now(IST).toString();
        Path usageDir = root.resolve("usage");
        Files.createDirectories(usageDir);
        usageFile = usageDir.resolve("requests-" + today + ".txt");
        if (Files.exists(usageFile)) {
            String value = new String(Files.readAllBytes(usageFile), StandardCharsets.UTF_8).trim();
            requestsUsedToday = value.isEmpty() ? 0 : Integer.parseInt(value);
        }
    }

    private void consumeDailyRequest() throws IOException {
        requestsUsedToday++;
        Files.write(usageFile, String.valueOf(requestsUsedToday).getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    private void waitForRateLimit() throws InterruptedException {
        if (lastRequestNanos != 0L) {
            long elapsed = System.nanoTime() - lastRequestNanos;
            long minimum = TimeUnit.MILLISECONDS.toNanos(requestDelayMs);
            long remaining = minimum - elapsed;
            if (remaining > 0) {
                TimeUnit.NANOSECONDS.sleep(remaining);
            }
        }
        lastRequestNanos = System.nanoTime();
    }

    private List<LocalDate> downloadDates() {
        return Arrays.asList(LocalDate.of(2026, 11, 25),
                LocalDate.of(2026, 11, 26), LocalDate.of(2026, 11, 27));
    }

    private Path chunkPath(String symbol, LocalDate date, int chunk) {
        return root.resolve("staging").resolve(date.toString()).resolve(symbol)
                .resolve(String.format(Locale.ROOT, "chunk-%02d.json", chunk));
    }

    private Path parquetPath(String symbol, LocalDate date) {
        return root.resolve("parquet").resolve(date.toString()).resolve(symbol + ".parquet");
    }

    // Breeze V2 examples use India-market wall-clock fields with a literal Z suffix.
    // Do not convert 09:15 IST to 03:45Z: that shifts the request before market open.
    private String toUtc(LocalDateTime istTime) {
        return istTime.format(API_TIME);
    }

    private boolean isNonEmptyParquet(Path path) throws IOException {
        if (!Files.exists(path) || Files.size(path) == 0) return false;
        try {
            ParquetMetadata metadata = ParquetFileReader.readFooter(
                    new Configuration(), new org.apache.hadoop.fs.Path(path.toUri()));
            return metadata.getBlocks().stream().mapToLong(block -> block.getRowCount()).sum() > 0;
        } catch (Exception e) {
            System.err.println("Existing Parquet is empty/corrupt and will be rebuilt: " + path);
            return false;
        }
    }

    private static final class HttpGetWithEntity extends HttpEntityEnclosingRequestBase {
        @Override
        public String getMethod() {
            return "GET";
        }
    }

    private static final class DailyLimitReachedException extends IOException {
        private DailyLimitReachedException(String message) {
            super(message);
        }
    }

    private static double numeric(JsonNode node) {
        if (node == null || node.isNull()) {
            return 0.0d;
        }
        if (node.isNumber()) {
            return node.asDouble();
        }
        try {
            return Double.parseDouble(node.asText().replace(",", "").trim());
        } catch (Exception e) {
            return 0.0d;
        }
    }

    private static String unquote(String value) {
        return value == null ? "" : value.trim().replaceAll("^\\\"|\\\"$", "");
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static String safeError(JsonNode json) {
        JsonNode error = json.path("Error");
        if (error.isMissingNode() || error.isNull()) {
            return "no error detail";
        }
        return error.asText(error.toString());
    }
}
