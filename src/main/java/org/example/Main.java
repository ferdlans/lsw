package org.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

public class Main {

    // ========== 可配置参数 ==========
    private static final String BASE_URL = "https://t.10jqka.com.cn/lgt/post/open/api/forum/content/v1/recent";
    private static final String MARKET_ID = "17";
    private static final int PAGE_SIZE = 8;
    private static final int REQUESTS_PER_SECOND = 1;
    private static final String COOKIE_FILE = "cookie.txt";
    private static final String STOCK_FILE = "stock.txt";
    private static final int MAX_RETRY = 100;                   // 403最大重试次数
    private static final long BASE_BACKOFF_MS = 3000;         // 退避基础等待(ms)
    private static final long JITTER_MS = 1000;               // 随机抖动范围(ms)
    private static final long THREAD_STAGGER_MS = 2000;       // 线程错开启动间隔(ms)
    private static final int BATCH_SIZE = 20;                 // 每批请求数
    private static final long BATCH_COOLDOWN_MS = 30000;      // 每批之间的冷却时间(ms)
    // ================================

    private static final ObjectMapper mapper = new ObjectMapper();
    private static final Random random = new Random();
    // 全局请求计数器，用于批次冷却
    private static int globalRequestCount = 0;
    private static final String[] USER_AGENTS = {
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15"
    };

    // 全局速率信号量，控制所有线程的总请求频率
    private static Semaphore rateLimiter;
    private static long lastPermitTime = 0;

    public static void main(String[] args) throws Exception {
        String cookie = loadCookie();
        List<String> codes = loadStockCodes();

        rateLimiter = new Semaphore(REQUESTS_PER_SECOND, true);

        ExecutorService executor = Executors.newFixedThreadPool(Math.min(codes.size(), 4));
        int index = 0;

        for (int i = 0; i < codes.size(); i++) {
            final String code = codes.get(i);

            String dateStr = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
            Path outputDir = Paths.get(dateStr);
            Files.createDirectories(outputDir);
            Path outputPath = outputDir.resolve(code + "_" + dateStr + ".txt");

            // 如果文件已存在，跳过该股票
            if (Files.exists(outputPath)) {
                System.out.println("[" + code + "] 文件已存在，跳过: " + outputPath);
                continue;
            }

            final int staggerIndex = index;
            index++;
            executor.submit(() -> {
                try {
                    // 错开各线程启动时间，避免同时发起请求
                    Thread.sleep((long) staggerIndex * THREAD_STAGGER_MS);
                    fetchStock(code, cookie,outputPath);
                } catch (Exception e) {
                    System.err.println("[" + code + "] 抓取异常: " + e.getMessage());
                }
            });
        }

        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.HOURS);
        System.out.println("全部抓取完成!");
    }

    /**
     * 全局速率控制 + 批次冷却：每BATCH_SIZE次请求后主动休息BATCH_COOLDOWN_MS
     */
    private static synchronized void acquireRate() throws InterruptedException {
        globalRequestCount++;
        // 每批请求后主动冷却，重置服务端限流窗口
        if (globalRequestCount % BATCH_SIZE == 0) {
            System.out.println("[冷却] 已完成" + globalRequestCount + "次请求, 主动冷却" + (BATCH_COOLDOWN_MS / 1000) + "s...");
            Thread.sleep(BATCH_COOLDOWN_MS);
        }
        long now = System.currentTimeMillis();
        long minInterval = 1000L / REQUESTS_PER_SECOND;
        long elapsed = now - lastPermitTime;
        if (lastPermitTime > 0 && elapsed < minInterval) {
            Thread.sleep(minInterval - elapsed);
        }
        lastPermitTime = System.currentTimeMillis();
    }

    private static void fetchStock(String code, String cookie,Path outputPath) throws Exception {
        System.out.println("[" + code + "] 开始执行 ");
        String outputFile = outputPath.toString();
        List<String> contents = new ArrayList<>();
        LocalDateTime now = LocalDateTime.now();
        // 收盘时间(15:00)作为起始：15点前用昨天15点，15点后用今天15点
        LocalDateTime closeTime = now.getHour() >= 15
                ? LocalDate.now().atTime(15, 0)
                : LocalDate.now().minusDays(1).atTime(15, 0);
        long todayStart = closeTime.atZone(ZoneId.systemDefault()).toEpochSecond() * 1000;

        HttpClient client = HttpClient.newHttpClient();
        Long lasttime = 0L;
        Long lastid = 0L;
        int page = 1;

        System.out.println("[" + code + "] 开始抓取, 输出文件: " + outputFile);

        while (true) {
            String url = String.format("%s?page=%d&page_size=%d&pid=%d&time=%d&sort=publish&code=%s",
                    BASE_URL, page, PAGE_SIZE, lastid, lasttime, code);

            String ua = USER_AGENTS[random.nextInt(USER_AGENTS.length)];

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("Cookie", cookie)
                    .header("User-Agent", ua)
                    .header("Referer", "https://t.10jqka.com.cn/")
                    .header("Accept", "application/json, text/plain, */*")
                    .GET()
                    .build();

            System.out.println("[" + code + "] 请求第 " + page + " 页...");

            HttpResponse<String> response = null;
            int retryCount = 0;

            // 带403重试的请求
            while (retryCount <= MAX_RETRY) {
                acquireRate(); // 全局速率控制

                try {
                    response = client.send(request, HttpResponse.BodyHandlers.ofString());
                } catch (IOException | InterruptedException e) {
                    System.err.println("[" + code + "] 请求失败: " + e.getMessage());
                    retryCount++;
                    if (retryCount <= MAX_RETRY) {
                        Thread.sleep(BASE_BACKOFF_MS + random.nextLong(JITTER_MS));
                    }
                    continue;
                }

                if (response.statusCode() == 200) {
                    break; // 成功，跳出重试
                }

                if (response.statusCode() == 403) {
                    retryCount++;
                    long backoff = BASE_BACKOFF_MS * (1L << (retryCount - 1)) + random.nextLong(JITTER_MS) ;
                    if (backoff >= 6000) {
                        backoff = 6000;
                    }
                    System.err.println("[" + code + "] 403被限流, 第" + retryCount + "次重试, 等待" + (backoff / 1000) + "s...");
                    Thread.sleep(backoff);
                } else {
                    System.err.println("[" + code + "] HTTP状态码: " + response.statusCode() + ", 停止");
                    break;
                }
            }

            if (response == null || response.statusCode() != 200) {
                System.err.println("[" + code + "] 重试耗尽或非200响应, 跳过第" + page + "页");
                break;
            }

            JsonNode root;
            try {
                root = mapper.readTree(response.body());
            } catch (Exception e) {
                System.err.println("[" + code + "] JSON解析失败: " + e.getMessage());
                break;
            }

            if (root.path("status_code").asInt(-1) != 0) {
                System.err.println("[" + code + "] 接口错误: " + root.path("status_msg").asText());
                break;
            }

            JsonNode feed = root.path("data").path("feed");
            if (feed.isMissingNode() || !feed.isArray() || feed.isEmpty()) {
                System.out.println("[" + code + "] 没有更多数据");
                break;
            }

            boolean hasDataToday = false;
            boolean hasOldData = false;

            for (JsonNode item : feed) {
                long ctime = item.path("info").path("ctime").asLong(0);
                if (ctime >= todayStart) {
                    hasDataToday = true;
                    String content = item.path("abstract").path("content").asText("");
                    content = content.replaceAll("<img[^>]*>", "");
                    contents.add(content);
                } else {
                    hasOldData = true;
                }
            }

            if (!hasDataToday && hasOldData) {
                System.out.println("[" + code + "] 已到达今天之前的数据");
                break;
            }

            page++;
            lasttime = root.path("data").path("last_time").asLong();
            lastid = root.path("data").path("last_id").asLong();

            // 请求间隔加随机抖动
            long intervalMs = 1000L / REQUESTS_PER_SECOND + random.nextLong(JITTER_MS);
            Thread.sleep(intervalMs);
        }

        // 用 / 拼接所有 content 写入文件
        String output = String.join("\n", contents);
        Files.writeString(Paths.get(outputFile), output);
        System.out.println("[" + code + "] 完成! 共 " + contents.size() + " 条, 已保存到: " + outputFile);
    }

    private static String loadCookie() throws IOException {
        Path path = Paths.get(COOKIE_FILE);
        if (!Files.exists(path)) {
            throw new RuntimeException("Cookie文件不存在: " + COOKIE_FILE);
        }
        return Files.readString(path).trim();
    }

    private static List<String> loadStockCodes() throws IOException {
        Path path = Paths.get(STOCK_FILE);
        if (!Files.exists(path)) {
            throw new RuntimeException("股票代码文件不存在: " + STOCK_FILE);
        }
        String content = Files.readString(path).trim();
        List<String> codes = new ArrayList<>();
        for (String s : content.split("[,，\r\n]+")) {
            String code = s.trim();
            if (!code.isEmpty()) {
                codes.add(code);
            }
        }
        return codes;
    }
}
