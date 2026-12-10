package com.satyam.trading2.scheduler;

import com.satyam.trading2.service.MomentumTradingCoordinator;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@RequiredArgsConstructor
public class MomentumTradingScheduler {
    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private static final DateTimeFormatter INTERVAL_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd@HH:mm:ss");

    // Dedicated pool so momentum cycles never compete with the ForkJoin common pool
    // (used by parallel streams and other CompletableFuture work).
    private static final ExecutorService CYCLE_EXECUTOR = Executors.newFixedThreadPool(4, new ThreadFactory() {
        private final AtomicInteger sequence = new AtomicInteger(1);
        @Override public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "momentum-cycle-" + sequence.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        }
    });

    // Skip-if-busy: at most one two-second cycle runs or waits at any time.
    private final AtomicBoolean twoSecondCycleInFlight = new AtomicBoolean(false);

    private final MomentumTradingCoordinator coordinator;
    @Scheduled(cron="1-59/2 15-19 9 * * MON-FRI",zone="Asia/Kolkata") public void batch091501To091959(){runEveryTwoSeconds();}
    @Scheduled(cron="0 20 9 * * MON-FRI",zone="Asia/Kolkata") public void batch0920(){run("09:20",50000);}
    @Scheduled(cron="0 25 9 * * MON-FRI",zone="Asia/Kolkata") public void batch0925(){run("09:25",25000);}
    @Scheduled(cron="0 30 9 * * MON-FRI",zone="Asia/Kolkata") public void batch0930(){run("09:30",25000);}
    @Scheduled(cron="0 0 10 * * MON-FRI",zone="Asia/Kolkata") public void batch1000(){run("10:00",15000);}
    @Scheduled(cron="0 30 10 * * MON-FRI",zone="Asia/Kolkata") public void batch1030(){run("10:30",15000);}
    @Scheduled(cron="0 0 11 * * MON-FRI",zone="Asia/Kolkata") public void batch1100(){run("11:00",15000);}
    @Scheduled(cron="0 30 11 * * MON-FRI",zone="Asia/Kolkata") public void batch1130(){run("11:30",15000);}
    @Scheduled(cron="0 0 12 * * MON-FRI",zone="Asia/Kolkata") public void batch1200(){run("12:00",10000);}
    @Scheduled(cron="0 0 13 * * MON-FRI",zone="Asia/Kolkata") public void batch1300(){run("13:00",10000);}
    @Scheduled(cron="0 0 14 * * MON-FRI",zone="Asia/Kolkata") public void batch1400(){run("14:00",10000);}
    private void run(String slot,double budget){
        String executionId = java.time.LocalDate.now(ZONE) + "@" + slot;
        CompletableFuture.runAsync(() -> coordinator.executeScheduled(slot, executionId, budget), CYCLE_EXECUTOR);
    }

    private void runEveryTwoSeconds(){
        LocalDateTime interval = LocalDateTime.now(ZONE).withNano(0);
        String slot = interval.toLocalTime().format(DateTimeFormatter.ofPattern("HH:mm:ss"));
        String executionId = interval.format(INTERVAL_FORMAT);
        long triggerEpochMs = System.currentTimeMillis();
        System.out.println("[BUY-OBS] SCHEDULER_TRIGGERED executionId=" + executionId
                + " triggerEpochMs=" + triggerEpochMs + " thread=" + Thread.currentThread().getName());
        if (!twoSecondCycleInFlight.compareAndSet(false, true)) {
            System.out.println("[BUY-OBS] CYCLE_SKIPPED executionId=" + executionId
                    + " reason=PREVIOUS_CYCLE_IN_FLIGHT");
            return;
        }
        try {
            CompletableFuture.runAsync(() -> {
                long asyncStartEpochMs = System.currentTimeMillis();
                System.out.println("[BUY-OBS] SCHEDULER_ASYNC_STARTED executionId=" + executionId
                        + " queueDelayMs=" + (asyncStartEpochMs - triggerEpochMs)
                        + " thread=" + Thread.currentThread().getName());
                try {
                    coordinator.executeScheduled(slot, executionId, 50000, triggerEpochMs, asyncStartEpochMs);
                } catch (RuntimeException failure) {
                    System.err.println("[BUY-OBS] SCHEDULED_CYCLE_FAILED executionId=" + executionId
                            + " error=" + failure.getMessage());
                    throw failure;
                } finally {
                    twoSecondCycleInFlight.set(false);
                }
            }, CYCLE_EXECUTOR);
        } catch (RuntimeException submissionFailure) {
            twoSecondCycleInFlight.set(false);
            throw submissionFailure;
        }
    }
}