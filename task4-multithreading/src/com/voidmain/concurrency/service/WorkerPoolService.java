package com.voidmain.concurrency.service;

import com.voidmain.concurrency.model.JobTask;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class WorkerPoolService {
    private final int workerCount;
    private final AtomicInteger completedCount = new AtomicInteger(0);
    private final AtomicInteger failedCount = new AtomicInteger(0);
    private final ConcurrentMap<String, String> jobStatusMap = new ConcurrentHashMap<>();
    private final Object logLock = new Object();

    public WorkerPoolService(int workerCount) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("Worker count must be greater than zero.");
        }
        this.workerCount = workerCount;
    }

    public void processJobs(List<JobTask> jobs) {
        ExecutorService executor = Executors.newFixedThreadPool(workerCount);
        List<Future<String>> futures;

        try {
            List<Callable<String>> callables = jobs.stream()
                    .map(job -> (Callable<String>) () -> executeSingleJob(job))
                    .toList();

            futures = executor.invokeAll(callables);

            for (int i = 0; i < futures.size(); i++) {
                JobTask job = jobs.get(i);
                try {
                    String result = futures.get(i).get();
                    synchronized (logLock) {
                        System.out.println("  -> " + result);
                    }
                } catch (ExecutionException ex) {
                    failedCount.incrementAndGet();
                    jobStatusMap.put(job.getJobId(), "FAILED: " + ex.getCause().getMessage());
                    synchronized (logLock) {
                        System.err.println("  -> [" + job.getJobId() + "] Error: " + ex.getCause().getMessage());
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    failedCount.incrementAndGet();
                    System.err.println("Supervisor interrupted while waiting for " + job.getJobId());
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            System.err.println("Job batch execution interrupted.");
        } finally {
            shutdownExecutor(executor);
        }
    }

    private String executeSingleJob(JobTask job) throws Exception {
        String threadName = Thread.currentThread().getName();
        jobStatusMap.put(job.getJobId(), "RUNNING on " + threadName);

        synchronized (logLock) {
            System.out.println("[" + threadName + "] Started " + job);
        }

        if ("FAIL".equalsIgnoreCase(job.getTaskName())) {
            throw new IllegalStateException("Simulated worker failure during " + job.getJobId());
        }

        Thread.sleep(job.getProcessingMillis());

        int doneNow = completedCount.incrementAndGet();
        jobStatusMap.put(job.getJobId(), "COMPLETED");
        return String.format("%s finished on %s (Total completed: %d)", job.getJobId(), threadName, doneNow);
    }

    private void shutdownExecutor(ExecutorService executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public int getCompletedCount() {
        return completedCount.get();
    }

    public int getFailedCount() {
        return failedCount.get();
    }

    public ConcurrentMap<String, String> getJobStatusMap() {
        return jobStatusMap;
    }
}