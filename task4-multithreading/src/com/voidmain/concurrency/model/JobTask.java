package com.voidmain.concurrency.model;

public class JobTask {
    private final String jobId;
    private final String taskName;
    private final long processingMillis;

    public JobTask(String jobId, String taskName, long processingMillis) {
        if (jobId == null || jobId.isBlank()) {
            throw new IllegalArgumentException("Job ID cannot be empty.");
        }
        if (taskName == null || taskName.isBlank()) {
            throw new IllegalArgumentException("Task name cannot be empty.");
        }
        if (processingMillis < 0) {
            throw new IllegalArgumentException("Processing time cannot be negative.");
        }
        this.jobId = jobId.trim();
        this.taskName = taskName.trim();
        this.processingMillis = processingMillis;
    }

    public String getJobId() {
        return jobId;
    }

    public String getTaskName() {
        return taskName;
    }

    public long getProcessingMillis() {
        return processingMillis;
    }

    @Override
    public String toString() {
        return String.format("[%s] %s (%dms)", jobId, taskName, processingMillis);
    }
}