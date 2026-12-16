package com.voidmain.concurrency;

import com.voidmain.concurrency.model.JobTask;
import com.voidmain.concurrency.service.WorkerPoolService;
import java.util.List;

public class Main {
    public static void main(String[] args) {
        List<JobTask> jobs = List.of(
                new JobTask("JOB-1", "Generate Invoice PDF", 400),
                new JobTask("JOB-2", "Send Email Digest", 250),
                new JobTask("JOB-3", "Sync Inventory Cache", 350),
                new JobTask("JOB-4", "FAIL", 150),
                new JobTask("JOB-5", "Archive Audit Logs", 300)
        );

        System.out.println("=== Starting Concurrent Job Processor (3 Worker Threads) ===");
        WorkerPoolService service = new WorkerPoolService(3);
        service.processJobs(jobs);

        System.out.println("\n=== Execution Summary ===");
        System.out.println("Completed jobs : " + service.getCompletedCount());
        System.out.println("Failed jobs    : " + service.getFailedCount());
        System.out.println("Final statuses : " + service.getJobStatusMap());
    }
}