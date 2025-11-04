package com.example.backend.batch.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.util.Scanner;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class BatchController implements CommandLineRunner {

    private final JobLauncher jobLauncher;
    private final Job studentImportJob;
    private final Job employeeImportJob;

    @Override
    public void run(String... args) throws Exception {

        Scanner s = new Scanner(System.in);

        log.info("=== Backend Application Started ===");
        System.out.print("배치 실행을 하시겠습니까? (yes/no): ");
        String startCommand = s.nextLine().trim().toLowerCase();

        if (!startCommand.equals("yes")) {
            System.out.println("배치 실행을 건너뜁니다.");
            return;
        }

        boolean continueBatch = true;

        while (continueBatch) {
            System.out.println("=== Backend Application Started ===");
            System.out.println("Available commands:");
            System.out.println("  'student batch' - Run student import batch");
            System.out.println("  'employee batch' - Run employee import batch");
            System.out.println("  'exit' - Shutdown batchController");
            System.out.println("=====================================");

            Scanner scanner = new Scanner(System.in);

            while (true) {
                System.out.print("Enter command > ");
                String command = scanner.nextLine().trim().toLowerCase();

                switch (command) {
                    case "student batch":
                        runStudentImportBatch();
                        break;

                    case "employee batch":
                        runEmployeeImportBatch();
                        break;

                    case "exit":
                        log.info("Shutting down batchController...");
                        continueBatch = false;
                        System.out.println("배치 실행을 종료합니다.");
                        break;

                    default:
                        log.warn("Unknown command: '{}'. Type 'help' for available commands.", command);
                        break;
                }

                // 배치 실행 후 추가 질문
                System.out.print("다른 배치를 실행하시겠습니까? (yes/no): ");
                String again = scanner.nextLine().trim().toLowerCase();
                if (!again.equals("yes")) {
                    continueBatch = false;
                    System.out.println("배치 실행을 종료합니다.");
                    break;
                }
            }
        }
    }

    private void runStudentImportBatch() {
        try {
            log.info("Starting Student Import Batch Job...");

            JobParameters jobParameters = new JobParametersBuilder()
                    .addLong("startTime", System.currentTimeMillis())
                    // 중복 batch 인식 방지를 위해 UUID 추가 : 같은 csv 파일이라도 실행될 때마다 새로운 batch로 인식하게 함.
                    .addString("uniqueId", UUID.randomUUID().toString())
                    .toJobParameters();

            var jobExecution = jobLauncher.run(studentImportJob, jobParameters);
            log.info("Batch job completed with status: {}", jobExecution.getStatus());

            if (jobExecution.getStatus().isUnsuccessful()) {
                log.error("Batch job failed!");
                jobExecution.getAllFailureExceptions().forEach(ex ->
                        log.error("Failure: ", ex));
            } else {
                log.info("✅ Batch job completed successfully!");
            }

        } catch (Exception e) {
            log.error("❌ Error running batch job", e);
        }
    }

    private void runEmployeeImportBatch() {
        try {
            log.info("Starting Employee Import Batch Job...");

            JobParameters jobParameters = new JobParametersBuilder()
                    .addLong("startTime", System.currentTimeMillis())
                    // 중복 batch 인식 방지를 위해 UUID 추가 : 같은 csv 파일이라도 실행될 때마다 새로운 batch로 인식하게 함.
                    .addString("uniqueId", UUID.randomUUID().toString())
                    .toJobParameters();

            var jobExecution = jobLauncher.run(employeeImportJob, jobParameters);
            log.info("Batch job completed with status: {}", jobExecution.getStatus());

            if (jobExecution.getStatus().isUnsuccessful()) {
                log.error("Batch job failed!");
                jobExecution.getAllFailureExceptions().forEach(ex ->
                        log.error("Failure: ", ex));
            } else {
                log.info("✅ Batch job completed successfully!");
            }

        } catch (Exception e) {
            log.error("❌ Error running batch job", e);
        }
    }
}