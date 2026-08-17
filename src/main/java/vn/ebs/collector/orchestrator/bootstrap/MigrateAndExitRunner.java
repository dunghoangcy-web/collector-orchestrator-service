package vn.ebs.collector.orchestrator.bootstrap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/** Flyway migrates during context startup; this just exits once that has happened (role=migrate). */
@Component
@Profile("migrate")
public class MigrateAndExitRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(MigrateAndExitRunner.class);

    private final ApplicationContext context;

    public MigrateAndExitRunner(ApplicationContext context) {
        this.context = context;
    }

    @Override
    public void run(ApplicationArguments args) {
        log.info("Migration hoàn tất, thoát tiến trình (role=migrate)");
        System.exit(SpringApplication.exit(context, () -> 0));
    }
}
