package io.mwone.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point of the single-JAR local middleware simulator.
 */
@SpringBootApplication
public class MwInOneApplication {

    public static void main(String[] args) {
        SpringApplication.run(MwInOneApplication.class, args);
    }
}