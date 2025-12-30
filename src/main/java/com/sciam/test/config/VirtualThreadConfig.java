package com.sciam.test.config;

import org.springframework.context.annotation.Bean;

import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

/** exxcutor basé surVT, chaque tache = vt
 * threads sont légers
 * code simple et maintenable
 */
public class VirtualThreadConfig {
    @Bean
    public Executor taskExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }
}
