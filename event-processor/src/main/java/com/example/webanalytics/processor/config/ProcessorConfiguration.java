package com.example.webanalytics.processor.config;

import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class ProcessorConfiguration {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
