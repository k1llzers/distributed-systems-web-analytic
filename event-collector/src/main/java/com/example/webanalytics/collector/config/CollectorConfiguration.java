package com.example.webanalytics.collector.config;

import com.example.webanalytics.contracts.WebEventCodec;
import java.time.Clock;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(CollectorProperties.class)
public class CollectorConfiguration {

    /** Server time for receivedAt and the timestamp upper bound; injectable for tests. */
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    WebEventCodec webEventCodec(Clock clock) {
        return new WebEventCodec(clock);
    }
}
