package com.example.webanalytics.processor.fault;

import com.example.webanalytics.processor.EventProcessorApplication;
import com.example.webanalytics.processor.storage.EventRowWriter;
import java.util.TimeZone;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;

/**
 * Test-only fault fixture for T12 (docs/04 §1): the real Processor application in its own JVM, with one change:
 * right after the first batch INSERT succeeds, the process halts like {@code kill -9}, i.e. before the listener
 * returns, so the container never commits the batch's offsets and the consumer never leaves the group cleanly.
 *
 * <p>Lives only in the test source set; the production jar, image and Compose files have no fault hook.
 * Registered programmatically (no Spring annotations), so component scanning in other tests never sees it.
 */
public final class CrashAfterInsertProcessor {

    public static final String MARKER = "FAULT-INJECTION: batch INSERT succeeded, halting before commit, rows=";
    public static final int EXIT_CODE = 137;

    private CrashAfterInsertProcessor() {
    }

    public static void main(String[] args) {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        SpringApplication app = new SpringApplication(EventProcessorApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        app.addInitializers(context -> context.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof EventRowWriter writer) {
                    return (EventRowWriter) batch -> {
                        writer.write(batch);
                        System.out.println(MARKER + batch.size());
                        System.out.flush();
                        Runtime.getRuntime().halt(EXIT_CODE);
                    };
                }
                return bean;
            }
        }));
        app.run(args);
    }
}
