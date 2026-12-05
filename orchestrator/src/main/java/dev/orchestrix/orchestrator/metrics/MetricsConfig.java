package dev.orchestrix.orchestrator.metrics;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Enables the scheduled database sampling behind {@link QueueMetrics}. */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
class MetricsConfig {}
