package com.orchestrator.config;

import java.time.Clock;
import java.time.Duration;

import org.springframework.boot.web.client.ClientHttpRequestFactories;
import org.springframework.boot.web.client.ClientHttpRequestFactorySettings;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestClient;

@Configuration
public class AppConfig {

    /**
     * A single injectable clock so timestamp generation is deterministic in tests.
     */
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * HTTP client used by workers to dispatch jobs downstream. Hard timeouts are essential
     * here: a hung downstream must fail the dispatch (and later trigger a retry), not pin a
     * worker thread forever.
     */
    @Bean
    public RestClient downstreamRestClient(RestClient.Builder builder) {
        ClientHttpRequestFactorySettings settings = ClientHttpRequestFactorySettings.DEFAULTS
                .withConnectTimeout(Duration.ofSeconds(2))
                .withReadTimeout(Duration.ofSeconds(15));
        return builder.requestFactory(ClientHttpRequestFactories.get(settings)).build();
    }
}
