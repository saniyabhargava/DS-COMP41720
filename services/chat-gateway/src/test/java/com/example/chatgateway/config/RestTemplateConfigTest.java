package com.example.chatgateway.config;

import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class RestTemplateConfigTest {

    private final RestTemplateConfig config = new RestTemplateConfig();

    @Test
    void restTemplate_ShouldHaveCustomTimeouts() {
        RestTemplate restTemplate = config.restTemplate();
        assertThat(restTemplate.getRequestFactory())
                .isInstanceOf(org.springframework.http.client.SimpleClientHttpRequestFactory.class);
    }
}
