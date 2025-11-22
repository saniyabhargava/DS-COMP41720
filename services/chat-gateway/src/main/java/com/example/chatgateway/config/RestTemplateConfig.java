package com.example.chatgateway.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

@Configuration
public class RestTemplateConfig {

    @Bean
    public RestTemplate restTemplate() {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        // sensible defaults — tune as needed
        factory.setConnectTimeout(2_000); // 2s
        factory.setReadTimeout(5_000);    // 5s
        return new RestTemplate(factory);
    }
}
