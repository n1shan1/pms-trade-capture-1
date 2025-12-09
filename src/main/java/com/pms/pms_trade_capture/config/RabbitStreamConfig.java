package com.pms.pms_trade_capture.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.rabbitmq.stream.Environment;

import lombok.Getter;

@Configuration
public class RabbitStreamConfig {
    @Value("${app.rabbit.stream.host}")
    private String streamHost;

    @Value("${app.rabbit.stream.port}")
    private int streamPort;

    @Getter
    @Value("${app.rabbit.stream.name}")
    private String streamName;

    @Getter
    @Value("${app.rabbit.stream.consumer-name}")
    private String consumerName;

    @Bean(destroyMethod = "close")
    public Environment rabbitStreamEnvironment() {
        return Environment.builder()
                .host(streamHost)
                .port(streamPort)
                .build();
    }

    @Bean
    public String streamDeclaration(Environment rabbitStreamEnvironment) {
        try {
            rabbitStreamEnvironment.streamCreator().stream(streamName).create();
            return "stream-declared";
        } catch (Exception e) {
            return "stream-already-exists";
        }
    }

}
