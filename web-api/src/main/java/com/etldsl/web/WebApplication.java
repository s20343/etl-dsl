package com.etldsl.web;

import com.etldsl.backend.RedactedOutput;
import com.etldsl.backend.CredentialRedactor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.core.env.Environment;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.autoconfigure.jackson.Jackson2ObjectMapperBuilderCustomizer;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;

@SpringBootApplication
public class WebApplication {
    public static void main(String[] args) {
        var redactor = new CredentialRedactor();
        redactor.include(System.getenv("ETL_PG_PASSWORD"));
        System.setOut(new RedactedOutput(System.out, redactor, true).stream());
        System.setErr(new RedactedOutput(System.err, redactor, true).stream());
        var app = new SpringApplication(WebApplication.class);
        app.addListeners((org.springframework.context.ApplicationListener<
                org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent>) event -> {
            Environment environment = event.getEnvironment();
            new DatabaseEnvironment(environment.getProperty("etl.web.database-variables", "")).addPasswordsTo(redactor);
        });
        app.run(args);
    }

    @Bean Jackson2ObjectMapperBuilderCustomizer strictRequests() {
        return builder -> builder.featuresToDisable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .featuresToEnable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                DeserializationFeature.FAIL_ON_TRAILING_TOKENS, JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .postConfigurer(mapper -> {
                    mapper.getFactory().setStreamReadConstraints(com.fasterxml.jackson.core.StreamReadConstraints.builder()
                            .maxNestingDepth(24).maxStringLength(ApiModels.MAX_SOURCE).maxNumberLength(128).build());
                    mapper.coercionConfigFor(com.fasterxml.jackson.databind.type.LogicalType.Integer)
                            .setCoercion(com.fasterxml.jackson.databind.cfg.CoercionInputShape.String,
                                    com.fasterxml.jackson.databind.cfg.CoercionAction.Fail);
                    mapper.coercionConfigFor(com.fasterxml.jackson.databind.type.LogicalType.Textual)
                        .setCoercion(com.fasterxml.jackson.databind.cfg.CoercionInputShape.Integer,
                                com.fasterxml.jackson.databind.cfg.CoercionAction.Fail)
                        .setCoercion(com.fasterxml.jackson.databind.cfg.CoercionInputShape.Float,
                                com.fasterxml.jackson.databind.cfg.CoercionAction.Fail)
                        .setCoercion(com.fasterxml.jackson.databind.cfg.CoercionInputShape.Boolean,
                                com.fasterxml.jackson.databind.cfg.CoercionAction.Fail);
                });
    }
}
