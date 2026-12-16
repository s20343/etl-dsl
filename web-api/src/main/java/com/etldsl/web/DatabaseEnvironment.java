package com.etldsl.web;

import com.etldsl.ast.Ast;
import com.etldsl.backend.CredentialRedactor;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
final class DatabaseEnvironment {
    private final Map<String, String> allowed;
    private final Map<String, String> values;
    private final CredentialRedactor redactor = new CredentialRedactor();

    @Autowired DatabaseEnvironment(@Value("${etl.web.database-variables:}") String configured) {
        this(configured, System.getenv());
    }

    DatabaseEnvironment(String configured, Map<String, String> environment) {
        var roles = new LinkedHashMap<String, String>();
        for (String property : new String[]{"HOST", "PORT", "DATABASE", "USER", "PASSWORD"}) {
            roles.put("ETL_PG_" + property, property);
        }
        for (String entry : configured.split(",")) {
            if (entry.isBlank()) continue;
            String[] parts = entry.trim().split("=", -1);
            if (parts.length != 2 || !parts[0].matches("HOST|PORT|DATABASE|USER|PASSWORD")
                    || !parts[1].matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw new IllegalArgumentException("Invalid web PostgreSQL variable allowlist.");
            }
            String previous = roles.putIfAbsent(parts[1], parts[0]);
            if (previous != null && !previous.equals(parts[0])) {
                throw new IllegalArgumentException("Each allowed PostgreSQL variable must have one role.");
            }
        }
        allowed = Map.copyOf(roles);
        var configuredValues = new LinkedHashMap<String, String>();
        roles.forEach((name, role) -> {
            String value = environment.get(name);
            if (value != null) {
                configuredValues.put(name, value);
                if (role.equals("PASSWORD")) redactor.include(value);
            }
        });
        values = Map.copyOf(configuredValues);
    }

    void preflight(Ast.Program program) {
        for (var connection : program.connections()) {
            for (var property : connection.properties()) {
                if (!property.name().equals(allowed.get(property.environment()))) {
                    throw new ApiFailure(403, "DATABASE_CONFIGURATION",
                            "This PostgreSQL environment reference is not permitted for " + property.name() + ".",
                            property.position());
                }
            }
        }
    }

    Map<String, String> values() { return values; }
    CredentialRedactor redactor() { return redactor; }
    void addPasswordsTo(CredentialRedactor target) {
        allowed.forEach((name, role) -> {
            if (role.equals("PASSWORD")) target.include(values.get(name));
        });
    }
}
