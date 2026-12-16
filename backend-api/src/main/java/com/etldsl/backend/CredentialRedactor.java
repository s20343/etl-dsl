package com.etldsl.backend;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** Masks resolved PostgreSQL passwords and common authentication fields in display text. */
public final class CredentialRedactor {
    private static final String MASK = "[redacted]";
    private static final Pattern USER_INFO = Pattern.compile("(?i)([a-z][a-z0-9+.-]*://)[^/\\s@]*:[^/\\s@]+@");
    private static final Pattern PASSWORD_FIELD = Pattern.compile(
            "(?i)(\\b(?:password|passwd|pwd|sslpassword)\\s*[=:]\\s*)(?:\\[redacted\\]|\"(?:\\\\.|[^\"\\\\])*\"|'(?:\\\\.|[^'\\\\])*'|[^\\s,;&#}\\]]+)");
    private volatile List<String> values = List.of();

    public synchronized void include(String password) {
        if (password == null || password.isEmpty()) return;
        var url = URLEncoder.encode(password, StandardCharsets.UTF_8);
        var escaped = password.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
        values = Stream.concat(values.stream(), Stream.concat(password.lines(),
                        Stream.of(password, escaped, url, url.replace("+", "%20"))))
                .filter(value -> !value.isEmpty()).distinct().sorted(Comparator.comparingInt(String::length).reversed()).toList();
    }

    public String redact(String text) {
        if (text == null) return null;
        text = USER_INFO.matcher(text).replaceAll("$1" + MASK + "@");
        text = PASSWORD_FIELD.matcher(text).replaceAll("$1" + MASK);
        return redactValues(text);
    }

    /** Use when literal application data must otherwise be preserved. */
    public String redactValues(String text) {
        if (text == null) return null;
        for (String value : values) text = text.replace(value, MASK);
        return text;
    }
}
