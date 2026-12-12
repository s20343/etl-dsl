package com.etldsl.ir;

import java.io.Serializable;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;

/** Validated CSV connector options shared by inference, execution, and native exports. */
public record CsvOptions(String delimiter, boolean header, String encoding, List<String> nullValues)
        implements Serializable {
    public static final CsvOptions DEFAULT = new CsvOptions(",", true, StandardCharsets.UTF_8.name(), List.of());

    public CsvOptions {
        if (delimiter.codePointCount(0, delimiter.length()) != 1
                || delimiter.codePoints().anyMatch(c -> c == '"' || c == '\uFEFF' || Character.isISOControl(c) && c != '\t')) {
            throw new IllegalArgumentException("CSV DELIMITER must be one character other than a quote, BOM, or control character (tab is allowed).");
        }
        Charset charset;
        try {
            charset = Charset.forName(encoding);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Unsupported CSV ENCODING '" + encoding + "'.", invalid);
        }
        if (!charset.canEncode() || !charset.newEncoder().canEncode(delimiter + "\"\r\n")) {
            throw new IllegalArgumentException("CSV ENCODING '" + encoding + "' must support CSV punctuation and the delimiter.");
        }
        encoding = charset.name();
        nullValues = List.copyOf(nullValues);
        var seen = new HashSet<String>();
        for (String marker : nullValues) {
            if (marker.codePoints().allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c))
                    || marker.contains(delimiter) || marker.indexOf('"') >= 0
                    || marker.indexOf('\r') >= 0 || marker.indexOf('\n') >= 0 || marker.indexOf('\0') >= 0
                    || marker.indexOf('\uFEFF') >= 0 || !charset.newEncoder().canEncode(marker)) {
                throw new IllegalArgumentException("Each CSV NULL VALUES marker must be nonblank and encodable as one unquoted field.");
            }
            if (!seen.add(marker)) throw new IllegalArgumentException("Duplicate CSV NULL VALUES marker '" + marker + "'.");
        }
    }

    public Charset charset() {
        return Charset.forName(encoding);
    }
}
