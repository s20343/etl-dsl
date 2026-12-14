package com.etldsl.cli;

import com.etldsl.backend.CredentialRedactor;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.regex.Pattern;

/** Filters application and framework output sent through the CLI's console streams. */
final class CliOutput extends OutputStream {
    private static final Pattern FRAME = Pattern.compile(
            "(?:\\d{4}/\\d{2}/\\d{2} [^\\r\\n]*? - .*? - )?\\s*(?:at [\\w.$/<>]+\\([^\\r\\n]*\\)|\\.\\.\\. \\d+ more)\\s*");
    private final PrintStream target;
    private final CredentialRedactor credentials;
    private final boolean debug;
    private final ByteArrayOutputStream line = new ByteArrayOutputStream();

    CliOutput(PrintStream target, CredentialRedactor credentials, boolean debug) {
        this.target = target;
        this.credentials = credentials;
        this.debug = debug;
    }

    PrintStream stream() {
        return new PrintStream(this, true, target.charset());
    }

    @Override public synchronized void write(int content) {
        line.write(content);
        if (content == '\n') finishLine();
    }

    @Override public synchronized void write(byte[] bytes, int offset, int length) {
        int start = offset;
        int end = offset + length;
        for (int i = start; i < end; i++) {
            if (bytes[i] == '\n') {
                line.write(bytes, start, i - start + 1);
                finishLine();
                start = i + 1;
            }
        }
        line.write(bytes, start, end - start);
    }

    synchronized void finishLine() {
        if (line.size() == 0) return;
        var text = line.toString(target.charset());
        line.reset();
        if (debug || !FRAME.matcher(text).matches()) target.print(credentials.redact(text));
        target.flush();
    }
}
