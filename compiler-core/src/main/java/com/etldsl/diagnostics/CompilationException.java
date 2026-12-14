package com.etldsl.diagnostics;

public final class CompilationException extends RuntimeException {
    private final Position position;
    private final String stage;
    private final String detail;
    private final String suggestion;

    public CompilationException(String stage, Position position, String detail) {
        this(stage, position, detail, null);
    }

    public CompilationException(String stage, Position position, String detail, String suggestion) {
        super((position == null ? "" : position + " ") + stage + " error: " + detail);
        this.position = position;
        this.stage = stage;
        this.detail = detail;
        this.suggestion = suggestion;
    }

    public Position position() {
        return position;
    }

    public String stage() { return stage; }
    public String detail() { return detail; }
    public String suggestion() { return suggestion; }
}
