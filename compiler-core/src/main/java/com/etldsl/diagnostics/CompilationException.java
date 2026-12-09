package com.etldsl.diagnostics;

public final class CompilationException extends RuntimeException {
    private final Position position;

    public CompilationException(String stage, Position position, String detail) {
        super(position + " " + stage + " error: " + detail);
        this.position = position;
    }

    public Position position() {
        return position;
    }
}
