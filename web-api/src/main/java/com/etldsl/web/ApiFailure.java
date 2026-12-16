package com.etldsl.web;

import com.etldsl.diagnostics.Position;

final class ApiFailure extends RuntimeException {
    final int status;
    final String category;
    final Position position;

    ApiFailure(int status, String category, String message) { this(status, category, message, null); }

    ApiFailure(int status, String category, String message, Position position) {
        super(message);
        this.status = status;
        this.category = category;
        this.position = position;
    }
}
