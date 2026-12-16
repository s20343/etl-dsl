package com.etldsl.backend;

import java.util.Objects;

/** Description and typed causes shared by application diagnostics. */
public final class FailureDetails {
    private FailureDetails() {}

    public static String message(Throwable failure) {
        var message = Objects.toString(failure.getMessage(), failure.getClass().getSimpleName());
        int trace = message.indexOf("\n\tat ");
        return trace < 0 ? message : message.substring(0, trace);
    }

    public static <T extends Throwable> T cause(Throwable failure, Class<T> type) {
        for (var current = failure; current != null; current = current.getCause()) {
            if (type.isInstance(current)) return type.cast(current);
        }
        return null;
    }
}
