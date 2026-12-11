package com.etldsl.backend;

/** A private output whose final destination is touched only by publish. */
public abstract class DestinationStage implements AutoCloseable {
    public abstract void add(Object[] row) throws Exception;
    public abstract void publish() throws Exception;
    @Override public abstract void close() throws Exception;

    public final void complete(boolean ready) throws Exception {
        try (this) {
            if (ready) publish();
        }
    }
}
