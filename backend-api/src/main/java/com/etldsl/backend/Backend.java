package com.etldsl.backend;

import com.etldsl.ir.Plan;
import java.nio.file.Path;

public interface Backend {
    String name();
    void run(Plan plan, ExecutionContext context) throws Exception;

    interface NativeCompiler extends Backend {
        Path compile(Plan plan, ExecutionContext context) throws Exception;
    }
}
