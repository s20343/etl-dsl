package com.etldsl.semantic;

import com.etldsl.ir.Plan;
import com.etldsl.types.Schema;
import com.etldsl.types.Type;

import java.io.IOException;
import java.util.Map;

/** Supplies ordered source metadata, using declared overrides when available. */
@FunctionalInterface
public interface SourceSchemaResolver {
    Schema infer(Plan.Endpoint source, Map<String, Type> overrides) throws IOException;
}
