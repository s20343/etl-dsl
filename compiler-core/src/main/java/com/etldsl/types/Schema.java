package com.etldsl.types;

import java.util.List;

public record Schema(List<Field> fields) {
    public Schema { fields = List.copyOf(fields); }

    public record Field(String name, Type type) {}

    public List<String> names() {
        return fields.stream().map(Field::name).toList();
    }

    public Field field(String name) {
        return fields.stream().filter(field -> field.name().equals(name)).findFirst().orElse(null);
    }
}
