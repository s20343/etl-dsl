package com.etldsl.semantic;

import com.etldsl.ast.Ast;
import com.etldsl.diagnostics.CompilationException;
import com.etldsl.diagnostics.Position;
import com.etldsl.ir.CsvOptions;
import com.etldsl.ir.Plan;
import com.etldsl.parser.AstParser;
import com.etldsl.types.Schema;
import com.etldsl.types.Schema.Field;
import com.etldsl.types.TextFormat;
import com.etldsl.types.Type;
import com.etldsl.types.TypeConversions;
import com.etldsl.types.TypeValues;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class EtlCompiler {
    public Plan compile(String source) {
        return compile(source, (endpoint, overrides) -> {
            throw new IOException("SCHEMA INFER requires source access. Use the CLI or supply a source schema resolver.");
        });
    }

    public Plan compile(String source, SourceSchemaResolver schemas) {
        return compile(source, schemas, Map.of());
    }

    /** A null override explicitly binds a typed NULL. All other values are literal text. */
    public Plan compile(String source, SourceSchemaResolver schemas, Map<String, String> overrides) {
        return compile(new AstParser().parse(source), schemas, overrides);
    }

    public Plan compile(Ast.Program program, SourceSchemaResolver schemas, Map<String, String> overrides) {
        return new Analysis(schemas, PipelineParameters.bind(program, overrides)).compile(program);
    }

    /** Checks all bound endpoints before any schema resolver can open a source. */
    public Plan compile(Ast.Program program, SourceSchemaResolver schemas, Map<String, String> overrides,
                        java.util.function.Consumer<BoundEndpoint> preflight) {
        var analysis = new Analysis(schemas, PipelineParameters.bind(program, overrides));
        program.connections().forEach(analysis::connection);
        for (var statement : program.statements()) {
            switch (statement) {
                case Ast.Source source -> preflight.accept(new BoundEndpoint(
                        analysis.endpoint(source.endpoint(), true), true, source.position()));
                case Ast.Output output -> preflight.accept(new BoundEndpoint(
                        analysis.endpoint(output.endpoint(), false), false, output.position()));
                case Ast.Transform ignored -> { }
            }
        }
        return analysis.compileStatements(program);
    }

    public record BoundEndpoint(Plan.Endpoint endpoint, boolean source, Position position) {}

    private static CompilationException error(Position position, String detail) {
        return new CompilationException("Semantic", position, detail);
    }

    private static final class Analysis {
        private final SourceSchemaResolver schemas;
        private final Map<String, Plan.Literal> parameters;
        private final Map<String, Plan.PgConnection> connections = new LinkedHashMap<>();
        private final Map<String, Plan.Dataset> datasets = new LinkedHashMap<>();
        private final List<Plan.Output> outputs = new ArrayList<>();
        private final Set<Plan.Endpoint> destinations = new HashSet<>();

        private Analysis(SourceSchemaResolver schemas, Map<String, Plan.Literal> parameters) {
            this.schemas = schemas;
            this.parameters = parameters;
        }

        Plan compile(Ast.Program program) {
            program.connections().forEach(this::connection);
            return compileStatements(program);
        }

        private Plan compileStatements(Ast.Program program) {
            for (var statement : program.statements()) {
                switch (statement) {
                    case Ast.Source source -> define(source.name(), source.position(), source(source));
                    case Ast.Transform transform -> define(transform.name(), transform.position(), transform(transform));
                    case Ast.Output output -> output(output);
                }
            }
            if (outputs.isEmpty()) throw error(new Position(1, 1), "Pipeline requires at least one OUTPUT.");
            return new Plan(program.name(), List.copyOf(datasets.values()), outputs);
        }

        private void connection(Ast.Connection declaration) {
            var name = declaration.name().toLowerCase(java.util.Locale.ROOT);
            if (connections.containsKey(name)) {
                throw error(declaration.position(), "Duplicate PostgreSQL connection '" + declaration.name() + "'.");
            }
            var properties = new LinkedHashMap<String, String>();
            for (var property : declaration.properties()) {
                if (!property.environment().matches("[A-Za-z_][A-Za-z_0-9]*")) {
                    throw error(property.position(), "Invalid environment-variable name for " + property.name() + ".");
                }
                if (properties.putIfAbsent(property.name(), property.environment()) != null) {
                    throw error(property.position(), "Duplicate " + property.name() + " for connection '" + declaration.name() + "'.");
                }
            }
            for (var property : List.of("HOST", "PORT", "DATABASE", "USER", "PASSWORD")) {
                if (!properties.containsKey(property)) {
                    throw error(declaration.position(), "Connection '" + declaration.name() + "' requires " + property + " ENV.");
                }
            }
            connections.put(name, new Plan.PgConnection(declaration.name(), properties.get("HOST"),
                    properties.get("PORT"), properties.get("DATABASE"), properties.get("USER"), properties.get("PASSWORD")));
        }

        private void output(Ast.Output output) {
            var input = dataset(output.dataset(), output.position());
            var endpoint = endpoint(output.endpoint(), false);
            if (output.mode() != null && endpoint.format() != Plan.Format.POSTGRESQL) {
                throw error(output.position(), "OUTPUT MODE applies to PostgreSQL destinations.");
            }
            if (output.createIfMissing() && endpoint.format() != Plan.Format.POSTGRESQL) {
                throw error(output.position(), "CREATE IF NOT EXISTS applies to PostgreSQL destinations.");
            }
            int batchSize = Plan.Output.DEFAULT_BATCH_SIZE;
            if (output.batchSize() != null) {
                if (endpoint.format() != Plan.Format.POSTGRESQL) {
                    throw error(output.position(), "BATCH SIZE applies to PostgreSQL destinations.");
                }
                try {
                    batchSize = Integer.parseInt(output.batchSize());
                } catch (NumberFormatException failure) {
                    throw error(output.position(), Plan.Output.batchSizeRequirement());
                }
                if (batchSize < 1 || batchSize > Plan.Output.MAX_BATCH_SIZE) {
                    throw error(output.position(), Plan.Output.batchSizeRequirement());
                }
            }
            if (!destinations.add(new Plan.Endpoint(endpoint.format(), endpoint.location(), CsvOptions.DEFAULT, endpoint.connection()))) {
                throw error(output.position(), "Duplicate output destination '" + endpoint.location() + "'.");
            }
            if (!output.mapping().isEmpty()) {
                if (endpoint.format() != Plan.Format.POSTGRESQL) {
                    throw error(output.position(), "OUTPUT MAP applies to PostgreSQL destinations. Use SELECT to name file output columns.");
                }
                var fields = new LinkedHashMap<String, Field>();
                var selections = new ArrayList<Plan.Selection>();
                for (var mapping : output.mapping()) {
                    var source = find(input, mapping.column(), mapping.position());
                    addField(fields, mapping.alias(), source.type(), mapping.position());
                    selections.add(new Plan.Selection(mapping.alias(), new Plan.Column(source.name(), source.type())));
                }
                var projection = new Plan.Projection("$map" + (outputs.size() + 1), schema(fields), input.name(),
                        selections, output.position());
                datasets.put(projection.name(), projection);
                input = projection;
            }
            var mode = output.mode() == null ? Plan.LoadMode.APPEND : Plan.LoadMode.valueOf(output.mode());
            if (mode == Plan.LoadMode.UPSERT && output.keys().isEmpty()) {
                throw error(output.position(), "MODE UPSERT requires KEY (destination_column, ...).");
            }
            if (mode != Plan.LoadMode.UPSERT && !output.keys().isEmpty()) {
                throw error(output.position(), "OUTPUT KEY requires MODE UPSERT.");
            }
            var keys = new HashSet<String>();
            for (var key : output.keys()) {
                if (!input.schema().names().contains(key)) {
                    throw error(output.position(), "UPSERT key '" + key + "' must name a mapped destination column.");
                }
                if (!keys.add(key)) throw error(output.position(), "Duplicate UPSERT key column '" + key + "'.");
            }
            outputs.add(new Plan.Output(input.name(), input.schema(), endpoint, mode, output.keys(),
                    output.createIfMissing(), batchSize, output.position()));
        }

        private void define(String name, Position position, Plan.Dataset dataset) {
            if (datasets.putIfAbsent(name, dataset) != null) {
                throw error(position, "Duplicate dataset '" + name + "'.");
            }
            if (dataset instanceof Plan.Recoverable stage && stage.errors().action() == Plan.ErrorAction.REJECT) {
                var fields = new LinkedHashMap<String, Field>();
                if (stage instanceof Plan.Source) {
                    stage.schema().names().forEach(column -> addField(fields, column, Type.STRING, position));
                } else {
                    datasets.get(stage.inputs().getFirst()).schema().fields().forEach(field -> fields.put(field.name(), field));
                }
                for (String column : Plan.ERROR_COLUMNS) {
                    if (fields.keySet().stream().anyMatch(column::equalsIgnoreCase)) {
                        throw error(position, "Rejected dataset diagnostic column '" + column
                                + "' conflicts with an input column. Rename the input column before using REJECT.");
                    }
                    addField(fields, column, Type.STRING, position);
                }
                String rejected = stage.errors().rejected();
                define(rejected, position, new Plan.Rejected(rejected, schema(fields), name, position));
            }
        }

        private Plan.ErrorPolicy errorPolicy(Ast.ErrorPolicy policy) {
            if (policy == null) return Plan.ErrorPolicy.FAIL;
            var action = Plan.ErrorAction.valueOf(policy.action());
            Plan.ErrorThreshold threshold = null;
            if (policy.limit() != null) {
                if (action == Plan.ErrorAction.FAIL) {
                    throw error(policy.position(), "MAX ERRORS requires ON ERROR SKIP or REJECT.");
                }
                var limit = new BigDecimal(policy.limit());
                if (policy.percent()) {
                    if (limit.signum() < 0 || limit.compareTo(BigDecimal.valueOf(100)) > 0) {
                        throw error(policy.position(), "MAX ERRORS PERCENT must be between 0 and 100.");
                    }
                } else if (limit.signum() < 0 || !policy.limit().matches("[+]?[0-9]+")
                        || limit.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
                    throw error(policy.position(), "MAX ERRORS must be a nonnegative whole count within LONG range.");
                }
                threshold = new Plan.ErrorThreshold(limit, policy.percent());
            }
            return new Plan.ErrorPolicy(action, policy.rejected(), threshold);
        }

        private Plan.Dataset dataset(String name, Position position) {
            var result = datasets.get(name);
            if (result == null) {
                var available = datasets.isEmpty() ? "" : "\nAvailable datasets: " + String.join(", ", datasets.keySet());
                throw new CompilationException("Semantic", position, "Unknown dataset '" + name + "'." + available,
                        "Check the name and declare the dataset before using it.");
            }
            return result;
        }

        private Plan.Endpoint endpoint(Ast.Endpoint ast, boolean source) {
            if (ast.query() && (!source || ast.format() != Ast.Format.POSTGRESQL)) {
                throw error(ast.position(), "QUERY requires a PostgreSQL source.");
            }
            if (ast.directory() && (!source || ast.format() == Ast.Format.POSTGRESQL)) {
                throw error(ast.position(), "DIRECTORY requires a CSV or JSON source.");
            }
            var value = (Plan.Literal) expression(ast.location(), null);
            if (!value.type().isString() || value.value() == null) {
                throw error(ast.location().position(), "A connector location requires a non-NULL STRING.");
            }
            var location = (String) value.value();
            var selection = Plan.FileSelection.SINGLE;
            if (ast.query()) {
                try {
                    PostgresQuery.validate(location);
                } catch (IllegalArgumentException invalid) {
                    throw error(ast.location().position(), invalid.getMessage());
                }
            } else if (ast.format() == Ast.Format.POSTGRESQL) {
                if (!location.matches("[A-Za-z_][A-Za-z_0-9]*(\\.[A-Za-z_][A-Za-z_0-9]*)?")) {
                    throw error(ast.position(), "PostgreSQL location must be table or schema.table.");
                }
                if (!location.contains(".")) location = "public." + location;
            } else {
                selection = fileSelection(ast, source, location);
                if (selection == Plan.FileSelection.GLOB) location = location.replace('\\', '/');
            }
            Plan.PgConnection connection = null;
            if (ast.connection() != null) {
                if (ast.format() != Ast.Format.POSTGRESQL) {
                    throw error(ast.position(), "CONNECTION applies only to PostgreSQL endpoints.");
                }
                connection = connections.get(ast.connection().toLowerCase(java.util.Locale.ROOT));
                if (connection == null) throw error(ast.position(), "Unknown PostgreSQL connection '" + ast.connection() + "'.");
            }
            return new Plan.Endpoint(Plan.Format.valueOf(ast.format().name()), location, csvOptions(ast, source),
                    connection, ast.query(), selection);
        }

        private Plan.FileSelection fileSelection(Ast.Endpoint ast, boolean source, String location) {
            if (location.isBlank() || location.chars().anyMatch(c -> c < 32)
                    || location.contains("{") || location.contains("}") || location.contains("?")
                    || location.contains("[") || location.contains("]")) {
                throw error(ast.position(), "Use a nonempty local file path. Patterns support only '*'.");
            }
            boolean wildcard = location.contains("*");
            if (!ast.directory() && !wildcard) return Plan.FileSelection.SINGLE;
            if (!source || ast.directory() && wildcard) {
                throw error(ast.position(), "Wildcards apply only to CSV or JSON source paths without DIRECTORY.");
            }
            var path = location.replace('\\', '/');
            if (path.startsWith("//") || path.contains("://")) {
                throw error(ast.position(), "Multiple-file sources require a local directory.");
            }
            if (ast.directory()) return Plan.FileSelection.DIRECTORY;
            int slash = path.lastIndexOf('/');
            if (path.indexOf('*') < slash || path.contains("**") || path.substring(slash + 1).contains(":")) {
                throw error(ast.position(), "Use '*' in the file name only. Recursive '**' is unsupported.");
            }
            return Plan.FileSelection.GLOB;
        }

        private CsvOptions csvOptions(Ast.Endpoint endpoint, boolean source) {
            if (endpoint.csvOptions().isEmpty()) return CsvOptions.DEFAULT;
            var specified = new HashSet<String>();
            String delimiter = CsvOptions.DEFAULT.delimiter();
            boolean header = CsvOptions.DEFAULT.header();
            String encoding = CsvOptions.DEFAULT.encoding();
            List<String> nullValues = List.of();
            for (var option : endpoint.csvOptions()) {
                if (endpoint.format() != Ast.Format.CSV) {
                    throw error(option.position(), "CSV options apply only to CSV endpoints.");
                }
                if (!specified.add(option.name())) throw error(option.position(), "Duplicate CSV " + option.name() + " option.");
                switch (option.name()) {
                    case "DELIMITER" -> delimiter = option.arguments().getFirst();
                    case "HEADER" -> header = Boolean.parseBoolean(option.arguments().getFirst());
                    case "ENCODING" -> encoding = option.arguments().getFirst();
                    case "NULL" -> {
                        if (!source) throw error(option.position(), "NULL VALUES applies only to CSV sources.");
                        nullValues = option.arguments();
                    }
                    default -> throw new IllegalStateException("Unknown CSV option " + option.name());
                }
            }
            try {
                return new CsvOptions(delimiter, header, encoding, nullValues);
            } catch (IllegalArgumentException invalid) {
                throw error(endpoint.position(), invalid.getMessage());
            }
        }

        private Plan.Source source(Ast.Source source) {
            var fields = new LinkedHashMap<String, Field>();
            var formats = new LinkedHashMap<String, TextFormat>();
            for (var field : source.fields()) {
                addField(fields, field.name(), field.type(), field.position());
                if (field.format() != null) {
                    if (source.endpoint().format() == Ast.Format.POSTGRESQL) {
                        throw error(field.format().position(), "Use FORMAT on a CSV or JSON column or in a CAST of text.");
                    }
                    formats.put(field.name(), parseFormat(field.type(), field.format()));
                }
            }
            var endpoint = endpoint(source.endpoint(), true);
            var errors = errorPolicy(source.errors());
            if (errors.recovers() && endpoint.format() == Plan.Format.POSTGRESQL) {
                throw error(source.errors().position(), "SOURCE ON ERROR SKIP or REJECT requires a CSV source or a JSON source.");
            }
            if (!source.infer()) return new Plan.Source(source.name(), schema(fields), endpoint, formats, errors, source.position());
            if (endpoint.format() == Plan.Format.CSV && !endpoint.csv().header()) {
                throw error(source.position(), "CSV HEADER FALSE requires an explicit SCHEMA.");
            }

            var overrides = new LinkedHashMap<String, Type>();
            fields.forEach((name, field) -> overrides.put(name, field.type()));
            Schema inferred;
            try {
                inferred = schemas.infer(endpoint, Map.copyOf(overrides));
            } catch (IOException | IllegalArgumentException failure) {
                var diagnostic = error(source.position(), "Cannot infer schema for '" + source.name() + "'. " + failure.getMessage());
                diagnostic.initCause(failure);
                throw diagnostic;
            }
            var resolved = new LinkedHashMap<String, Field>();
            for (var field : inferred.fields()) {
                if (!field.name().matches("[A-Za-z_][A-Za-z_0-9]*")) {
                    throw error(source.position(), "Inferred column '" + field.name() + "' is not a DSL identifier.");
                }
                addField(resolved, field.name(), overrides.getOrDefault(field.name(), field.type()), source.position());
            }
            for (var field : source.fields()) {
                if (!resolved.containsKey(field.name())) {
                    throw error(field.position(), "Unknown override column '" + field.name() + "' in '" + source.name() + "'.");
                }
            }
            return new Plan.Source(source.name(), schema(resolved), endpoint, formats, errors, source.position());
        }

        private TextFormat parseFormat(Type type, Ast.FormatClause format) {
            try {
                return TextFormat.parse(type, format.text());
            } catch (IllegalArgumentException invalid) {
                throw error(format.position(), invalid.getMessage());
            }
        }

        private Plan.Dataset transform(Ast.Transform transform) {
            var name = transform.name();
            var pos = transform.position();
            return switch (transform.operation()) {
                case Ast.Filter filter -> {
                    var input = dataset(filter.input(), pos);
                    var predicate = resolved(expression(filter.predicate(), input), Type.BOOLEAN);
                    require(Type.BOOLEAN, predicate, filter.predicate().position(), "FILTER predicate");
                    yield new Plan.Filter(name, input.schema(), input.name(), predicate, pos);
                }
                case Ast.Validate validation -> validate(transform, dataset(validation.input(), pos), validation);
                case Ast.Quality quality -> quality(transform, quality);
                case Ast.Profile profile -> profile(transform, dataset(profile.input(), pos), profile);
                case Ast.Select select -> project(transform, dataset(select.input(), pos), select.columns(), false, select.errors());
                case Ast.MapColumns map -> project(transform, dataset(map.input(), pos), map.columns(), true, map.errors());
                case Ast.Rename rename -> rename(transform, dataset(rename.input(), pos), rename.columns());
                case Ast.Distinct distinct -> {
                    var input = dataset(distinct.input(), pos);
                    yield new Plan.Distinct(name, input.schema(), input.name(), pos);
                }
                case Ast.Deduplicate dedup -> deduplicate(transform, dataset(dedup.input(), pos), dedup);
                case Ast.Union union -> union(transform, dataset(union.left(), pos), dataset(union.right(), pos), union.all());
                case Ast.Sort sort -> {
                    var input = dataset(sort.input(), pos);
                    yield new Plan.Sort(name, input.schema(), input.name(), orderKeys(sort.order(), input), pos);
                }
                case Ast.Limit limit -> {
                    var input = dataset(limit.input(), pos);
                    yield new Plan.Limit(name, input.schema(), input.name(),
                            nonnegativeInteger(limit.count(), Integer.MAX_VALUE, limit.position(), "LIMIT"), pos);
                }
                case Ast.Join join -> join(transform, dataset(join.left(), pos), dataset(join.right(), pos), join);
                case Ast.Lookup lookup -> lookup(transform, dataset(lookup.input(), pos), dataset(lookup.reference(), pos), lookup);
                case Ast.Group group -> group(transform, dataset(group.input(), pos), group);
            };
        }

        private Plan.Profile profile(Ast.Transform transform, Plan.Dataset input, Ast.Profile profile) {
            var columns = new ArrayList<Plan.Column>();
            var seen = new HashSet<String>();
            for (var field : profile.columns()) {
                var column = column(field, input);
                if (!seen.add(column.name())) throw error(field.position(), "Repeated PROFILE column '" + column.name() + "'.");
                columns.add(column);
            }
            if (columns.isEmpty()) {
                input.schema().fields().forEach(field -> columns.add(new Plan.Column(field.name(), field.type())));
            }
            var schema = new Schema(List.of(
                    new Field("column_name", Type.STRING), new Field("data_type", Type.STRING),
                    new Field("total_rows", Type.LONG), new Field("non_null_count", Type.LONG),
                    new Field("null_count", Type.LONG), new Field("null_percent", Plan.PERCENTAGE),
                    new Field("distinct_non_null_count", Type.LONG), new Field("empty_string_count", Type.LONG),
                    new Field("whitespace_only_count", Type.LONG), new Field("min_value", Type.STRING),
                    new Field("max_value", Type.STRING), new Field("average_value", Type.STRING)));
            return new Plan.Profile(transform.name(), schema, input.name(), columns, transform.position());
        }

        private Plan.Quality quality(Ast.Transform transform, Ast.Quality quality) {
            var input = dataset(quality.input(), transform.position());
            var breakdown = Plan.QualityBreakdown.valueOf(quality.breakdown());
            if (!(input instanceof Plan.Recoverable stage) || !stage.errors().recovers()) {
                throw error(transform.position(), "QUALITY requires a stage using ON ERROR SKIP or REJECT.");
            }
            if (breakdown == Plan.QualityBreakdown.RULE && !(stage instanceof Plan.Validate)) {
                throw error(transform.position(), "QUALITY BY RULE requires a VALIDATE stage.");
            }
            var fields = new ArrayList<Field>();
            fields.add(new Field("stage", Type.STRING));
            if (breakdown == Plan.QualityBreakdown.SUMMARY) {
                for (String name : List.of("total_records", "accepted_records", "invalid_records", "skipped_records", "rejected_records")) {
                    fields.add(new Field(name, Type.LONG));
                }
                fields.add(new Field("acceptance_percent", Plan.PERCENTAGE));
                fields.add(new Field("error_percent", Plan.PERCENTAGE));
            } else {
                fields.add(new Field(breakdown == Plan.QualityBreakdown.RULE ? "rule" : "category", Type.STRING));
                fields.add(new Field("invalid_records", Type.LONG));
            }
            return new Plan.Quality(transform.name(), new Schema(fields), input.name(), breakdown, transform.position());
        }

        private Plan.Validate validate(Ast.Transform transform, Plan.Dataset input, Ast.Validate validation) {
            var names = new HashSet<String>();
            var compiled = new ArrayList<Plan.ValidationRule>();
            for (var rule : validation.rules()) {
                if (!names.add(rule.name().toLowerCase(java.util.Locale.ROOT))) {
                    throw error(rule.position(), "Duplicate validation rule name '" + rule.name() + "'.");
                }
                compiled.add(switch (rule) {
                    case Ast.Check check -> {
                        var predicate = resolved(expression(check.predicate(), input), Type.BOOLEAN);
                        require(Type.BOOLEAN, predicate, check.predicate().position(), "Validation rule '" + check.name() + "'");
                        yield new Plan.Check(check.name(), predicate, check.message());
                    }
                    case Ast.Required required -> new Plan.Required(required.name(), column(required.column(), input),
                            required.message());
                    case Ast.Unique unique -> {
                        var keys = new java.util.LinkedHashSet<String>();
                        for (var key : unique.keys()) {
                            var field = column(key, input);
                            if (!keys.add(field.name())) {
                                throw error(key.position(), "Duplicate column '" + field.name()
                                        + "' in UNIQUE rule '" + unique.name() + "'.");
                            }
                        }
                        yield new Plan.Unique(unique.name(), List.copyOf(keys), unique.message());
                    }
                });
            }
            return new Plan.Validate(transform.name(), input.schema(), input.name(), compiled,
                    errorPolicy(validation.errors()), transform.position());
        }

        private int nonnegativeInteger(String text, int max, Position position, String role) {
            try {
                if (text.matches("[+]?[0-9]+")) {
                    int number = Integer.parseInt(text);
                    if (number <= max) return number;
                }
            } catch (NumberFormatException ignored) {
                // Use the same diagnostic for an out-of-range value and a non-integer.
            }
            throw error(position, role + " requires an integer from 0 to " + max + ".");
        }

        private Plan.Deduplicate deduplicate(Ast.Transform transform, Plan.Dataset input, Ast.Deduplicate dedup) {
            var keys = new LinkedHashMap<String, Field>();
            for (var key : dedup.keys()) {
                var field = column(key, input);
                addField(keys, field.name(), field.type(), key.position());
            }
            return new Plan.Deduplicate(transform.name(), input.schema(), input.name(), List.copyOf(keys.keySet()),
                    orderKeys(dedup.order(), input), transform.position());
        }

        private List<Plan.OrderKey> orderKeys(List<Ast.Ordering> order, Plan.Dataset input) {
            var seen = new HashSet<String>();
            var keys = new ArrayList<Plan.OrderKey>();
            for (var item : order) {
                var field = column(item.column(), input);
                if (!seen.add(field.name())) throw error(item.column().position(), "Duplicate ordering column '" + field.name() + "'.");
                keys.add(new Plan.OrderKey(field.name(), item.descending()));
            }
            return keys;
        }

        private Plan.Union union(Ast.Transform transform, Plan.Dataset left, Plan.Dataset right, boolean all) {
            if (!new HashSet<>(left.schema().names()).equals(new HashSet<>(right.schema().names()))) {
                throw error(transform.position(), "UNION inputs require the same column names. Found "
                        + left.schema().names() + " and " + right.schema().names() + ". Use SELECT or RENAME to align them.");
            }
            var fields = new ArrayList<Field>();
            for (var field : left.schema().fields()) {
                var other = right.schema().field(field.name()).type();
                var type = TypeConversions.common(field.type(), other);
                if (type == null) throw error(transform.position(), "UNION column '" + field.name()
                        + "' has no lossless common type for " + field.type() + " and " + other + ". Use an explicit CAST.");
                fields.add(new Field(field.name(), type));
            }
            var schema = new Schema(fields);
            return new Plan.Union(transform.name(), schema, alignUnion(left, schema, transform.position()),
                    alignUnion(right, schema, transform.position()), all, transform.position());
        }

        private String alignUnion(Plan.Dataset input, Schema schema, Position position) {
            if (input.schema().equals(schema)) return input.name();
            String name = "$union" + datasets.size();
            var selections = schema.fields().stream().map(field -> new Plan.Selection(field.name(),
                    widen(new Plan.Column(field.name(), input.schema().field(field.name()).type()), field.type(), position))).toList();
            datasets.put(name, new Plan.Projection(name, schema, input.name(), selections, position));
            return name;
        }

        private Plan.Projection project(Ast.Transform transform, Plan.Dataset input,
                                        List<Ast.Projection> projections, boolean append, Ast.ErrorPolicy policy) {
            var fields = new LinkedHashMap<String, Field>();
            var selections = new ArrayList<Plan.Selection>();
            if (append) {
                for (var field : input.schema().fields()) {
                    fields.put(field.name(), field);
                    selections.add(new Plan.Selection(field.name(), new Plan.Column(field.name(), field.type())));
                }
            }
            for (var projection : projections) {
                var value = expression(projection.expr(), input);
                String alias = projection.alias();
                if (alias == null && !append && projection.expr() instanceof Ast.Column column) alias = column.name();
                if (alias == null) throw error(projection.position(), "Use AS to name the calculated column.");
                if (value.type() == null && value instanceof Plan.Literal) {
                    throw error(projection.position(), "Use CAST to give NULL a type.");
                }
                value = resolved(value, Type.STRING);
                addField(fields, alias, value.type(), projection.position());
                selections.add(new Plan.Selection(alias, value));
            }
            var errors = errorPolicy(policy);
            if (errors.recovers() && selections.stream().noneMatch(selection ->
                    selection.expression() instanceof Plan.Cast cast && cast.conversion() != Plan.Conversion.IMPLICIT)) {
                throw error(policy.position(), "SELECT or MAP with SKIP or REJECT requires a selected CAST(...).");
            }
            return new Plan.Projection(transform.name(), schema(fields), input.name(), selections, errors, transform.position());
        }

        private Plan.Projection rename(Ast.Transform transform, Plan.Dataset input, List<Ast.Renaming> renamings) {
            var aliases = new LinkedHashMap<String, Ast.Renaming>();
            for (var rename : renamings) {
                find(input, rename.column(), rename.position());
                if (aliases.putIfAbsent(rename.column(), rename) != null) {
                    throw error(rename.position(), "Column '" + rename.column() + "' is renamed twice.");
                }
            }
            var fields = new LinkedHashMap<String, Field>();
            var selections = new ArrayList<Plan.Selection>();
            for (var field : input.schema().fields()) {
                var rename = aliases.get(field.name());
                String alias = rename == null ? field.name() : rename.alias();
                addField(fields, alias, field.type(), rename == null ? transform.position() : rename.position());
                selections.add(new Plan.Selection(alias, new Plan.Column(field.name(), field.type())));
            }
            return new Plan.Projection(transform.name(), schema(fields), input.name(), selections, transform.position());
        }

        private Plan.Join join(Ast.Transform transform, Plan.Dataset left, Plan.Dataset right, Ast.Join join) {
            var on = join.on();
            if (left.name().equals(right.name())) {
                throw error(on.position(), "Use separately named datasets for the two JOIN inputs.");
            }
            var keys = new ArrayList<Plan.JoinKey>();
            joinKeys(on, left, right, keys);
            var fields = new LinkedHashMap<String, Field>();
            left.schema().fields().forEach(field -> fields.put(field.name(), field));
            var originalNames = new HashSet<String>();
            left.schema().names().forEach(name -> originalNames.add(name.toLowerCase(java.util.Locale.ROOT)));
            right.schema().names().forEach(name -> originalNames.add(name.toLowerCase(java.util.Locale.ROOT)));
            for (var field : right.schema().fields()) {
                var name = field.name();
                if (containsField(fields, name)) {
                    name = right.name() + "_" + name;
                    while (containsField(fields, name) || originalNames.contains(name.toLowerCase(java.util.Locale.ROOT))) {
                        name = "_" + name;
                    }
                }
                fields.put(name, new Field(name, field.type()));
            }
            return new Plan.Join(transform.name(), schema(fields), left.name(), right.name(), keys,
                    join.leftOuter() ? Plan.JoinKind.LEFT : Plan.JoinKind.INNER, transform.position());
        }

        private void joinKeys(Ast.Expr expr, Plan.Dataset left, Plan.Dataset right, List<Plan.JoinKey> keys) {
            if (expr instanceof Ast.Binary and && and.operator().equals("AND")) {
                joinKeys(and.left(), left, right, keys);
                joinKeys(and.right(), left, right, keys);
                return;
            }
            if (!(expr instanceof Ast.Binary equals) || !equals.operator().equals("=")
                    || !(equals.left() instanceof Ast.Column a) || !(equals.right() instanceof Ast.Column b)) {
                throw error(expr.position(), "JOIN ON requires qualified column equalities combined with AND.");
            }
            if (right.name().equals(a.qualifier()) && left.name().equals(b.qualifier())) {
                var oldLeft = a;
                a = b;
                b = oldLeft;
            }
            if (!left.name().equals(a.qualifier()) || !right.name().equals(b.qualifier())) {
                throw error(expr.position(), "Each JOIN key must match a qualified column from opposite inputs.");
            }
            var leftField = find(left, a.name(), a.position());
            var rightField = find(right, b.name(), b.position());
            addKey(keys, leftField, rightField, expr.position(), "JOIN");
        }

        private void addKey(List<Plan.JoinKey> keys, Field left, Field right, Position position, String operation) {
            Type common = TypeConversions.common(left.type(), right.type());
            if (common == null) {
                throw error(position, "Incompatible " + operation + " key types. '" + left.name() + "' has type "
                        + left.type() + ", '" + right.name() + "' has type " + right.type()
                        + ". Use CAST in a projection to give the keys a common type.");
            }
            var key = new Plan.JoinKey(left.name(), right.name(), common);
            if (keys.contains(key)) throw error(position, "Duplicate " + operation + " key equality.");
            keys.add(key);
        }

        private Plan.Lookup lookup(Ast.Transform transform, Plan.Dataset input, Plan.Dataset reference, Ast.Lookup lookup) {
            var keys = new ArrayList<Plan.JoinKey>();
            for (var key : lookup.keys()) {
                addKey(keys, find(input, key.column(), key.position()), find(reference, key.alias(), key.position()),
                        key.position(), "LOOKUP");
            }
            var fields = new LinkedHashMap<String, Field>();
            input.schema().fields().forEach(field -> fields.put(field.name(), field));
            var columns = new ArrayList<Plan.LookupColumn>();
            for (var returned : lookup.columns()) {
                var field = find(reference, returned.column(), returned.position());
                if (containsField(fields, returned.alias())) {
                    throw error(returned.position(), "LOOKUP output column '" + returned.alias()
                            + "' conflicts with another column. Use AS to give it a unique name.");
                }
                fields.put(returned.alias(), new Field(returned.alias(), field.type()));
                columns.add(new Plan.LookupColumn(returned.column(), returned.alias()));
            }

            Plan.Unmatched unmatched = null;
            Ast.Duplicate duplicates = null;
            for (var policy : lookup.policies()) {
                switch (policy) {
                    case Ast.Unmatched option -> {
                        if (unmatched != null) throw error(option.position(), "Specify ON UNMATCHED only once.");
                        unmatched = Plan.Unmatched.valueOf(option.action());
                    }
                    case Ast.Duplicate option -> {
                        if (duplicates != null) throw error(option.position(), "Specify ON DUPLICATE only once.");
                        duplicates = option;
                    }
                }
            }
            Plan.LookupOrder order = null;
            if (duplicates != null && duplicates.orderBy() != null) {
                var field = find(reference, duplicates.orderBy(), duplicates.position());
                if (!field.type().numeric() && !field.type().temporal()) {
                    throw error(duplicates.position(), "LOOKUP FIRST BY requires a numeric, DATE, or TIMESTAMP reference column.");
                }
                order = new Plan.LookupOrder(field.name(), duplicates.descending());
            }
            return new Plan.Lookup(transform.name(), schema(fields), input.name(), reference.name(), keys, columns,
                    unmatched == null ? Plan.Unmatched.KEEP : unmatched, order, transform.position());
        }

        private Plan.Group group(Ast.Transform transform, Plan.Dataset input, Ast.Group group) {
            var fields = new LinkedHashMap<String, Field>();
            var keys = new ArrayList<String>();
            var aggregates = new ArrayList<Plan.Aggregate>();
            for (var key : group.keys()) {
                var field = column(key, input);
                addField(fields, field.name(), field.type(), key.position());
                keys.add(field.name());
            }
            for (var aggregate : group.aggregates()) {
                var argument = aggregate.column() == null ? null : column(aggregate.column(), input);
                Type type = switch (aggregate.function()) {
                    case COUNT -> Type.LONG;
                    case MIN, MAX -> {
                        if (argument == null || !argument.type().numeric() && !argument.type().temporal()) {
                            throw error(aggregate.position(), aggregate.function() + " requires a numeric, DATE, or TIMESTAMP column.");
                        }
                        yield argument.type();
                    }
                    case SUM, AVG -> {
                        if (argument == null || !argument.type().numeric()) {
                            throw error(aggregate.position(), aggregate.function() + " requires a numeric column.");
                        }
                        yield aggregate.function() == Ast.Function.AVG ? argument.type().averageType()
                                : Type.decimal(Type.MAX_PRECISION, argument.type().scale());
                    }
                };
                addField(fields, aggregate.alias(), type, aggregate.position());
                aggregates.add(new Plan.Aggregate(Plan.Function.valueOf(aggregate.function().name()),
                        argument == null ? null : argument.name(), aggregate.alias(), type));
            }
            return new Plan.Group(transform.name(), schema(fields), input.name(), keys, aggregates, transform.position());
        }

        private Plan.Expr expression(Ast.Expr ast, Plan.Dataset input) {
            return switch (ast) {
                case Ast.Column column -> column(column, input);
                case Ast.Literal literal -> literal(literal);
                case Ast.ParameterRef parameter -> parameter(parameter);
                case Ast.Cast cast -> cast(cast, input);
                case Ast.Binary binary -> binary(binary, input);
                case Ast.Unary unary -> unary(unary, input);
                case Ast.Call call -> call(call, input);
                case Ast.Case conditional -> conditional(conditional, input);
            };
        }

        private Plan.Literal parameter(Ast.ParameterRef reference) {
            var value = parameters.get(reference.name());
            if (value == null) throw error(reference.position(), "Unknown parameter '" + reference.name() + "'.");
            return value;
        }

        private Plan.Expr call(Ast.Call call, Plan.Dataset input) {
            if (!List.of("COALESCE", "TRIM", "UPPER", "LOWER", "REPLACE").contains(call.function())) {
                return advanced(call, input);
            }
            var function = Plan.ScalarFunction.valueOf(call.function());
            int size = call.arguments().size();
            if (function == Plan.ScalarFunction.COALESCE) {
                if (size < 2) throw error(call.position(), "COALESCE requires at least two arguments.");
                var arguments = new ArrayList<Plan.Expr>();
                Type result = null;
                for (var argument : call.arguments()) {
                    var value = expression(argument, input);
                    result = commonResult(result, value.type(), argument.position(), "COALESCE arguments");
                    arguments.add(value);
                }
                return typedCall(function, arguments, result, call.position());
            }

            int expected = function == Plan.ScalarFunction.REPLACE ? 3 : 1;
            if (size != expected) {
                throw error(call.position(), function + " requires " + (expected == 1 ? "one argument." : "three arguments."));
            }
            var arguments = new ArrayList<Plan.Expr>();
            for (var argument : call.arguments()) {
                int index = arguments.size() + 1;
                var value = resolved(expression(argument, input), Type.STRING);
                if (!value.type().isString()) {
                    throw error(argument.position(), function + " argument " + index + " requires STRING, got "
                            + value.type() + ".");
                }
                arguments.add(value);
            }
            Type result = function == Plan.ScalarFunction.TRIM ? arguments.getFirst().type() : Type.STRING;
            return new Plan.Call(function, arguments, result);
        }

        private Plan.Advanced advanced(Ast.Call call, Plan.Dataset input) {
            var function = Plan.AdvancedFunction.valueOf(call.function());
            int count = switch (function) {
                case ROUND, DATE_ADD, DATE_SUB, DATE_DIFF -> 2;
                case TIMESTAMP_ADD, TIMESTAMP_SUB, TIMESTAMP_DIFF -> 3;
                default -> 1;
            };
            if (call.arguments().size() != count) throw error(call.position(), function + " requires " + count + " argument(s).");
            var first = expression(call.arguments().getFirst(), input);
            if (function.numeric()) {
                first = resolved(first, Type.LONG);
                Type type = first.type();
                if (!type.numeric()) throw error(call.position(), function + " requires a numeric first argument.");
                int scale = 0;
                if (function == Plan.AdvancedFunction.ROUND) {
                    var arg = call.arguments().get(1);
                    String text = arg instanceof Ast.Literal literal && literal.kind() == Ast.LiteralKind.NUMBER
                            ? literal.value() : "";
                    if (arg instanceof Ast.ParameterRef reference) {
                        var value = parameter(reference);
                        if (Type.INTEGER.equals(value.type()) || Type.LONG.equals(value.type())) {
                            text = java.util.Objects.toString(value.value(), "");
                        }
                    }
                    scale = nonnegativeInteger(text, Type.MAX_PRECISION, arg.position(), "ROUND precision");
                }
                if (type.isDecimal() && function != Plan.AdvancedFunction.ABS) {
                    int whole = type.precision() - type.scale();
                    int capacity = whole + scale + (scale < type.scale() ? 1 : 0);
                    type = Type.decimal(Math.max(1, Math.min(Type.MAX_PRECISION, capacity)), scale);
                }
                return new Plan.Advanced(function, List.of(first), type, null, call.position());
            }
            return temporalFunction(function, call, input, first);
        }

        private Plan.Advanced temporalFunction(Plan.AdvancedFunction function, Ast.Call call, Plan.Dataset input, Plan.Expr first) {
            var args = new ArrayList<Plan.Expr>();
            Type result;
            Plan.TimeUnit unit = null;
            switch (function) {
                case YEAR, MONTH, DAY -> {
                    first = resolved(first, Type.DATE);
                    if (!first.type().temporal()) throw error(call.position(), function + " requires DATE or TIMESTAMP.");
                    args.add(first);
                    result = Type.INTEGER;
                }
                case HOUR, MINUTE, SECOND -> {
                    args.add(temporalArgument(first, Type.TIMESTAMP, call, 0));
                    result = function == Plan.AdvancedFunction.SECOND ? Type.decimal(8, 6) : Type.INTEGER;
                }
                default -> {
                    boolean timestamp = function.name().startsWith("TIMESTAMP_");
                    boolean difference = function == Plan.AdvancedFunction.DATE_DIFF || function == Plan.AdvancedFunction.TIMESTAMP_DIFF;
                    Type temporal = timestamp ? Type.TIMESTAMP : Type.DATE;
                    args.add(temporalArgument(first, temporal, call, 0));
                    var second = expression(call.arguments().get(1), input);
                    if (difference) {
                        args.add(temporalArgument(second, temporal, call, 1));
                    } else {
                        second = resolved(second, Type.LONG);
                        if (!second.type().equals(Type.INTEGER) && !second.type().equals(Type.LONG)) {
                            throw error(call.arguments().get(1).position(), function + " requires an INTEGER or LONG interval.");
                        }
                        args.add(widen(second, Type.LONG, call.position()));
                    }
                    unit = timestamp ? timeUnit(call.arguments().get(2)) : Plan.TimeUnit.DAY;
                    result = difference ? Type.LONG : temporal;
                }
            }
            return new Plan.Advanced(function, args, result, unit, call.position());
        }

        private Plan.Expr temporalArgument(Plan.Expr value, Type expected, Ast.Call call, int index) {
            value = resolved(value, expected);
            if (expected.equals(Type.TIMESTAMP) && value.type().equals(Type.DATE)) {
                return widen(value, expected, call.arguments().get(index).position());
            }
            require(expected, value, call.arguments().get(index).position(), call.function() + " argument " + (index + 1));
            return value;
        }

        private Plan.TimeUnit timeUnit(Ast.Expr argument) {
            String text = argument instanceof Ast.Literal literal && literal.kind() == Ast.LiteralKind.STRING
                    ? literal.value() : null;
            if (argument instanceof Ast.ParameterRef reference) {
                var value = parameter(reference);
                if (value.type().isString()) text = (String) value.value();
            }
            if (text != null) {
                try {
                    return Plan.TimeUnit.valueOf(text.toUpperCase(java.util.Locale.ROOT));
                } catch (IllegalArgumentException ignored) {
                    // Report the accepted unit literals below.
                }
            }
            throw error(argument.position(), "Timestamp unit must be a quoted DAY, HOUR, MINUTE, SECOND, MILLISECOND, or MICROSECOND.");
        }

        private Plan.Case conditional(Ast.Case conditional, Plan.Dataset input) {
            var branches = new ArrayList<Plan.When>();
            Type result = null;
            for (var branch : conditional.branches()) {
                var condition = resolved(expression(branch.condition(), input), Type.BOOLEAN);
                require(Type.BOOLEAN, condition, branch.condition().position(), "CASE WHEN condition");
                var value = expression(branch.value(), input);
                result = commonResult(result, value.type(), branch.value().position(), "CASE results");
                branches.add(new Plan.When(condition, value));
            }
            Plan.Expr fallback = new Plan.Literal(null, null);
            if (conditional.otherwise() != null) {
                fallback = expression(conditional.otherwise(), input);
                result = commonResult(result, fallback.type(), conditional.otherwise().position(), "CASE results");
            }
            return typedCase(branches, fallback, result, conditional.position());
        }

        private Type commonResult(Type left, Type right, Position position, String role) {
            if (left == null) return right;
            if (right == null) return left;
            var common = TypeConversions.common(left, right);
            if (common == null) {
                throw error(position, role + " have no lossless common type for " + left + " and " + right
                        + ". Use an explicit CAST.");
            }
            return common;
        }

        private Plan.Case typedCase(List<Plan.When> branches, Plan.Expr otherwise, Type type, Position position) {
            if (type == null) return new Plan.Case(branches, otherwise, null);
            return new Plan.Case(branches.stream().map(branch -> new Plan.When(branch.condition(),
                    widen(resolved(branch.value(), type), type, position))).toList(),
                    widen(resolved(otherwise, type), type, position), type);
        }

        private Plan.Call typedCall(Plan.ScalarFunction function, List<Plan.Expr> arguments, Type type, Position position) {
            if (type == null) return new Plan.Call(function, arguments, null);
            return new Plan.Call(function, arguments.stream().map(argument ->
                    widen(resolved(argument, type), type, position)).toList(), type);
        }

        private Plan.Expr cast(Ast.Cast cast, Plan.Dataset input) {
            Type to = cast.type();
            Type fallback = to;
            if (cast.format() != null && !to.isString()) fallback = Type.STRING;
            if (cast.truncate()) fallback = to.equals(Type.DATE) ? Type.TIMESTAMP : Type.DECIMAL;
            var value = resolved(expression(cast.operand(), input), fallback);
            Type from = value.type();
            if (from.kind() != to.kind() && !from.isString() && !to.isString()
                    && !(from.numeric() && to.numeric()) && !(from.temporal() && to.temporal())) {
                throw error(cast.position(), "Cannot cast " + from + " to " + to + ".");
            }
            if (cast.truncate() && !(from.isDecimal() && (to.equals(Type.INTEGER) || to.equals(Type.LONG)))
                    && !(from.equals(Type.TIMESTAMP) && to.equals(Type.DATE))) {
                throw error(cast.position(), "TRUNCATE applies to DECIMAL to INTEGER or LONG, or TIMESTAMP to DATE.");
            }
            TextFormat format = null;
            if (cast.format() != null) {
                if (from.isString() == to.isString()) {
                    throw error(cast.format().position(), "FORMAT applies when converting between STRING and a date, timestamp, or number.");
                }
                format = parseFormat(from.isString() ? to : from, cast.format());
            }
            return new Plan.Cast(value, to, cast.truncate() ? Plan.Conversion.TRUNCATE : Plan.Conversion.EXACT,
                    format, cast.position());
        }

        private Plan.Expr widen(Plan.Expr expr, Type target, Position position) {
            return expr.type().equals(target) ? expr : new Plan.Cast(expr, target, Plan.Conversion.IMPLICIT, null, position);
        }

        private Plan.Expr unary(Ast.Unary unary, Plan.Dataset input) {
            var operator = unary.operator();
            if (operator.equals("-") && unary.operand() instanceof Ast.Literal literal
                    && literal.kind() == Ast.LiteralKind.NUMBER) {
                return number("-" + literal.value(), unary.position());
            }
            var value = expression(unary.operand(), input);
            if (operator.startsWith("IS ")) return new Plan.Unary(operator, resolved(value, Type.STRING), Type.BOOLEAN);
            if (operator.equals("NOT")) {
                value = resolved(value, Type.BOOLEAN);
                require(Type.BOOLEAN, value, unary.position(), "NOT operand");
                return new Plan.Unary(operator, value, Type.BOOLEAN);
            }
            value = resolved(value, Type.LONG);
            if (!value.type().numeric()) throw error(unary.position(), operator + " requires a numeric operand.");
            Type result = value.type().isDecimal() ? value.type() : Type.LONG;
            return new Plan.Unary(operator, widen(value, result, unary.position()), result);
        }

        private Plan.Binary binary(Ast.Binary binary, Plan.Dataset input) {
            var left = expression(binary.left(), input);
            var right = expression(binary.right(), input);
            var operator = binary.operator();
            var pos = binary.position();
            if (operator.equals("AND") || operator.equals("OR")) {
                left = resolved(left, Type.BOOLEAN);
                right = resolved(right, Type.BOOLEAN);
                require(Type.BOOLEAN, left, pos, operator + " operand");
                require(Type.BOOLEAN, right, pos, operator + " operand");
                return new Plan.Binary(operator, left, right, Type.BOOLEAN);
            }

            boolean arithmetic = List.of("+", "-", "*", "/").contains(operator);
            left = resolved(left, right.type() != null ? right.type() : arithmetic ? Type.LONG : Type.STRING);
            right = resolved(right, left.type());
            boolean numeric = left.type().numeric() && right.type().numeric();
            if (arithmetic) {
                if (!numeric) throw incompatible(binary, left, right);
                var result = left.type().isDecimal() || right.type().isDecimal() || operator.equals("/")
                        ? decimalResult(operator, left.type().asDecimal(), right.type().asDecimal(), pos)
                        : Type.LONG;
                var a = result.isDecimal() ? left.type().asDecimal() : Type.LONG;
                var b = result.isDecimal() ? right.type().asDecimal() : Type.LONG;
                return new Plan.Binary(operator, widen(left, a, pos), widen(right, b, pos), result);
            }
            boolean equality = List.of("=", "!=", "<>").contains(operator);
            boolean temporal = left.type().temporal() && right.type().temporal();
            boolean equalKinds = equality && left.type().kind() == right.type().kind();
            if (!numeric && !temporal && !equalKinds) throw incompatible(binary, left, right);
            var common = TypeConversions.common(left.type(), right.type());
            if (common != null) {
                left = widen(left, common, pos);
                right = widen(right, common, pos);
            }
            return new Plan.Binary(operator, left, right, Type.BOOLEAN);
        }

        private Type decimalResult(String operator, Type left, Type right, Position position) {
            int scale = Math.max(left.scale(), right.scale());
            int integral = Math.max(left.precision() - left.scale(), right.precision() - right.scale());
            return switch (operator) {
                case "+", "-" -> Type.decimal(Math.min(Type.MAX_PRECISION, integral + scale + 1), scale);
                case "*" -> {
                    int productScale = left.scale() + right.scale();
                    if (productScale > Type.MAX_PRECISION) {
                        throw error(position, "Exact multiplication scale " + productScale
                                + " exceeds the supported maximum of 38. Use operands with smaller scales.");
                    }
                    yield Type.decimal(Math.min(Type.MAX_PRECISION, left.precision() + right.precision()), productScale);
                }
                case "/" -> Type.decimal(Type.MAX_PRECISION, Math.max(Type.DECIMAL.scale(), scale));
                default -> throw new IllegalStateException(operator);
            };
        }

        private CompilationException incompatible(Ast.Binary ast, Plan.Expr left, Plan.Expr right) {
            return error(ast.position(), "Incompatible operand types for '" + ast.operator() + "'. "
                    + describe(left) + " has type " + left.type() + ". "
                    + describe(right) + " has type " + right.type() + ".");
        }

        private String describe(Plan.Expr expression) {
            return switch (expression) {
                case Plan.Column column -> "Column '" + column.name() + "'";
                case Plan.Literal ignored -> "The literal";
                default -> "The expression";
            };
        }

        private Plan.Expr resolved(Plan.Expr value, Type fallback) {
            if (value.type() != null) return value;
            // These branches have no typed values, but their conditions may still need evaluation.
            return switch (value) {
                case Plan.Case conditional -> new Plan.Case(conditional.branches().stream().map(branch ->
                        new Plan.When(branch.condition(), resolved(branch.value(), fallback))).toList(),
                        resolved(conditional.otherwise(), fallback), fallback);
                case Plan.Call call -> new Plan.Call(call.function(),
                        call.arguments().stream().map(argument -> resolved(argument, fallback)).toList(), fallback);
                default -> new Plan.Literal(null, fallback);
            };
        }

        private void require(Type expected, Plan.Expr value, Position position, String role) {
            if (!expected.equals(value.type())) {
                throw error(position, role + " requires " + expected + ", got " + value.type() + ".");
            }
        }

        private Plan.Column column(Ast.Column column, Plan.Dataset input) {
            if (column.qualifier() != null && !column.qualifier().equals(input.name())) {
                throw error(column.position(), "Expected a column of dataset '" + input.name() + "'.");
            }
            var field = find(input, column.name(), column.position());
            return new Plan.Column(field.name(), field.type());
        }

        private Field find(Plan.Dataset dataset, String name, Position position) {
            var field = dataset.schema().field(name);
            if (field == null) {
                throw new CompilationException("Semantic", position, "Unknown column '" + name + "' in '" + dataset.name()
                        + "'.\nAvailable columns: " + String.join(", ", dataset.schema().names()),
                        "Check the column name or use an available column.");
            }
            return field;
        }

        private void addField(Map<String, Field> fields, String name, Type type, Position position) {
            if (containsField(fields, name)) {
                throw error(position, "Duplicate column '" + name + "'.");
            }
            fields.put(name, new Field(name, type));
        }

        private boolean containsField(Map<String, Field> fields, String name) {
            return fields.keySet().stream().anyMatch(name::equalsIgnoreCase);
        }

        private Schema schema(Map<String, Field> fields) {
            return new Schema(List.copyOf(fields.values()));
        }

        private Plan.Expr literal(Ast.Literal ast) {
            return switch (ast.kind()) {
                case NULL -> new Plan.Literal(null, null);
                case BOOLEAN -> new Plan.Literal(Boolean.parseBoolean(ast.value()), Type.BOOLEAN);
                case STRING -> new Plan.Literal(ast.value(), Type.STRING);
                case DATE -> temporalLiteral(ast, Type.DATE);
                case TIMESTAMP -> temporalLiteral(ast, Type.TIMESTAMP);
                case NUMBER -> number(ast.value(), ast.position());
            };
        }

        private Plan.Literal temporalLiteral(Ast.Literal ast, Type type) {
            try {
                String value = type.equals(Type.DATE) ? TypeValues.date(ast.value(), "DATE literal")
                        : TypeValues.timestamp(ast.value(), "TIMESTAMP literal");
                return new Plan.Literal(value, type);
            } catch (IllegalArgumentException invalid) {
                throw error(ast.position(), invalid.getMessage());
            }
        }

        private Plan.Literal number(String text, Position position) {
            try {
                if (text.contains(".")) {
                    var decimal = new BigDecimal(text);
                    int precision = Math.max(decimal.precision(), decimal.scale());
                    if (precision > Type.MAX_PRECISION) throw new ArithmeticException();
                    return new Plan.Literal(decimal, Type.decimal(precision, decimal.scale()));
                }
                long value = Long.parseLong(text);
                if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
                    return new Plan.Literal((int) value, Type.INTEGER);
                }
                return new Plan.Literal(value, Type.LONG);
            } catch (NumberFormatException | ArithmeticException e) {
                throw error(position, "Numeric literal is outside its supported range.");
            }
        }
    }
}
