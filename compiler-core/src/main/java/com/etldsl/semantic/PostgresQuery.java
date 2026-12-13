package com.etldsl.semantic;

import java.util.Locale;
import java.util.Set;

/** Lexical restrictions for SQL embedded in a PostgreSQL subquery. PostgreSQL parses the SQL itself. */
public final class PostgresQuery {
    private static final Set<String> COMMANDS = Set.of("INSERT", "UPDATE", "DELETE", "MERGE", "INTO", "LOCK",
            "CREATE", "ALTER", "DROP", "TRUNCATE", "COPY", "CALL", "DO", "GRANT", "REVOKE", "REFRESH", "VACUUM");
    private static final Set<String> FUNCTIONS = Set.of("NEXTVAL", "SETVAL", "SET_CONFIG", "PG_NOTIFY",
            "PG_CANCEL_BACKEND", "PG_TERMINATE_BACKEND", "PG_RELOAD_CONF", "PG_ROTATE_LOGFILE", "PG_SWITCH_WAL",
            "PG_CREATE_RESTORE_POINT", "PG_LOGICAL_EMIT_MESSAGE", "PG_PROMOTE", "PG_BACKUP_START", "PG_BACKUP_STOP",
            "PG_IMPORT_SYSTEM_COLLATIONS", "PG_STAT_RESET");

    private PostgresQuery() {}

    public static void validate(String sql) {
        if (sql.indexOf(0) >= 0) throw invalid("NUL is unsupported.");
        int depth = 0;
        boolean first = true;
        boolean outerSelect = false;
        String word = "";
        String identifier = "";
        for (int i = 0; i < sql.length();) {
            char current = sql.charAt(i);
            if (" \t\r\n\f\u000B".indexOf(current) >= 0) {
                i++;
                continue;
            }
            if (sql.startsWith("--", i)) {
                while (i < sql.length() && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') i++;
                continue;
            }
            if (sql.startsWith("/*", i)) {
                i = commentEnd(sql, i + 2);
                continue;
            }
            if (wordStart(current)) {
                int start = i++;
                while (i < sql.length() && wordPart(sql.charAt(i))) i++;
                String token = sql.substring(start, i).toUpperCase(Locale.ROOT);
                if (first && !token.equals("SELECT") && !token.equals("WITH")) throw invalid("Expected SELECT or WITH.");
                if (depth == 0 && token.equals("SELECT")) outerSelect = true;
                if (COMMANDS.contains(token)) throw invalid("Unsupported SQL keyword " + token + ".");
                if (word.equals("FOR") && (token.equals("SHARE") || token.equals("KEY"))) {
                    throw invalid("Row-locking clauses are unsupported.");
                }
                if ((token.equals("E") && sql.startsWith("'", i))
                        || (token.equals("U") && (sql.startsWith("&'", i) || sql.startsWith("&\"", i)))) {
                    throw invalid("Use standard quoted strings and identifiers.");
                }
                first = false;
                word = token;
                identifier = token;
                continue;
            }
            if (first) throw invalid("Expected SELECT or WITH.");
            if (current == ';') throw invalid("Use a single statement without a semicolon terminator.");
            if (current == '$' || current == '?' || current == '\\') {
                throw invalid("Dollar quotes, SQL placeholders, question-mark operators, and unquoted backslashes are unsupported.");
            }
            if (current == '(') {
                depth++;
                if (FUNCTIONS.contains(identifier) || identifier.startsWith("PG_ADVISORY_")
                        || identifier.startsWith("PG_TRY_ADVISORY_") || identifier.startsWith("DBLINK")
                        || identifier.startsWith("LO_") || identifier.contains("REPLICATION_SLOT")
                        || identifier.startsWith("PG_REPLICATION_ORIGIN_") || identifier.startsWith("PG_STAT_RESET_")) {
                    throw invalid("A side-effecting or session-control function is unsupported.");
                }
            } else if (current == ')' && --depth < 0) {
                throw invalid("Unbalanced parentheses.");
            }
            identifier = "";
            word = "";
            if (current == '\'' || current == '"') {
                int end = quoteEnd(sql, i + 1, current);
                if (current == '"') identifier = sql.substring(i + 1, end - 1).replace("\"\"", "\"").toUpperCase(Locale.ROOT);
                i = end;
            } else {
                i++;
            }
        }
        if (depth != 0) throw invalid("Unbalanced parentheses.");
        if (!outerSelect) throw invalid("Expected a SELECT query.");
    }

    private static boolean wordStart(char value) {
        return value == '_' || value >= 128 || value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z';
    }

    private static boolean wordPart(char value) {
        return wordStart(value) || value >= '0' && value <= '9' || value == '$';
    }

    private static int commentEnd(String sql, int i) {
        int depth = 1;
        while (i < sql.length()) {
            if (sql.startsWith("/*", i)) {
                depth++;
                i += 2;
            } else if (sql.startsWith("*/", i)) {
                i += 2;
                if (--depth == 0) return i;
            } else i++;
        }
        throw invalid("Unterminated block comment.");
    }

    private static int quoteEnd(String sql, int i, char quote) {
        while (i < sql.length()) {
            if (sql.charAt(i++) == quote) {
                if (i == sql.length() || sql.charAt(i) != quote) return i;
                i++;
            }
        }
        throw invalid("Unterminated quoted text.");
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Invalid PostgreSQL QUERY. " + reason);
    }
}
