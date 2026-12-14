package com.etldsl.parser;

import com.etldsl.ast.Ast;
import com.etldsl.diagnostics.CompilationException;
import com.etldsl.diagnostics.Position;
import com.etldsl.types.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.antlr.v4.runtime.*;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.TerminalNode;

public final class AstParser {
    public Ast.Program parse(String source) {
        var errors = new BaseErrorListener() {
            @Override
            public void syntaxError(Recognizer<?, ?> recognizer, Object symbol, int line, int column,
                                    String message, RecognitionException error) {
                if (recognizer instanceof EtlDslLexer) {
                    // The lexer can include a fragment of malformed quoted input in its default message.
                    message = "Invalid token or quoted text.";
                } else if (recognizer instanceof EtlDslParser parser
                        && parser.getContext() instanceof EtlDslParser.ConnectionPropertyContext property
                        && property.getStart().getType() == EtlDslParser.PASSWORD) {
                    message = "PASSWORD requires ENV followed by a quoted environment-variable name.";
                }
                throw new CompilationException("Syntax", new Position(line, column + 1), message);
            }
        };
        var lexer = new EtlDslLexer(CharStreams.fromString(source));
        lexer.removeErrorListeners();
        lexer.addErrorListener(errors);
        var parser = new EtlDslParser(new CommonTokenStream(lexer));
        parser.removeErrorListeners();
        parser.addErrorListener(errors);
        return (Ast.Program) new Builder().visit(parser.program());
    }

    private static Position position(Token token) {
        return new Position(token.getLine(), token.getCharPositionInLine() + 1);
    }

    private static Position position(ParserRuleContext context) {
        return position(context.getStart());
    }

    private static String keyword(String text) {
        return text.toUpperCase(Locale.ROOT);
    }

    private static Ast.FormatClause format(EtlDslParser.TextFormatContext ctx) {
        return ctx == null ? null : new Ast.FormatClause(unquote(ctx.TEXT()), position(ctx.TEXT().getSymbol()));
    }

    private static Type type(EtlDslParser.TypeContext ctx) {
        String name = keyword(ctx.getStart().getText());
        var args = ctx.typeParameter();
        try {
            return switch (name) {
                case "STRING" -> args.isEmpty() ? Type.STRING : Type.string(Integer.parseInt(args.getFirst().getText()));
                case "DECIMAL" -> args.isEmpty() ? Type.DECIMAL : Type.decimal(
                        Integer.parseInt(args.get(0).getText()), Integer.parseInt(args.get(1).getText()));
                case "INTEGER" -> Type.INTEGER;
                case "LONG" -> Type.LONG;
                case "BOOLEAN" -> Type.BOOLEAN;
                case "DATE" -> Type.DATE;
                case "TIMESTAMP" -> Type.TIMESTAMP;
                default -> throw new IllegalStateException(name);
            };
        } catch (NumberFormatException invalid) {
            throw new CompilationException("Semantic", position(ctx), name + " parameters must be whole integers.");
        } catch (IllegalArgumentException invalid) {
            throw new CompilationException("Semantic", position(ctx), invalid.getMessage());
        }
    }

    private static String unquote(TerminalNode node) {
        String text = node.getText();
        var result = new StringBuilder();
        for (int i = 1; i < text.length() - 1; i++) {
            char current = text.charAt(i);
            if (current == '\\') {
                current = switch (text.charAt(++i)) {
                    case 'n' -> '\n';
                    case 'r' -> '\r';
                    case 't' -> '\t';
                    case '"' -> '"';
                    case '\\' -> '\\';
                    default -> throw new CompilationException("Syntax", position(node.getSymbol()),
                            "Invalid string escape.");
                };
            }
            result.append(current);
        }
        return result.toString();
    }

    private static final class Builder extends EtlDslBaseVisitor<Object> {
        @Override public Ast.Program visitProgram(EtlDslParser.ProgramContext ctx) {
            var statements = new ArrayList<Ast.Statement>();
            for (ParseTree child : ctx.children) {
                if (child instanceof EtlDslParser.SourceContext || child instanceof EtlDslParser.TransformContext
                        || child instanceof EtlDslParser.OutputContext) {
                    statements.add((Ast.Statement) visit(child));
                }
            }
            return new Ast.Program(ctx.identifier().getText(), ctx.parameter().stream().map(this::visitParameter).toList(),
                    ctx.connectionDecl().stream().map(this::visitConnectionDecl).toList(), List.copyOf(statements));
        }

        @Override public Ast.Connection visitConnectionDecl(EtlDslParser.ConnectionDeclContext ctx) {
            var properties = ctx.connectionProperty().stream().map(property -> new Ast.ConnectionProperty(
                    keyword(property.getStart().getText()), unquote(property.TEXT()), position(property))).toList();
            return new Ast.Connection(ctx.identifier().getText(), properties, position(ctx));
        }

        @Override public Ast.Parameter visitParameter(EtlDslParser.ParameterContext ctx) {
            return new Ast.Parameter(ctx.identifier().getText(), type(ctx.type()),
                    ctx.parameterDefault() == null ? null : visitParameterDefault(ctx.parameterDefault()), position(ctx));
        }

        @Override public Ast.Literal visitParameterDefault(EtlDslParser.ParameterDefaultContext ctx) {
            if (ctx.typeParameter() != null) {
                return new Ast.Literal(Ast.LiteralKind.NUMBER, ctx.getText(), position(ctx));
            }
            if (ctx.NULL() != null) return new Ast.Literal(Ast.LiteralKind.NULL, null, position(ctx));
            if (ctx.TEXT() == null) return new Ast.Literal(Ast.LiteralKind.BOOLEAN, ctx.getText(), position(ctx));
            var kind = ctx.DATE() != null ? Ast.LiteralKind.DATE
                    : ctx.TIMESTAMP() != null ? Ast.LiteralKind.TIMESTAMP : Ast.LiteralKind.STRING;
            return new Ast.Literal(kind, unquote(ctx.TEXT()), position(ctx));
        }

        @Override public Ast.ParameterRef visitParameterRef(EtlDslParser.ParameterRefContext ctx) {
            return new Ast.ParameterRef(ctx.identifier().getText(), position(ctx));
        }

        @Override public Ast.Source visitSource(EtlDslParser.SourceContext ctx) {
            var fields = ctx.field().stream().map(f -> new Ast.Field(f.identifier().getText(),
                    type(f.type()), format(f.textFormat()), position(f))).toList();
            return new Ast.Source(ctx.identifier().getText(), visitEndpoint(ctx.endpoint()), ctx.INFER() != null,
                    fields, errorPolicy(ctx.errorPolicy()), position(ctx));
        }

        private Ast.ErrorPolicy errorPolicy(EtlDslParser.ErrorPolicyContext ctx) {
            if (ctx == null) return null;
            String action = ctx.FAIL() != null ? "FAIL" : ctx.SKIP_KW() != null ? "SKIP" : "REJECT";
            return new Ast.ErrorPolicy(action, ctx.identifier() == null ? null : ctx.identifier().getText(),
                    ctx.typeParameter() == null ? null : ctx.typeParameter().getText(), ctx.PERCENT() != null, position(ctx));
        }

        @Override public Ast.Quality visitQualityOp(EtlDslParser.QualityOpContext ctx) {
            return new Ast.Quality(ctx.identifier().getText(), ctx.CATEGORY() != null ? "CATEGORY" : ctx.RULE() != null ? "RULE" : "SUMMARY");
        }

        @Override public Ast.Profile visitProfileOp(EtlDslParser.ProfileOpContext ctx) {
            return new Ast.Profile(ctx.identifier().getText(), ctx.column().stream().map(this::visitColumn).toList());
        }

        @Override public Ast.Endpoint visitEndpoint(EtlDslParser.EndpointContext ctx) {
            var format = Ast.Format.valueOf(keyword(ctx.getStart().getText()));
            var options = ctx.csvOption().stream().map(option -> {
                var name = keyword(option.getStart().getText());
                var arguments = name.equals("HEADER")
                        ? List.of(option.TRUE() == null ? "false" : "true")
                        : option.TEXT().stream().map(AstParser::unquote).toList();
                return new Ast.CsvOption(name, arguments, position(option));
            }).toList();
            var location = ctx.parameterRef() == null
                    ? new Ast.Literal(Ast.LiteralKind.STRING, unquote(ctx.TEXT()), position(ctx.TEXT().getSymbol()))
                    : visitParameterRef(ctx.parameterRef());
            var connection = ctx.identifier() == null ? null : ctx.identifier().getText();
            return new Ast.Endpoint(format, location, options, connection, ctx.QUERY() != null,
                    ctx.DIRECTORY() != null, position(ctx));
        }

        @Override public Ast.Transform visitTransform(EtlDslParser.TransformContext ctx) {
            return new Ast.Transform(ctx.identifier().getText(), (Ast.Operation) visit(ctx.operation()), position(ctx));
        }

        @Override public Ast.Output visitOutput(EtlDslParser.OutputContext ctx) {
            var mapping = ctx.outputMapping() == null ? List.<Ast.Renaming>of()
                    : ctx.outputMapping().rename().stream().map(this::renaming).toList();
            var mode = ctx.loadingMode() == null ? null
                    : ctx.loadingMode().getChild(1).getText().toUpperCase(java.util.Locale.ROOT);
            var keys = ctx.outputKey() == null ? List.<String>of()
                    : ctx.outputKey().identifier().stream().map(node -> node.getText()).toList();
            var batchSize = ctx.outputBatchSize() == null ? null : ctx.outputBatchSize().typeParameter().getText();
            return new Ast.Output(ctx.identifier().getText(), visitEndpoint(ctx.endpoint()),
                    mapping, mode, keys, ctx.createDestination() != null, batchSize, position(ctx));
        }

        @Override public Ast.Filter visitFilterOp(EtlDslParser.FilterOpContext ctx) {
            return new Ast.Filter(ctx.identifier().getText(), expression(ctx.expr()));
        }

        @Override public Ast.Validate visitValidateOp(EtlDslParser.ValidateOpContext ctx) {
            return new Ast.Validate(ctx.identifier().getText(), ctx.validationRule().stream().map(this::visitValidationRule).toList(),
                    errorPolicy(ctx.errorPolicy()));
        }

        @Override public Ast.ValidationRule visitValidationRule(EtlDslParser.ValidationRuleContext ctx) {
            String name = ctx.identifier().getText();
            String message = ctx.TEXT() == null ? null : unquote(ctx.TEXT());
            if (ctx.REQUIRED() != null) return new Ast.Required(name, visitColumn(ctx.column(0)), message, position(ctx));
            if (ctx.UNIQUE() != null) {
                return new Ast.Unique(name, ctx.column().stream().map(this::visitColumn).toList(), message, position(ctx));
            }
            return new Ast.Check(name, expression(ctx.expr()), message, position(ctx));
        }

        @Override public Ast.Select visitSelectOp(EtlDslParser.SelectOpContext ctx) {
            return new Ast.Select(ctx.identifier().getText(), ctx.projection().stream().map(this::visitProjection).toList(),
                    errorPolicy(ctx.errorPolicy()));
        }

        @Override public Ast.MapColumns visitMapOp(EtlDslParser.MapOpContext ctx) {
            return new Ast.MapColumns(ctx.identifier().getText(), ctx.projection().stream().map(this::visitProjection).toList(),
                    errorPolicy(ctx.errorPolicy()));
        }

        @Override public Ast.Projection visitProjection(EtlDslParser.ProjectionContext ctx) {
            return new Ast.Projection(expression(ctx.expr()), ctx.identifier() == null ? null : ctx.identifier().getText(), position(ctx));
        }

        @Override public Ast.Rename visitRenameOp(EtlDslParser.RenameOpContext ctx) {
            return new Ast.Rename(ctx.identifier().getText(), ctx.rename().stream().map(this::renaming).toList());
        }

        private Ast.Renaming renaming(EtlDslParser.RenameContext ctx) {
            return new Ast.Renaming(ctx.identifier(0).getText(), ctx.identifier(1).getText(), position(ctx));
        }

        @Override public Ast.Distinct visitDistinctOp(EtlDslParser.DistinctOpContext ctx) {
            return new Ast.Distinct(ctx.identifier().getText());
        }

        @Override public Ast.Deduplicate visitDeduplicateOp(EtlDslParser.DeduplicateOpContext ctx) {
            return new Ast.Deduplicate(ctx.identifier().getText(), ctx.column().stream().map(this::visitColumn).toList(),
                    ctx.ordering().stream().map(this::visitOrdering).toList());
        }

        @Override public Ast.Ordering visitOrdering(EtlDslParser.OrderingContext ctx) {
            return new Ast.Ordering(visitColumn(ctx.column()), ctx.DESC() != null);
        }

        @Override public Ast.Union visitUnionOp(EtlDslParser.UnionOpContext ctx) {
            return new Ast.Union(ctx.identifier(0).getText(), ctx.identifier(1).getText(), ctx.ALL() != null);
        }

        @Override public Ast.Sort visitSortOp(EtlDslParser.SortOpContext ctx) {
            return new Ast.Sort(ctx.identifier().getText(), ctx.ordering().stream().map(this::visitOrdering).toList());
        }

        @Override public Ast.Limit visitLimitOp(EtlDslParser.LimitOpContext ctx) {
            return new Ast.Limit(ctx.identifier().getText(), ctx.typeParameter().getText(), position(ctx.typeParameter()));
        }

        @Override public Ast.Join visitJoinOp(EtlDslParser.JoinOpContext ctx) {
            return new Ast.Join(ctx.identifier(0).getText(), ctx.identifier(1).getText(), expression(ctx.expr()),
                    ctx.LEFT() != null);
        }

        @Override public Ast.Lookup visitLookupOp(EtlDslParser.LookupOpContext ctx) {
            var keys = ctx.rename().stream().map(this::renaming).toList();
            var columns = ctx.lookupColumn().stream().map(column -> {
                var name = column.identifier(0).getText();
                return new Ast.Renaming(name, column.AS() == null ? name : column.identifier(1).getText(), position(column));
            }).toList();
            var policies = ctx.lookupPolicy().stream().map(policy -> (Ast.LookupPolicy) visit(policy)).toList();
            return new Ast.Lookup(ctx.identifier(0).getText(), ctx.identifier(1).getText(), keys, columns, policies);
        }

        @Override public Ast.Unmatched visitUnmatchedPolicy(EtlDslParser.UnmatchedPolicyContext ctx) {
            return new Ast.Unmatched(keyword(ctx.action.getText()), position(ctx));
        }

        @Override public Ast.Duplicate visitDuplicatePolicy(EtlDslParser.DuplicatePolicyContext ctx) {
            return new Ast.Duplicate(ctx.identifier() == null ? null : ctx.identifier().getText(),
                    ctx.DESC() != null, position(ctx));
        }

        @Override public Ast.Group visitGroupOp(EtlDslParser.GroupOpContext ctx) {
            return new Ast.Group(ctx.identifier().getText(), ctx.column().stream().map(this::visitColumn).toList(),
                    ctx.aggregate().stream().map(this::visitAggregate).toList());
        }

        @Override public Ast.Aggregate visitAggregate(EtlDslParser.AggregateContext ctx) {
            var function = Ast.Function.valueOf(keyword(ctx.getStart().getText()));
            var column = ctx.column() == null ? null : visitColumn(ctx.column());
            return new Ast.Aggregate(function, column, ctx.identifier().getText(), position(ctx));
        }

        @Override public Ast.Column visitColumn(EtlDslParser.ColumnContext ctx) {
            if (ctx.identifier().size() == 1) return new Ast.Column(null, ctx.identifier(0).getText(), position(ctx));
            return new Ast.Column(ctx.identifier(0).getText(), ctx.identifier(1).getText(), position(ctx));
        }

        private Ast.Expr expression(ParseTree tree) {
            return (Ast.Expr) visit(tree);
        }

        private Ast.Expr chain(ParserRuleContext ctx) {
            Ast.Expr result = expression(ctx.getChild(0));
            for (int i = 1; i < ctx.getChildCount(); i += 2) {
                var operator = (TerminalNode) ctx.getChild(i);
                result = new Ast.Binary(keyword(operator.getText()), result,
                        expression(ctx.getChild(i + 1)), position(operator.getSymbol()));
            }
            return result;
        }

        @Override public Ast.Expr visitOrExpr(EtlDslParser.OrExprContext ctx) { return chain(ctx); }
        @Override public Ast.Expr visitAndExpr(EtlDslParser.AndExprContext ctx) { return chain(ctx); }
        @Override public Ast.Expr visitAdditive(EtlDslParser.AdditiveContext ctx) { return chain(ctx); }
        @Override public Ast.Expr visitProduct(EtlDslParser.ProductContext ctx) { return chain(ctx); }

        @Override public Ast.Expr visitNotExpr(EtlDslParser.NotExprContext ctx) {
            return ctx.NOT() == null ? expression(ctx.comparison())
                    : new Ast.Unary("NOT", expression(ctx.notExpr()), position(ctx));
        }

        @Override public Ast.Expr visitComparison(EtlDslParser.ComparisonContext ctx) {
            var left = expression(ctx.additive(0));
            if (ctx.IS() != null) {
                return new Ast.Unary(ctx.NOT() == null ? "IS NULL" : "IS NOT NULL",
                        left, position(ctx.IS().getSymbol()));
            }
            return ctx.op == null ? left
                    : new Ast.Binary(ctx.op.getText(), left, expression(ctx.additive(1)), position(ctx.op));
        }

        @Override public Ast.Expr visitUnary(EtlDslParser.UnaryContext ctx) {
            return ctx.atom() == null
                    ? new Ast.Unary(ctx.getStart().getText(), expression(ctx.unary()), position(ctx))
                    : expression(ctx.atom());
        }

        @Override public Ast.Expr visitAtom(EtlDslParser.AtomContext ctx) {
            if (ctx.parameterRef() != null) return visitParameterRef(ctx.parameterRef());
            if (ctx.column() != null) return visitColumn(ctx.column());
            if (ctx.call() != null) return visitCall(ctx.call());
            if (ctx.caseExpr() != null) return visitCaseExpr(ctx.caseExpr());
            if (ctx.NUMBER() != null) return new Ast.Literal(Ast.LiteralKind.NUMBER, ctx.getText(), position(ctx));
            if (ctx.TEXT() != null) {
                var kind = ctx.DATE() != null ? Ast.LiteralKind.DATE
                        : ctx.TIMESTAMP() != null ? Ast.LiteralKind.TIMESTAMP : Ast.LiteralKind.STRING;
                return new Ast.Literal(kind, unquote(ctx.TEXT()), position(ctx));
            }
            if (ctx.NULL() != null) return new Ast.Literal(Ast.LiteralKind.NULL, null, position(ctx));
            if (ctx.TRUE() != null || ctx.FALSE() != null) {
                return new Ast.Literal(Ast.LiteralKind.BOOLEAN, ctx.getText(), position(ctx));
            }
            var value = expression(ctx.expr());
            return ctx.CAST() == null ? value
                    : new Ast.Cast(value, type(ctx.type()), format(ctx.textFormat()), ctx.TRUNCATE() != null, position(ctx));
        }

        @Override public Ast.Call visitCall(EtlDslParser.CallContext ctx) {
            return new Ast.Call(keyword(ctx.getStart().getText()), ctx.expr().stream().map(this::expression).toList(),
                    position(ctx));
        }

        @Override public Ast.Case visitCaseExpr(EtlDslParser.CaseExprContext ctx) {
            var branches = ctx.caseBranch().stream()
                    .map(branch -> new Ast.When(expression(branch.expr(0)), expression(branch.expr(1)))).toList();
            return new Ast.Case(branches, ctx.expr() == null ? null : expression(ctx.expr()), position(ctx));
        }
    }
}
