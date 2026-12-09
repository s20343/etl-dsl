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
                if (child instanceof ParserRuleContext) statements.add((Ast.Statement) visit(child));
            }
            return new Ast.Program(ctx.ID().getText(), List.copyOf(statements));
        }

        @Override public Ast.Source visitSource(EtlDslParser.SourceContext ctx) {
            var fields = ctx.field().stream().map(f -> new Ast.Field(f.ID().getText(),
                    Type.valueOf(keyword(f.type().getText())), position(f))).toList();
            return new Ast.Source(ctx.ID().getText(), visitEndpoint(ctx.endpoint()), fields, position(ctx));
        }

        @Override public Ast.Endpoint visitEndpoint(EtlDslParser.EndpointContext ctx) {
            var format = ctx.CSV() != null ? Ast.Format.CSV : Ast.Format.POSTGRESQL;
            return new Ast.Endpoint(format, unquote(ctx.TEXT()), position(ctx));
        }

        @Override public Ast.Transform visitTransform(EtlDslParser.TransformContext ctx) {
            return new Ast.Transform(ctx.ID().getText(), (Ast.Operation) visit(ctx.operation()), position(ctx));
        }

        @Override public Ast.Output visitOutput(EtlDslParser.OutputContext ctx) {
            return new Ast.Output(ctx.ID().getText(), visitEndpoint(ctx.endpoint()), position(ctx));
        }

        @Override public Ast.Filter visitFilterOp(EtlDslParser.FilterOpContext ctx) {
            return new Ast.Filter(ctx.ID().getText(), expression(ctx.expr()));
        }

        @Override public Ast.Select visitSelectOp(EtlDslParser.SelectOpContext ctx) {
            return new Ast.Select(ctx.ID().getText(), ctx.projection().stream().map(this::visitProjection).toList());
        }

        @Override public Ast.MapColumns visitMapOp(EtlDslParser.MapOpContext ctx) {
            return new Ast.MapColumns(ctx.ID().getText(), ctx.projection().stream().map(this::visitProjection).toList());
        }

        @Override public Ast.Projection visitProjection(EtlDslParser.ProjectionContext ctx) {
            return new Ast.Projection(expression(ctx.expr()), ctx.ID() == null ? null : ctx.ID().getText(), position(ctx));
        }

        @Override public Ast.Rename visitRenameOp(EtlDslParser.RenameOpContext ctx) {
            return new Ast.Rename(ctx.ID().getText(), ctx.rename().stream().map(r ->
                    new Ast.Renaming(r.ID(0).getText(), r.ID(1).getText(), position(r))).toList());
        }

        @Override public Ast.Distinct visitDistinctOp(EtlDslParser.DistinctOpContext ctx) {
            return new Ast.Distinct(ctx.ID().getText());
        }

        @Override public Ast.Join visitJoinOp(EtlDslParser.JoinOpContext ctx) {
            return new Ast.Join(ctx.ID(0).getText(), ctx.ID(1).getText(), expression(ctx.expr()));
        }

        @Override public Ast.Group visitGroupOp(EtlDslParser.GroupOpContext ctx) {
            return new Ast.Group(ctx.ID().getText(), ctx.column().stream().map(this::visitColumn).toList(),
                    ctx.aggregate().stream().map(this::visitAggregate).toList());
        }

        @Override public Ast.Aggregate visitAggregate(EtlDslParser.AggregateContext ctx) {
            var function = Ast.Function.valueOf(keyword(ctx.getStart().getText()));
            var column = ctx.column() == null ? null : visitColumn(ctx.column());
            return new Ast.Aggregate(function, column, ctx.ID().getText(), position(ctx));
        }

        @Override public Ast.Column visitColumn(EtlDslParser.ColumnContext ctx) {
            if (ctx.ID().size() == 1) return new Ast.Column(null, ctx.ID(0).getText(), position(ctx));
            return new Ast.Column(ctx.ID(0).getText(), ctx.ID(1).getText(), position(ctx));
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
            if (ctx.column() != null) return visitColumn(ctx.column());
            if (ctx.NUMBER() != null) return new Ast.Literal(Ast.LiteralKind.NUMBER, ctx.getText(), position(ctx));
            if (ctx.TEXT() != null) return new Ast.Literal(Ast.LiteralKind.STRING, unquote(ctx.TEXT()), position(ctx));
            if (ctx.NULL() != null) return new Ast.Literal(Ast.LiteralKind.NULL, null, position(ctx));
            if (ctx.TRUE() != null || ctx.FALSE() != null) {
                return new Ast.Literal(Ast.LiteralKind.BOOLEAN, ctx.getText(), position(ctx));
            }
            var value = expression(ctx.expr());
            return ctx.CAST() == null ? value : new Ast.Cast(value, Type.valueOf(keyword(ctx.type().getText())), position(ctx));
        }
    }
}
