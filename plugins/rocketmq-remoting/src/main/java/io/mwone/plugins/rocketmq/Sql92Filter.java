package io.mwone.plugins.rocketmq;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Small SQL92-subset parser/evaluator used for broker-side RocketMQ message filtering.
 *
 * <p>Supported grammar: {@code AND}, {@code OR}, {@code NOT}, parentheses, comparisons
 * ({@code =}, {@code !=}, {@code <>}, {@code <}, {@code <=}, {@code >}, {@code >=}),
 * {@code [NOT] BETWEEN a AND b}, {@code [NOT] IN (a, b, ...)}, {@code IS [NOT] NULL},
 * {@code [NOT] LIKE}, boolean literals {@code TRUE}/{@code FALSE}, string literals in
 * single quotes, numeric literals and message-property identifiers. Missing properties
 * evaluate to {@code null}. Numeric comparison is used when both sides are numbers
 * (strings that parse as numbers are coerced), otherwise string comparison is used.
 */
final class Sql92Filter {

    private static final char NAME_VALUE_SEPARATOR = 1;
    private static final char PROPERTY_SEPARATOR = 2;

    private final BoolExpr root;

    private Sql92Filter(BoolExpr root) {
        this.root = root;
    }

    static Sql92Filter compile(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("SQL92 expression must not be blank");
        }
        Parser parser = new Parser(expression);
        BoolExpr root = parser.parseExpression();
        parser.expect(TokenType.EOF, "end of expression");
        return new Sql92Filter(root);
    }

    boolean matches(String properties) {
        try {
            return root.eval(parseProperties(properties));
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static Map<String, String> parseProperties(String properties) {
        Map<String, String> result = new HashMap<>();
        if (properties == null || properties.isEmpty()) {
            return result;
        }
        for (String entry : properties.split(String.valueOf(PROPERTY_SEPARATOR))) {
            int idx = entry.indexOf(NAME_VALUE_SEPARATOR);
            if (idx > 0) {
                result.put(entry.substring(0, idx), entry.substring(idx + 1));
            }
        }
        return result;
    }

    // ------------------------------------------------------------------ AST

    private interface BoolExpr {
        boolean eval(Map<String, String> properties);
    }

    private interface Operand {
        Object eval(Map<String, String> properties);
    }

    private record PropertyOperand(String name) implements Operand {
        @Override
        public Object eval(Map<String, String> properties) {
            return properties.get(name);
        }
    }

    private record LiteralOperand(Object value) implements Operand {
        @Override
        public Object eval(Map<String, String> properties) {
            return value;
        }
    }

    private record OrExpr(BoolExpr left, BoolExpr right) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            return left.eval(properties) || right.eval(properties);
        }
    }

    private record AndExpr(BoolExpr left, BoolExpr right) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            return left.eval(properties) && right.eval(properties);
        }
    }

    private record NotExpr(BoolExpr inner) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            return !inner.eval(properties);
        }
    }

    private record LiteralBool(boolean value) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            return value;
        }
    }

    private record Comparison(Operand left, String operator, Operand right) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            Object l = left.eval(properties);
            Object r = right.eval(properties);
            if (l == null || r == null) {
                return false;
            }
            if ("=".equals(operator)) {
                return valuesEqual(l, r);
            }
            if ("!=".equals(operator) || "<>".equals(operator)) {
                return !valuesEqual(l, r);
            }
            Integer cmp = compareValues(l, r);
            if (cmp == null) {
                return false;
            }
            return switch (operator) {
                case "<" -> cmp < 0;
                case "<=" -> cmp <= 0;
                case ">" -> cmp > 0;
                case ">=" -> cmp >= 0;
                default -> false;
            };
        }
    }

    private record Between(boolean negated, Operand value, Operand low, Operand high) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            Object v = value.eval(properties);
            Object lo = low.eval(properties);
            Object hi = high.eval(properties);
            if (v == null || lo == null || hi == null) {
                return false;
            }
            Integer cmpLow = compareValues(v, lo);
            Integer cmpHigh = compareValues(v, hi);
            if (cmpLow == null || cmpHigh == null) {
                return false;
            }
            boolean inside = cmpLow >= 0 && cmpHigh <= 0;
            return negated != inside;
        }
    }

    private record In(boolean negated, Operand value, List<Operand> options) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            Object v = value.eval(properties);
            if (v == null) {
                return false;
            }
            boolean found = false;
            for (Operand option : options) {
                Object candidate = option.eval(properties);
                if (candidate != null && valuesEqual(v, candidate)) {
                    found = true;
                    break;
                }
            }
            return negated != found;
        }
    }

    private record IsNull(boolean negated, Operand value) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            boolean isNull = value.eval(properties) == null;
            return negated != isNull;
        }
    }

    private record Like(boolean negated, Operand value, Operand pattern) implements BoolExpr {
        @Override
        public boolean eval(Map<String, String> properties) {
            Object v = value.eval(properties);
            Object p = pattern.eval(properties);
            if (v == null || p == null) {
                return false;
            }
            boolean matched = likeMatch(String.valueOf(v), String.valueOf(p));
            return negated != matched;
        }
    }

    private static boolean likeMatch(String value, String pattern) {
        StringBuilder regex = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '%') {
                regex.append(".*");
            } else if (c == '_') {
                regex.append('.');
            } else {
                regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        regex.append('$');
        return Pattern.compile(regex.toString(), Pattern.DOTALL).matcher(value).matches();
    }

    private static boolean valuesEqual(Object left, Object right) {
        if (left instanceof Boolean || right instanceof Boolean) {
            Boolean lb = toBoolean(left);
            Boolean rb = toBoolean(right);
            if (lb != null && rb != null) {
                return lb.equals(rb);
            }
            return false;
        }
        BigDecimal ln = toNumber(left);
        BigDecimal rn = toNumber(right);
        if (ln != null && rn != null) {
            return ln.compareTo(rn) == 0;
        }
        return String.valueOf(left).equals(String.valueOf(right));
    }

    private static Integer compareValues(Object left, Object right) {
        BigDecimal ln = toNumber(left);
        BigDecimal rn = toNumber(right);
        if (ln != null && rn != null) {
            return ln.compareTo(rn);
        }
        if (left instanceof Boolean || right instanceof Boolean) {
            Boolean lb = toBoolean(left);
            Boolean rb = toBoolean(right);
            if (lb != null && rb != null) {
                return Boolean.compare(lb, rb);
            }
            return null;
        }
        if (left instanceof Number || right instanceof Number) {
            return null;
        }
        return String.valueOf(left).compareTo(String.valueOf(right));
    }

    private static BigDecimal toNumber(Object value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        if (value instanceof Number number) {
            return new BigDecimal(number.toString());
        }
        if (value instanceof String text) {
            String trimmed = text.trim();
            if (trimmed.isEmpty()) {
                return null;
            }
            try {
                return new BigDecimal(trimmed);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    private static Boolean toBoolean(Object value) {
        if (value instanceof Boolean bool) {
            return bool;
        }
        if (value instanceof String text) {
            if ("true".equalsIgnoreCase(text.trim())) {
                return Boolean.TRUE;
            }
            if ("false".equalsIgnoreCase(text.trim())) {
                return Boolean.FALSE;
            }
        }
        return null;
    }

    // ------------------------------------------------------------------ parser

    private enum TokenType {
        IDENT, STRING, NUMBER, LPAREN, RPAREN, COMMA, OP, TRUE, FALSE, NULL, EOF
    }

    private record Token(TokenType type, String text, int position) {
    }

    private static final class Parser {
        private final String source;
        private final List<Token> tokens = new ArrayList<>();
        private int index;

        Parser(String source) {
            this.source = source;
            tokenize();
        }

        BoolExpr parseExpression() {
            return parseOr();
        }

        private BoolExpr parseOr() {
            BoolExpr left = parseAnd();
            while (matchKeyword("OR")) {
                BoolExpr right = parseAnd();
                left = new OrExpr(left, right);
            }
            return left;
        }

        private BoolExpr parseAnd() {
            BoolExpr left = parseNot();
            while (matchKeyword("AND")) {
                BoolExpr right = parseNot();
                left = new AndExpr(left, right);
            }
            return left;
        }

        private BoolExpr parseNot() {
            if (matchKeyword("NOT")) {
                return new NotExpr(parseNot());
            }
            return parsePrimary();
        }

        private BoolExpr parsePrimary() {
            Token token = peek();
            if (token.type == TokenType.LPAREN) {
                advance();
                BoolExpr inner = parseExpression();
                expect(TokenType.RPAREN, "')'");
                return inner;
            }
            if (token.type == TokenType.TRUE) {
                advance();
                return new LiteralBool(true);
            }
            if (token.type == TokenType.FALSE) {
                advance();
                return new LiteralBool(false);
            }
            if (token.type == TokenType.NULL) {
                throw new IllegalArgumentException("NULL is only valid with IS [NOT] NULL at position "
                        + token.position);
            }
            if (token.type != TokenType.IDENT && token.type != TokenType.STRING
                    && token.type != TokenType.NUMBER) {
                throw new IllegalArgumentException("expected an expression at position " + token.position);
            }
            Operand left = parseOperand();
            if (matchKeyword("IS")) {
                boolean negated = matchKeyword("NOT");
                expect(TokenType.NULL, "NULL");
                return new IsNull(negated, left);
            }
            boolean negated = matchKeyword("NOT");
            if (matchKeyword("BETWEEN")) {
                Operand low = parseOperand();
                expectKeyword("AND");
                Operand high = parseOperand();
                return new Between(negated, left, low, high);
            }
            if (matchKeyword("IN")) {
                expect(TokenType.LPAREN, "'('");
                List<Operand> options = new ArrayList<>();
                options.add(parseOperand());
                while (peek().type == TokenType.COMMA) {
                    advance();
                    options.add(parseOperand());
                }
                expect(TokenType.RPAREN, "')'");
                return new In(negated, left, options);
            }
            if (matchKeyword("LIKE")) {
                Operand pattern = parseOperand();
                return new Like(negated, left, pattern);
            }
            if (negated) {
                throw new IllegalArgumentException("NOT must precede BETWEEN, IN or LIKE at position "
                        + peek().position);
            }
            Token op = peek();
            if (op.type != TokenType.OP) {
                throw new IllegalArgumentException("expected a comparison operator at position " + op.position);
            }
            advance();
            Operand right = parseOperand();
            return new Comparison(left, op.text, right);
        }

        private Operand parseOperand() {
            Token token = peek();
            if (token.type == TokenType.IDENT) {
                advance();
                return new PropertyOperand(token.text);
            }
            if (token.type == TokenType.STRING) {
                advance();
                return new LiteralOperand(token.text);
            }
            if (token.type == TokenType.NUMBER) {
                advance();
                try {
                    return new LiteralOperand(new BigDecimal(token.text));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("invalid number at position " + token.position);
                }
            }
            if (token.type == TokenType.TRUE) {
                advance();
                return new LiteralOperand(Boolean.TRUE);
            }
            if (token.type == TokenType.FALSE) {
                advance();
                return new LiteralOperand(Boolean.FALSE);
            }
            if (token.type == TokenType.NULL) {
                advance();
                return new LiteralOperand(null);
            }
            throw new IllegalArgumentException("expected a value at position " + token.position);
        }

        private boolean matchKeyword(String keyword) {
            Token token = peek();
            if (token.type == TokenType.IDENT && keyword.equalsIgnoreCase(token.text)) {
                advance();
                return true;
            }
            return false;
        }

        private void expectKeyword(String keyword) {
            if (!matchKeyword(keyword)) {
                throw new IllegalArgumentException("expected " + keyword + " at position " + peek().position);
            }
        }

        private void expect(TokenType type, String description) {
            Token token = peek();
            if (token.type != type) {
                throw new IllegalArgumentException("expected " + description + " at position " + token.position);
            }
            advance();
        }

        private Token peek() {
            return tokens.get(Math.min(index, tokens.size() - 1));
        }

        private void advance() {
            if (index < tokens.size() - 1) {
                index++;
            }
        }

        private void tokenize() {
            int i = 0;
            while (i < source.length()) {
                char c = source.charAt(i);
                if (Character.isWhitespace(c)) {
                    i++;
                    continue;
                }
                int start = i;
                if (c == '\'') {
                    i++;
                    StringBuilder value = new StringBuilder();
                    boolean closed = false;
                    while (i < source.length()) {
                        char ch = source.charAt(i);
                        if (ch == '\'') {
                            if (i + 1 < source.length() && source.charAt(i + 1) == '\'') {
                                value.append('\'');
                                i += 2;
                            } else {
                                i++;
                                closed = true;
                                break;
                            }
                        } else {
                            value.append(ch);
                            i++;
                        }
                    }
                    if (!closed) {
                        throw new IllegalArgumentException("unterminated string literal at position " + start);
                    }
                    tokens.add(new Token(TokenType.STRING, value.toString(), start));
                    continue;
                }
                if (isNumberStart(source, i)) {
                    i++;
                    boolean dotSeen = false;
                    while (i < source.length()) {
                        char ch = source.charAt(i);
                        if (Character.isDigit(ch)) {
                            i++;
                        } else if (ch == '.' && !dotSeen) {
                            dotSeen = true;
                            i++;
                        } else {
                            break;
                        }
                    }
                    tokens.add(new Token(TokenType.NUMBER, source.substring(start, i), start));
                    continue;
                }
                if (isIdentifierStart(c)) {
                    i++;
                    while (i < source.length() && isIdentifierPart(source.charAt(i))) {
                        i++;
                    }
                    String text = source.substring(start, i);
                    String upper = text.toUpperCase(Locale.ROOT);
                    TokenType type = switch (upper) {
                        case "TRUE" -> TokenType.TRUE;
                        case "FALSE" -> TokenType.FALSE;
                        case "NULL" -> TokenType.NULL;
                        default -> TokenType.IDENT;
                    };
                    tokens.add(new Token(type, text, start));
                    continue;
                }
                if (c == '(') {
                    tokens.add(new Token(TokenType.LPAREN, "(", start));
                    i++;
                    continue;
                }
                if (c == ')') {
                    tokens.add(new Token(TokenType.RPAREN, ")", start));
                    i++;
                    continue;
                }
                if (c == ',') {
                    tokens.add(new Token(TokenType.COMMA, ",", start));
                    i++;
                    continue;
                }
                if (c == '=' || c == '!' || c == '<' || c == '>') {
                    String op = String.valueOf(c);
                    i++;
                    if (i < source.length()) {
                        char next = source.charAt(i);
                        if ((c == '!' && next == '=') || (c == '<' && (next == '=' || next == '>'))
                                || (c == '>' && next == '=')) {
                            op += next;
                            i++;
                        }
                    }
                    if ("!".equals(op)) {
                        throw new IllegalArgumentException("expected '=' after '!' at position " + start);
                    }
                    tokens.add(new Token(TokenType.OP, op, start));
                    continue;
                }
                throw new IllegalArgumentException("unexpected character '" + c + "' at position " + i);
            }
            tokens.add(new Token(TokenType.EOF, "", source.length()));
        }

        private static boolean isNumberStart(String text, int index) {
            char c = text.charAt(index);
            if (Character.isDigit(c)) {
                return true;
            }
            return c == '-' && index + 1 < text.length() && Character.isDigit(text.charAt(index + 1));
        }

        private static boolean isIdentifierStart(char c) {
            return Character.isLetter(c) || c == '_' || c == '$';
        }

        private static boolean isIdentifierPart(char c) {
            return Character.isLetterOrDigit(c) || c == '_' || c == '.' || c == '$';
        }
    }
}
