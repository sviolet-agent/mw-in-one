package io.mwone.plugins.rocketmq;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * Unit coverage for the broker-side SQL92 subset parser and evaluator.
 */
class Sql92FilterTest {

    private static final char KV = 1;
    private static final char SEP = 2;

    @Test
    void evaluatesComparisonsBetweenInNullLikeAndBooleanLogic() {
        Sql92Filter range = Sql92Filter.compile("a between 0 and 3");
        assertTrue(range.matches(props("a", "1")));
        assertTrue(range.matches(props("a", "3")));
        assertFalse(range.matches(props("a", "9")));
        assertFalse(range.matches(props("other", "1")));

        Sql92Filter example = Sql92Filter.compile("(a > 10 AND a < 100) OR (b IS NOT NULL AND b=TRUE)");
        assertTrue(example.matches(props("a", "50")));
        assertFalse(example.matches(props("a", "150")));
        assertTrue(example.matches(props("a", "150", "b", "true")));
        assertFalse(example.matches(props("a", "150", "b", "false")));

        Sql92Filter membership = Sql92Filter.compile("region IN ('east', 'west') AND name LIKE 'svc_%'");
        assertTrue(membership.matches(props("region", "east", "name", "svc_api")));
        assertFalse(membership.matches(props("region", "north", "name", "svc_api")));

        Sql92Filter notBetween = Sql92Filter.compile("a NOT BETWEEN 0 AND 3");
        assertTrue(notBetween.matches(props("a", "9")));
        assertFalse(notBetween.matches(props("a", "1")));

        Sql92Filter isNull = Sql92Filter.compile("missing IS NULL AND a IS NOT NULL");
        assertTrue(isNull.matches(props("a", "1")));
        assertFalse(isNull.matches(props("missing", "x", "a", "1")));
    }

    @Test
    void rejectsUnsupportedSyntaxWithClearMessage() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> Sql92Filter.compile("a + 1 > 2"));
        assertTrue(error.getMessage().contains("unexpected character"), error.getMessage());
        assertThrows(IllegalArgumentException.class, () -> Sql92Filter.compile("a"));
        assertThrows(IllegalArgumentException.class, () -> Sql92Filter.compile(""));
    }

    private static String props(String... pairs) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < pairs.length; i += 2) {
            if (sb.length() > 0) {
                sb.append(SEP);
            }
            sb.append(pairs[i]).append(KV).append(pairs[i + 1]);
        }
        return sb.toString();
    }
}