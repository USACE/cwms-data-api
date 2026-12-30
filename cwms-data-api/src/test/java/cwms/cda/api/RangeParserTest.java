package cwms.cda.api;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RangeParserTest {

    @Test
    void testVarious() {
        assertTrue(RangeParser.parse(null).isEmpty());
        assertTrue(RangeParser.parse("").isEmpty());
    }

    @Test
    void testResume() {
        List<long[]> ranges = RangeParser.parse("bytes=100-");
        assertNotNull(ranges);
        assertEquals(1, ranges.size());
        assertArrayEquals(new long[]{100L, -1L}, ranges.get(0));
    }

    @Test
    void testFirstK() {
        List<long[]> ranges = RangeParser.parse("bytes=0-1000");
        assertNotNull(ranges);
        assertEquals(1, ranges.size());
        assertArrayEquals(new long[]{0L, 1000L}, ranges.get(0));
    }

    @Test
    void testFirstOpen() {
        List<long[]> ranges = RangeParser.parse("bytes=0-");
        assertNotNull(ranges);
        assertEquals(1, ranges.size());
        assertArrayEquals(new long[]{0L, -1L}, ranges.get(0));
    }

    @Test
    void testSuffixOpen() {
        List<long[]> ranges = RangeParser.parse("bytes=-50");
        assertNotNull(ranges);
        assertEquals(1, ranges.size());
        assertArrayEquals(new long[]{-1L, 50L}, ranges.get(0));
    }


    @Test
    void testTwoPart() {
        List<long[]> ranges = RangeParser.parse("bytes=0-10,99-100");
        assertNotNull(ranges);
        assertEquals(2, ranges.size());
        assertArrayEquals(new long[]{0L, 10L}, ranges.get(0));
        assertArrayEquals(new long[]{99L, 100L}, ranges.get(1));
    }


    @Test
    void testMultiParse() {
        List<long[]> ranges = RangeParser.parse("bytes=0-99,200-299,-50");
        assertNotNull(ranges);
        assertEquals(3, ranges.size());
        assertArrayEquals(new long[]{0L, 99L}, ranges.get(0));
        assertArrayEquals(new long[]{200L, 299L}, ranges.get(1));
        assertArrayEquals(new long[]{-1L, 50L}, ranges.get(2));
    }


    @Test
    void testTwoWeird() {
        List<long[]> ranges = RangeParser.parse("bytes=0-0,-1");
        assertNotNull(ranges);
        assertEquals(2, ranges.size());
        assertArrayEquals(new long[]{0L, 0L}, ranges.get(0));
        assertArrayEquals(new long[]{-1L, 1L}, ranges.get(1));
    }

    @Test
    void testNotBytes() {
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parse("bits=0-10"));
    }


    @Test
    void testSuffixDoubleNeg() {
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parse("bytes=--64"));
    }


    @Test
    void testSuffixClosed() {
        assertThrows(IllegalArgumentException.class, () ->
                RangeParser.parse("bytes=-50-100"));
    }


    @Test
    void testSuffixDoubleClosed() {
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parse("bytes=-50--100"));
    }

    @Test
    void testInterpret(){

        assertArrayEquals(new long[]{0L, 10L}, RangeParser.interpret(new long[]{0L, 10L}, 100));
        assertArrayEquals(new long[]{0L, 0L}, RangeParser.interpret(new long[]{0L, 0L}, 100));
        assertArrayEquals(new long[]{8L, 12L}, RangeParser.interpret(new long[]{8L, 12L}, 100));
        assertArrayEquals(new long[]{8L, 99L}, RangeParser.interpret(new long[]{8L, 100L}, 100));
        assertArrayEquals(new long[]{8L, 99L}, RangeParser.interpret(new long[]{8L, 200L}, 100));

        // typical resume bytes=10-
        assertArrayEquals(new long[]{10L, 99L}, RangeParser.interpret(new long[]{10L, -1L}, 100));

        // bytes=0-0
        assertArrayEquals(new long[]{0L, 0L}, RangeParser.interpret(new long[]{0L, 0L}, 100));
        // bytes=-1
        assertArrayEquals(new long[]{99L, 99L}, RangeParser.interpret(new long[]{-1L, 1L}, 100));

        // bytes=-50
        assertArrayEquals(new long[]{50L, 99L}, RangeParser.interpret(new long[]{-1L, 50L}, 100));

    }

    @Test
    void testInvalidInterp() {
        // They requested 100-200 but our file is 100 long (only 0-99).
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{100L, 200L}, 100));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{200L, 100L}, 100));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{100L, 100L}, 100));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{99999999, -1L}, 100));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{-1L, -1L}, 100));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parse("bytes=-"));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parseRanges(null));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parseRanges(""));

        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(null, 0));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{1L}, 0));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{-1L, 10L}, 0));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{-5L, 10L}, 5));
    }

    @Test
    void testFirstRanges() {
        assertNull(RangeParser.parseFirstRange(null));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parseFirstRange("bytes=a-b"));
        assertThrows(IllegalArgumentException.class, () -> RangeParser.parseFirstRange("bits=1-3000"));
        assertArrayEquals(new long[]{0L,10L}, RangeParser.parseFirstRange("bytes=0-10,11-20,300-500"));
    }

    @Test
    void oversizedSuffixCoversTheEntireContent() {
        assertArrayEquals(new long[]{0, 5}, RangeParser.interpret(new long[]{-1, 1000}, 6));
    }

    @Test
    void zeroLengthSuffixIsUnsatisfiable() {
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{-1, 0}, 10));
    }

    @ParameterizedTest
    @ValueSource(strings = {"bytes=0-0", "bytes=0-", "bytes=-1"})
    void emptyContentHasNoSatisfiableRange(String header) {
        assertThrows(IllegalArgumentException.class,
            () -> RangeParser.interpret(RangeParser.parseFirstRange(header), 0));
    }

    @Test
    void unknownContentLengthCannotSatisfyARange() {
        assertThrows(IllegalArgumentException.class, () -> RangeParser.interpret(new long[]{0, 0}, -1));
    }

}
