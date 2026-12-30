package cwms.cda.api;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import cwms.cda.api.errors.CdaError;
import cwms.cda.api.errors.RangeNotSatisfiableException;
import cwms.cda.data.dao.StreamConsumer;
import io.javalin.http.Context;
import io.javalin.http.Header;
import io.javalin.http.HttpStatus;
import io.javalin.mock.servlet.ServletOutputStreamImpl;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.function.LongConsumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class RangeRequestUtilTest {
    private static final String CONTENT = "<html><script>alert('stored content')</script><p>Report</p></html>";
    private static final String CSP = "Content-Security-Policy";

    static Stream<Arguments> mediaTypes() {
        return Stream.of(
                Arguments.of("text/html", "sandbox"),
                Arguments.of("application/xhtml+xml", "sandbox"),
                Arguments.of("image/svg+xml", "sandbox"),
                Arguments.of("application/xml", "sandbox"),
                Arguments.of("text/xml", "sandbox"),
                Arguments.of("application/octet-stream", "sandbox"),
                Arguments.of("application/pdf, text/html", "sandbox"),
                Arguments.of("text/plain, text/html", "sandbox"),
                Arguments.of("", "sandbox"),
                Arguments.of(null, "sandbox"),
                Arguments.of("application/pdf", null),
                Arguments.of("image/png", null),
                Arguments.of("IMAGE/JPEG", null),
                Arguments.of("image/gif", null),
                Arguments.of("text/plain", null));
    }

    @Test
    void missingStoredContentReturns404() throws Exception {
        Context ctx = mock(Context.class);
        LongConsumer onContent = mock(LongConsumer.class);
        StreamConsumer consumer = RangeRequestUtil.storedContentConsumer(ctx, onContent);

        consumer.accept(null, 0, "text/html", 0);

        verify(ctx).status(HttpStatus.NOT_FOUND);
        verify(ctx).json(any(CdaError.class));
        verify(ctx, never()).outputStream();
        verifyNoInteractions(onContent);
    }

    @Test
    void storedContentConsumerWritesUnmodifiedContentAndRecordsSize() throws Exception {
        Context ctx = mock(Context.class);
        LongConsumer onContent = mock(LongConsumer.class);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        when(ctx.outputStream()).thenReturn(new ServletOutputStreamImpl(output));
        byte[] original = CONTENT.getBytes(StandardCharsets.UTF_8);
        StreamConsumer consumer = RangeRequestUtil.storedContentConsumer(ctx, onContent);

        consumer.accept(new ByteArrayInputStream(original), 0, "text/html", original.length);

        assertArrayEquals(original, output.toByteArray());
        verify(onContent).accept(original.length);
        verifyContentHeaders(ctx, "text/html", "sandbox", original.length);
        verify(ctx, never()).header(eq(Header.CONTENT_DISPOSITION), anyString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"text/html", "application/pdf"})
    void downloadIsSentAsAttachment(String mediaType) throws Exception {
        Context ctx = mock(Context.class);
        when(ctx.queryParam(Controllers.DOWNLOAD)).thenReturn("true");
        when(ctx.header(Header.RANGE)).thenReturn("bytes=6-20");
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        when(ctx.outputStream()).thenReturn(new ServletOutputStreamImpl(output));
        byte[] original = CONTENT.getBytes(StandardCharsets.UTF_8);

        // the DAO has already positioned the stream at the start of the range
        RangeRequestUtil.seekableStream(ctx, new ByteArrayInputStream(original, 6, 15), 6, mediaType,
            original.length);

        assertEquals(CONTENT.substring(6, 21), output.toString(StandardCharsets.UTF_8));
        verify(ctx).header(Header.CONTENT_DISPOSITION, "attachment");
        verify(ctx).status(HttpStatus.PARTIAL_CONTENT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"bytes=200-", "bytes=5-2", "bytes=-0"})
    void unsatisfiableRangeThrowsBeforeWriting(String range) {
        Context ctx = mock(Context.class);
        when(ctx.header(Header.RANGE)).thenReturn(range);
        byte[] original = CONTENT.getBytes(StandardCharsets.UTF_8);

        RangeNotSatisfiableException thrown = assertThrows(RangeNotSatisfiableException.class,
            () -> RangeRequestUtil.seekableStream(ctx, new ByteArrayInputStream(original), "text/html",
                original.length));

        assertEquals(original.length, thrown.getTotalBytes());
        verify(ctx, never()).outputStream();
    }

    @Test
    void malformedRangeIsNotTreatedAsUnsatisfiable() {
        Context ctx = mock(Context.class);
        when(ctx.header(Header.RANGE)).thenReturn("items=0-1");
        byte[] content = CONTENT.getBytes(StandardCharsets.UTF_8);

        IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
            () -> RangeRequestUtil.seekableStream(ctx, new ByteArrayInputStream(content), "text/plain",
                content.length));

        assertFalse(thrown instanceof RangeNotSatisfiableException);

        verify(ctx, never()).outputStream();
    }

    @ParameterizedTest
    @MethodSource("mediaTypes")
    void fullStreamResponse(String mediaType, String expectedPolicy) throws Exception {
        Context ctx = mock(Context.class);
        byte[] content = CONTENT.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        when(ctx.outputStream()).thenReturn(new ServletOutputStreamImpl(output));

        RangeRequestUtil.seekableStream(ctx, new ByteArrayInputStream(content), mediaType, content.length);

        assertArrayEquals(content, output.toByteArray());
        verifyContentHeaders(ctx, mediaType, expectedPolicy, content.length);
        verify(ctx, never()).status(HttpStatus.PARTIAL_CONTENT);
        verify(ctx, never()).header(eq(Header.CONTENT_RANGE), anyString());
    }

    @ParameterizedTest
    @MethodSource("mediaTypes")
    void partialStreamResponse(String mediaType, String expectedPolicy) throws Exception {
        Context ctx = mock(Context.class);
        when(ctx.header(Header.RANGE)).thenReturn("bytes=6-20");
        byte[] content = CONTENT.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        when(ctx.outputStream()).thenReturn(new ServletOutputStreamImpl(output));
        byte[] expected = CONTENT.substring(6, 21).getBytes(StandardCharsets.UTF_8);

        RangeRequestUtil.seekableStream(ctx, new ByteArrayInputStream(content), mediaType, content.length);

        assertArrayEquals(expected, output.toByteArray());
        verifyContentHeaders(ctx, mediaType, expectedPolicy, expected.length);
        verify(ctx).status(HttpStatus.PARTIAL_CONTENT);
        verify(ctx).header(Header.CONTENT_RANGE, "bytes 6-20/" + content.length);
    }

    private static void verifyContentHeaders(Context ctx, String mediaType, String expectedPolicy, int contentLength) {
        verify(ctx).contentType(mediaType);
        verify(ctx).header(Header.ACCEPT_RANGES, "bytes");
        verify(ctx).header(Header.CONTENT_LENGTH, String.valueOf(contentLength));
        if (expectedPolicy == null) {
            verify(ctx, never()).header(eq(CSP), anyString());
        } else {
            verify(ctx).header(CSP, expectedPolicy);
        }
    }
}
