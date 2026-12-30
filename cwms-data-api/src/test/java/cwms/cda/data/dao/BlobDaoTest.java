package cwms.cda.data.dao;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import cwms.cda.api.errors.RangeNotSatisfiableException;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.ResultSet;
import java.util.Arrays;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BlobDaoTest {
    private static final byte[] CONTENT = "0123456789".getBytes(StandardCharsets.UTF_8);

    @ParameterizedTest
    @CsvSource({
        "0, -1, 0, 9",
        "0, 0, 0, 0",
        "4, , 4, 9",
        "5, 20, 5, 9",
        "-1, 3, 7, 9",
        "-1, 50, 0, 9"
    })
    void satisfiableRangeIsReadFromTheBlob(long offset, Long end, int from, int to) throws Exception {
        Blob blob = mock(Blob.class);
        ResultSet result = resultSet(blob);
        when(blob.getBinaryStream(from + 1L, to - from + 1L))
                .thenReturn(new ByteArrayInputStream(CONTENT, from, to - from + 1));

        BlobDao.handleResultSet((stream, position, type, length) -> {
            assertEquals(from, position);
            assertEquals(CONTENT.length, length);
            assertArrayEquals(Arrays.copyOfRange(CONTENT, from, to + 1), stream.readAllBytes());
        }, offset, end, result);

        verify(blob).getBinaryStream(from + 1L, to - from + 1L);
        verify(blob).free();
    }

    @ParameterizedTest
    @CsvSource({"40, -1", "5, 2", "-1, 0"})
    void unsatisfiableRangeKeepsItsTypeThroughTheDao(long offset, long end) throws Exception {
        Blob blob = mock(Blob.class);
        ResultSet result = resultSet(blob);
        StreamConsumer consumer = mock(StreamConsumer.class);

        RangeNotSatisfiableException thrown = assertThrows(RangeNotSatisfiableException.class,
                () -> BlobDao.handleResultSet(consumer, offset, end, result));

        // the DAO's connection wrapper must not turn it into something that is no longer a 416
        assertSame(thrown, JooqDao.wrapException(thrown));
        verifyNoInteractions(consumer);
        verify(blob).free();
    }

    private static ResultSet resultSet(Blob blob) throws Exception {
        ResultSet result = mock(ResultSet.class);
        when(result.getString("MEDIA_TYPE_ID")).thenReturn("text/html");
        when(result.getBlob("VALUE")).thenReturn(blob);
        when(blob.length()).thenReturn((long) CONTENT.length);
        return result;
    }
}
