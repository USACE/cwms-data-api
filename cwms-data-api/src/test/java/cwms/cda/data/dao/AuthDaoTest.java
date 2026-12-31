package cwms.cda.data.dao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.password4j.Argon2Function;
import com.password4j.Password;
import com.password4j.types.Argon2;
import cwms.cda.features.CdaFeatures;
import cwms.cda.security.CwmsAuthException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.Calendar;
import java.util.TimeZone;
import org.jooq.ConnectionCallable;
import org.jooq.DSLContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.togglz.core.context.FeatureContext;
import org.togglz.core.manager.FeatureManager;

class AuthDaoTest {
    private static final String USER = "TEST_USER";
    private static final String KEY_ID = "ak1_12345678";
    private static final String SECRET = "testsecret";

    private AuthDao dao;
    private Connection connection;
    private PreparedStatement keyQuery;
    private ResultSet rows;
    private FeatureManager features;
    private boolean featureWasEnabled;

    @BeforeEach
    void setUp() throws Exception {
        features = FeatureContext.getFeatureManager();
        featureWasEnabled = features.isActive(CdaFeatures.AUTH_RE_ENABLE_NON_HASH_KEY_SUPPORT);
        connection = mock(Connection.class);
        PreparedStatement session = mock(PreparedStatement.class);
        keyQuery = mock(PreparedStatement.class);
        rows = mock(ResultSet.class);
        when(connection.prepareStatement(any(String.class))).thenReturn(session);
        when(connection.prepareStatement(contains("at_api_keys"))).thenReturn(keyQuery);
        when(keyQuery.executeQuery()).thenReturn(rows);
        DSLContext dsl = mock(DSLContext.class);
        when(dsl.connectionResult(any())).thenAnswer(invocation ->
                ((ConnectionCallable<?>) invocation.getArgument(0)).run(connection));
        dao = mock(AuthDao.class, CALLS_REAL_METHODS);
        dao.dsl = dsl;
    }

    @AfterEach
    void tearDown() {
        setLegacySupport(featureWasEnabled);
    }

    private void setLegacySupport(boolean enabled) {
        if (enabled) {
            features.enable(CdaFeatures.AUTH_RE_ENABLE_NON_HASH_KEY_SUPPORT);
        } else {
            features.disable(CdaFeatures.AUTH_RE_ENABLE_NON_HASH_KEY_SUPPORT);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void legacyKeyRequiresFeature(boolean enabled) throws Exception {
        setLegacySupport(enabled);
        when(rows.next()).thenReturn(true);
        when(rows.getString(1)).thenReturn(USER);

        if (enabled) {
            assertEquals(USER, dao.getByApiKey("legacy-key").getName());
            verify(connection).prepareStatement(contains("apikey = ?"));
            verify(keyQuery).setString(1, "legacy-key");
        } else {
            CwmsAuthException error = assertThrows(CwmsAuthException.class,
                    () -> dao.getByApiKey("legacy-key"));
            assertEquals(AuthDao.AUTH_ERROR_MSG, error.getMessage());
            verify(connection, never()).prepareStatement(contains("at_api_keys"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ak1_", "ak1_short", "ak1_12345678"})
    void shortReservedPrefixIsRejectedBeforeLegacyLookup(String key) throws Exception {
        setLegacySupport(true);
        assertThrows(CwmsAuthException.class, () -> dao.getByApiKey(key));
        verify(connection, never()).prepareStatement(contains("at_api_keys"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void hashedKeyWorksWithEitherFeatureSetting(boolean enabled) throws Exception {
        setLegacySupport(enabled);
        when(rows.next()).thenReturn(true);
        when(rows.getString(1)).thenReturn(USER);
        when(rows.getString(2)).thenReturn(KEY_ID + Password.hash(SECRET).withArgon2().getResult());

        assertEquals(USER, dao.getByApiKey(KEY_ID + SECRET).getName());
        verify(connection).prepareStatement(contains("escape '\\'"));
        verify(keyQuery).setString(1, KEY_ID.replace("_", "\\_") + "%");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void hashUpgradePreservesCreationAndExpiration(boolean expiring) throws Exception {
        PreparedStatement insert = mock(PreparedStatement.class);
        when(connection.prepareStatement(AuthDao.CREATE_API_KEY)).thenReturn(insert);
        when(rows.next()).thenReturn(true);
        when(rows.getString(1)).thenReturn(USER);
        Argon2Function previous = Argon2Function.getInstance(19456, 1, 1, 32, Argon2.ID);
        when(rows.getString(2)).thenReturn(KEY_ID + Password.hash(SECRET).with(previous).getResult());
        when(rows.getString(3)).thenReturn("key-name");
        Timestamp created = Timestamp.valueOf("2024-06-10 12:34:56.123");
        Timestamp expires = expiring ? Timestamp.valueOf("2030-07-11 13:45:57.456") : null;
        when(rows.getTimestamp(eq(4), any(Calendar.class))).thenReturn(expires);
        when(rows.getTimestamp(eq(5), any(Calendar.class))).thenReturn(created);

        assertEquals(USER, dao.getByApiKey(KEY_ID + SECRET).getName());

        verify(insert).setString(1, USER);
        verify(insert).setString(2, "key-name");
        verify(insert).setString(eq(3), org.mockito.ArgumentMatchers.startsWith(KEY_ID));
        verify(insert).setTimestamp(eq(4), eq(created),
                argThat(calendar -> calendar.getTimeZone().equals(TimeZone.getTimeZone("UTC"))));
        verify(insert).setTimestamp(eq(5), eq(expires),
                argThat(calendar -> calendar.getTimeZone().equals(TimeZone.getTimeZone("UTC"))));
        verify(insert).execute();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void wrongHashedKeyIsRejectedWithEitherFeatureSetting(boolean enabled) throws Exception {
        setLegacySupport(enabled);
        when(rows.next()).thenReturn(true);
        when(rows.getString(2)).thenReturn(KEY_ID + Password.hash(SECRET).withArgon2().getResult());

        CwmsAuthException error = assertThrows(CwmsAuthException.class,
                () -> dao.getByApiKey(KEY_ID + "wrongsecret"));
        assertEquals(AuthDao.AUTH_ERROR_MSG, error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"ak1_123%5678secret", "ak1_123_5678secret", "ak1_12345678secret%",
        "ak1_12345678secret_", "ak1_12345678secret-é"})
    void invalidHashedKeyCharactersAreRejectedBeforeLookup(String key) throws Exception {
        setLegacySupport(true);
        assertThrows(CwmsAuthException.class, () -> dao.getByApiKey(key));
        verify(connection, never()).prepareStatement(contains("at_api_keys"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void missingHashedKeyIsRejectedWithEitherFeatureSetting(boolean enabled) {
        setLegacySupport(enabled);
        CwmsAuthException error = assertThrows(CwmsAuthException.class,
                () -> dao.getByApiKey(KEY_ID + SECRET));
        assertEquals(AuthDao.AUTH_ERROR_MSG, error.getMessage());
    }
}
