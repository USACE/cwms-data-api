package cwms.cda.data.dao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.password4j.Argon2Function;
import com.password4j.Password;
import com.password4j.types.Argon2;
import cwms.cda.api.DataApiTestIT;
import cwms.cda.features.CdaFeatureManagerProvider;
import cwms.cda.features.CdaFeatures;
import cwms.cda.security.CwmsAuthException;
import fixtures.CwmsDataApiSetupCallback;
import fixtures.TestAccounts;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.jooq.DSLContext;
import org.jooq.Record;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.togglz.core.context.FeatureContext;
import org.togglz.core.manager.FeatureManager;

@Tag("integration")
class AuthDaoTestIT extends DataApiTestIT {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void hashUpgradePreservesKeyLifetime(boolean expiring) throws SQLException {
        String user = TestAccounts.KeyUser.SPK_NORMAL.getName().toUpperCase();
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String keyName = "upgrade-" + suffix;
        String keyId = "ak1_" + suffix.substring(0, 8);
        String secret = "secret" + suffix;
        Argon2Function previous = Argon2Function.getInstance(19456, 1, 1, 32, Argon2.ID);
        String original = keyId + Password.hash(secret).with(previous).getResult();
        Timestamp created = Timestamp.valueOf("2024-06-10 12:34:56");
        Timestamp expires = expiring ? Timestamp.from(Instant.now().plusSeconds(172800)
                .truncatedTo(java.time.temporal.ChronoUnit.SECONDS)) : null;

        CwmsDataApiSetupCallback.getDatabaseLink().connection(c -> {
            DSLContext dsl = DSL.using(c);
            AuthDao dao = AuthDao.getInstance(dsl, null);
            try {
                dsl.execute(AuthDao.CREATE_API_KEY, user, keyName, original, created, expires);
                assertEquals(user, dao.getByApiKey(keyId + secret).getName());
                Record row = dsl.fetchSingle("select apikey, created, expires from cwms_20.at_api_keys "
                        + "where userid = ? and key_name = ?", user, keyName);
                String upgraded = row.get(0, String.class);
                assertNotEquals(original, upgraded);
                assertEquals(created, row.get(1, Timestamp.class));
                assertEquals(expires, row.get(2, Timestamp.class));
                assertEquals(user, dao.getByApiKey(keyId + secret).getName());

                if (expiring) {
                    // Replay the upgraded hash with a past deadline instead of waiting for the database clock.
                    dsl.execute(AuthDao.REMOVE_API_KEY, user, keyName);
                    dsl.execute(AuthDao.CREATE_API_KEY, user, keyName, upgraded, created,
                            Timestamp.from(Instant.now().minusSeconds(172800)));
                    assertThrows(CwmsAuthException.class, () -> dao.getByApiKey(keyId + secret));
                }
            } finally {
                dsl.execute(AuthDao.REMOVE_API_KEY, user, keyName);
            }
        }, "cwms_20");
    }

    @Test
    void checksStoredKeysAndExpirationWithBothFeatureSettings(@TempDir Path tempDir) throws Exception {
        String user = TestAccounts.KeyUser.SPK_NORMAL.getName().toUpperCase();
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String legacyKey = "legacy" + suffix;
        String expiredKey = "expired" + suffix;
        String keyId = "ak1_" + suffix.substring(0, 8);
        String secret = "secret" + suffix;
        String collisionId = suffix.substring(8, 16);
        String keyName = "auth-dao-" + suffix;
        String previousPropertiesFile = System.getProperty(CdaFeatureManagerProvider.PROPERTIES_FILE);
        Path featureFile = Files.createFile(tempDir.resolve("features.properties"));
        System.setProperty(CdaFeatureManagerProvider.PROPERTIES_FILE, featureFile.toString());
        FeatureContext.clearCache();
        FeatureManager features = FeatureContext.getFeatureManager();

        try {
            CwmsDataApiSetupCallback.getDatabaseLink().connection(c -> {
                try {
                    try {
                        try (PreparedStatement insert = c.prepareStatement(AuthDao.CREATE_API_KEY)) {
                            insert.setString(1, user);
                            insert.setString(2, keyName + "-legacy");
                            insert.setString(3, legacyKey);
                            insert.setTimestamp(4, Timestamp.from(Instant.now()));
                            insert.setTimestamp(5, null);
                            insert.executeUpdate();
                            insert.setString(2, keyName + "-expired");
                            insert.setString(3, expiredKey);
                            insert.setTimestamp(5, Timestamp.from(Instant.now().minusSeconds(3600)));
                            insert.executeUpdate();
                            insert.setString(2, keyName + "-prefix");
                            insert.setString(3, "ak1_short");
                            insert.setTimestamp(5, null);
                            insert.executeUpdate();
                            insert.setString(2, keyName + "-collision");
                            insert.setString(3, "ak1X" + collisionId + Password.hash(secret).withArgon2().getResult());
                            insert.executeUpdate();
                            insert.setString(2, keyName + "-hashed");
                            insert.setString(3, keyId + Password.hash(secret).withArgon2().getResult());
                            insert.setTimestamp(5, Timestamp.from(Instant.now().plusSeconds(3600)));
                            insert.executeUpdate();
                        }
                        AuthDao dao = AuthDao.getInstance(DSL.using(c), null);
                        for (boolean enabled : new boolean[] {true, false}) {
                            if (enabled) {
                                features.enable(CdaFeatures.AUTH_RE_ENABLE_NON_HASH_KEY_SUPPORT);
                                assertEquals(user, dao.getByApiKey(legacyKey).getName());
                                assertThrows(CwmsAuthException.class, () -> dao.getByApiKey("legacy%"));
                            } else {
                                features.disable(CdaFeatures.AUTH_RE_ENABLE_NON_HASH_KEY_SUPPORT);
                                assertThrows(CwmsAuthException.class, () -> dao.getByApiKey(legacyKey));
                            }
                            assertThrows(CwmsAuthException.class, () -> dao.getByApiKey("ak1_short"));
                            assertEquals(user, dao.getByApiKey(keyId + secret).getName());
                            assertThrows(CwmsAuthException.class,
                                    () -> dao.getByApiKey("ak1_" + collisionId + secret));
                            assertThrows(CwmsAuthException.class, () -> dao.getByApiKey(keyId + "wrong"));
                            assertThrows(CwmsAuthException.class, () -> dao.getByApiKey(expiredKey));
                            assertThrows(CwmsAuthException.class, () -> dao.getByApiKey("missing" + suffix));
                        }
                    } finally {
                        try (PreparedStatement delete = c.prepareStatement(AuthDao.REMOVE_API_KEY)) {
                            delete.setString(1, user);
                            String[] kinds = {"-legacy", "-expired", "-prefix", "-collision", "-hashed"};
                            for (String kind : kinds) {
                                delete.setString(2, keyName + kind);
                                delete.executeUpdate();
                            }
                        }
                    }
                } catch (SQLException ex) {
                    throw new IllegalStateException(ex);
                }
            }, "cwms_20");
        } finally {
            if (previousPropertiesFile == null) {
                System.clearProperty(CdaFeatureManagerProvider.PROPERTIES_FILE);
            } else {
                System.setProperty(CdaFeatureManagerProvider.PROPERTIES_FILE, previousPropertiesFile);
            }
            FeatureContext.clearCache();
        }
    }
}

