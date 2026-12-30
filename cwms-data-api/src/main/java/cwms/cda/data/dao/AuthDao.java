package cwms.cda.data.dao;

import com.google.common.flogger.FluentLogger;
import com.password4j.Hash;
import com.password4j.HashUpdate;
import cwms.cda.CwmsDataApiAttributes;
import cwms.cda.api.errors.AlreadyExists;
import cwms.cda.data.dto.auth.ApiKey;
import cwms.cda.datasource.ConnectionPreparer;
import cwms.cda.datasource.ConnectionPreparingDataSource;
import cwms.cda.datasource.DelegatingConnectionPreparer;
import cwms.cda.datasource.DirectUserPreparer;
import cwms.cda.datasource.SessionOfficePreparer;
import cwms.cda.datasource.SessionTimeZonePreparer;
import cwms.cda.helpers.ResourceHelper;
import cwms.cda.features.CdaFeatures;
import cwms.cda.security.CwmsAuthException;
import cwms.cda.security.DataApiPrincipal;
import cwms.cda.security.MissingRolesException;
import cwms.cda.security.Role;
import io.javalin.security.RouteRole;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;
import org.togglz.core.context.FeatureContext;

import com.password4j.Password;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.jetbrains.annotations.NotNull;
import org.jooq.DSLContext;
import org.jooq.exception.DataAccessException;

import static cwms.cda.data.dao.JooqDao.connection;

public class AuthDao extends Dao<DataApiPrincipal> {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();
    public static final String SCHEMA_TOO_OLD = "The CWMS-Data-API requires schema version "
                                             + "23.03.16 or later to handle authorization operations.";
    public static final String DATA_API_PRINCIPAL = "DataApiPrincipal";
    public static final String AUTH_ERROR_MSG = "Authentication failed. The API Key may be invalid or no longer active.";
    private static final String API_KEY_V1_PREFIX = "ak1_";
    private static final Pattern API_KEY_V1_CHARACTERS = Pattern.compile("[A-Za-z0-9]+");
    private static final int API_KEY_ID_LENGTH = 12;
    private static final int API_KEY_SECRET_LENGTH = 256;
    public static final int API_KEY_TOTAL_LENGTH = API_KEY_ID_LENGTH + API_KEY_SECRET_LENGTH;
    // At this level we just care that the user has permissions in *any* office
    private static final String RETRIEVE_GROUPS_OF_USER =
            ResourceHelper.getResourceAsString("/cwms/data/sql/user_groups.sql", AuthDao.class);

    private static final String SET_API_USER_DIRECT = "begin "
        + "cwms_env.set_session_user_direct(upper(?));"
        + "end;";

    private static final String SET_API_USER_DIRECT_WITH_OFFICE = "begin "
        + "cwms_env.set_session_user_direct(upper(?),upper(?)); end;";

    private static final String CHECK_API_KEY =
        "select userid, apikey, key_name, expires, created from cwms_20.at_api_keys where (expires is null or expires >= systimestamp) " +
            "and apikey like ? escape '\\'";

    private static final String CHECK_LEGACY_API_KEY =
        "select userid, apikey, key_name, expires from cwms_20.at_api_keys "
            + "where (expires is null or expires >= systimestamp) and apikey = ?";

    private static final String USER_FOR_EDIPI =
        "select userid from cwms_20.at_sec_cwms_users where edipi = ?";

    // NOTE: the column name *should* be principal_name. It was spelled incorrectly and never changed for the life of the schema.
    private static final String USER_EXISTS =
        "select userid from cwms_20.at_sec_cwms_users where principle_name = ?";

    private static final String ADD_CWMS_USER = "CALL cwms_20.cwms_sec.create_user(?,?,?,?)";
    private static final String UPDATE_INFO = "CALL cwms_20.cwms_upass.update_user_data(?,?,null,null,null,?,?)";

    public static final String CREATE_API_KEY = "insert into cwms_20.at_api_keys"
            + "(userid, key_name, apikey, created, expires) values(UPPER(?),?,?,?,?)";
    public static final String REMOVE_API_KEY = "delete from cwms_20.at_api_keys "
            + "where UPPER(userid) = UPPER(?) and key_name = ?";
    public static final String LIST_KEYS = "select userid, key_name, created, expires "
            + "from cwms_20.at_api_keys where UPPER(userid) = UPPER(?) order by created desc";
    public static final String GET_SINGLE_KEY = "select userid, key_name, created, expires "
            + "from cwms_20.at_api_keys where UPPER(userid) = UPPER(?) and key_name = ?";
    public static final String ONLY_OWN_KEY_MESSAGE = "You may not create API keys for any user other than your own.";

    private static boolean hasCwmsEnvMultiOfficeAuthFix = false;
    private static String connectionUser = null;
    private static String defaultOffice = null;

    /**
     * Since every request uses this instead of constantly creating new objects we keep
     * one per servicing thread and just reset the context so that setClientInfo still
     * makes sense.
     */
    private static ThreadLocal<AuthDao> instance = new ThreadLocal<>();

    private AuthDao(DSLContext dsl, String defaultOffice) {
        super(dsl);
        if (getDbVersion(dsl) < Dao.CWMS_23_03_16) {
            throw new RuntimeException(SCHEMA_TOO_OLD);
        }

        if (AuthDao.defaultOffice == null) {
            AuthDao.defaultOffice = defaultOffice;
            try {
                connectionUser = dsl.connectionResult(c -> c.getMetaData().getUserName());
                dsl.execute("BEGIN cwms_env.set_session_user_direct(?,?); END;", connectionUser, defaultOffice);
                hasCwmsEnvMultiOfficeAuthFix = true;
            } catch (DataAccessException ex) {
                if (ex.getLocalizedMessage()
                    .toLowerCase()
                    .contains("wrong number or types of arguments in call")) {
                    hasCwmsEnvMultiOfficeAuthFix = false;
                }
            }
        }
    }

    /**
     * Get Appropriate instance of the AuthDAO. Setup with the given DSLContext.
     * The instance of AuthDAO returned is local to a given servicing thread.
     *
     * @param dsl the DSLContext to use
     * @param defaultOffice can be null
     * @return an instance of the AuthDAO
     */
    public static AuthDao getInstance(DSLContext dsl, String defaultOffice) {
        AuthDao dao = instance.get();
        if (dao == null) {
            dao = new AuthDao(dsl,defaultOffice);
            instance.set(dao);
        } else {
            dao.resetContext(dsl);
        }
        return dao;
    }

    /**
     * Used in sections of code that will always be called after the default office is set
     * but that still need to interact with this DAO.
     * @param dsl the DSLContext to use
     * @return an instance of the AuthDAO
     */
    public static AuthDao getInstance(DSLContext dsl) {
        return getInstance(dsl, null);
    }


    /**
     * Reserved for future use, get user principal by presented unique name and office.
     * (Also required by Dao&lt;DataApiPrincipal&gt;)
     */
    @Override
    public Optional<DataApiPrincipal> getByUniqueName(String uniqueName, String limitToOffice) throws CwmsAuthException {
        throw new UnsupportedOperationException("Unimplemented method 'getByUniqueName'");
    }

    /**
     * Retrieve required user information from database for a given APIKEY.
     * @param apikey the key to look up.
     * @return valid DataApiPrincipal object for further authorization verification.
     * @throws CwmsAuthException throw for any issue with verification of Key or user information.
     */
    public DataApiPrincipal getByApiKey(String apikey) throws CwmsAuthException {
        String userName = checkKey(apikey);
        Set<RouteRole> roles = getRolesForUser(userName);
        return new DataApiPrincipal(userName,roles);
    }

    /**
     * Setup session environment so we can query the required tables.
     * @param conn the connection to setup.
     * @throws SQLException if there is an issue setting up the session.
     */
    static void setSessionForAuthCheck(Connection conn) throws SQLException {
        if (hasCwmsEnvMultiOfficeAuthFix) {
            try (PreparedStatement setApiUser = conn.prepareStatement(SET_API_USER_DIRECT_WITH_OFFICE)) {
                setApiUser.setString(1,connectionUser);
                setApiUser.setString(2,defaultOffice);
                setApiUser.execute();
            }
        } else {
            try (PreparedStatement setApiUser = conn.prepareStatement(SET_API_USER_DIRECT)) {
                setApiUser.setString(1,connectionUser);
                setApiUser.execute();
            }
        }
    }

    private static String hashApiKey(String apiKey) {
        return Password.hash(apiKey)
            .withArgon2()
            .getResult();
    }

    private String checkKey(String key) throws CwmsAuthException {
        try {
            return dsl.connectionResult(c -> {
                setSessionForAuthCheck(c);

                boolean legacySupport = FeatureContext.getFeatureManager()
                        .isActive(CdaFeatures.AUTH_RE_ENABLE_NON_HASH_KEY_SUPPORT);

                if (key.startsWith(API_KEY_V1_PREFIX) && key.length() > API_KEY_ID_LENGTH) {
                    if (!API_KEY_V1_CHARACTERS.matcher(key.substring(API_KEY_V1_PREFIX.length())).matches()) {
                        throw new CwmsAuthException(AUTH_ERROR_MSG);
                    }
                    try (PreparedStatement checkForKey = c.prepareStatement(CHECK_API_KEY)) {
                        String keyId = key.substring(0, API_KEY_ID_LENGTH);
                        checkForKey.setString(1, keyId.replace("_", "\\_") + "%");
                        try (ResultSet rs = checkForKey.executeQuery()) {
                            if (rs.next()) {
                                String secretKey = key.substring(API_KEY_ID_LENGTH);
                                String storedKey = rs.getString(2);
                                String persistentHash = storedKey.substring(API_KEY_ID_LENGTH);
                                HashUpdate hashUpdate = checkKey(secretKey, persistentHash);
                                if (hashUpdate.isVerified()) {
                                    String userId = rs.getString(1);
                                    if (hashUpdate.isUpdated()) {
                                        Hash newHash = hashUpdate.getHash();
                                        String newHashedApiKey = keyId + newHash.getResult();
                                        String keyName = rs.getString(3);
                                        Timestamp expires = rs.getTimestamp(4, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
                                        Timestamp created = rs.getTimestamp(5, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
                                        updateHash(c, userId, keyName, created, expires, newHashedApiKey);
                                    }
                                    return userId;
                                }
                            }
                        }
                    }
                } else if (legacySupport && !key.startsWith(API_KEY_V1_PREFIX)) {
                    try (PreparedStatement checkForKey = c.prepareStatement(CHECK_LEGACY_API_KEY)) {
                        checkForKey.setString(1, key);
                        try (ResultSet rs = checkForKey.executeQuery()) {
                            if (rs.next()) {
                                return rs.getString(1);
                            }
                        }
                    }
                }
                throw new CwmsAuthException(AUTH_ERROR_MSG);
            });
        } catch (RuntimeException ex) {
            // Don't expose internal database errors
            logger.atWarning().withCause(ex).log("Error verifying API key.");
            throw new CwmsAuthException(AUTH_ERROR_MSG);
        }
    }

    private static HashUpdate checkKey(String keyFromClient, String persistentHash) {
        return Password.check(keyFromClient, persistentHash)
            .andUpdate()
            .withArgon2();
    }

    private void updateHash(Connection c, String userId, String keyName, Timestamp created, Timestamp expires, String apiKey)
        throws SQLException {
        //Schema does not allow for row updates. Delete + recreate
        try (PreparedStatement deleteKey = c.prepareStatement(REMOVE_API_KEY)) {
            deleteKey.setString(1, userId);
            deleteKey.setString(2, keyName);
            deleteKey.execute();
        }
        try (PreparedStatement createKey = c.prepareStatement(CREATE_API_KEY)) {
            createKey.setString(1, userId);
            createKey.setString(2, keyName);
            createKey.setString(3, apiKey);
            createKey.setTimestamp(4, created, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            createKey.setTimestamp(5, expires, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            createKey.execute();
        }
    }

    /**
     *
     * @param edipi the edipi to look up.
     * @return the username for the given edipi.
     * @throws CwmsAuthException if the user is not in the database.
     */
    private String userForEdipi(long edipi) throws CwmsAuthException {
        try {
            return dsl.connectionResult(c -> {
                setSessionForAuthCheck(c);
                try (PreparedStatement userForEdipi = c.prepareStatement(USER_FOR_EDIPI)) {
                    userForEdipi.setLong(1, edipi);
                    try (ResultSet rs = userForEdipi.executeQuery()) {
                        if (rs.next()) {
                            return rs.getString(1);
                        } else {
                            // TODO: add user to database, queue email admins to assign groups appropriately
                            throw new CwmsAuthException("User not in database.");
                        }
                    }
                }
            });
        } catch (DataAccessException ex) {
            Throwable t = ex.getCause();
            if (t instanceof CwmsAuthException) {
                throw (CwmsAuthException)t;
            } else {
                throw ex;
            }
        }
    }

    private String userForPrincipal(String principal) throws CwmsAuthException {
        try {
            return dsl.connectionResult(c -> {
                setSessionForAuthCheck(c);
                try (PreparedStatement userForEdipi = c.prepareStatement(USER_EXISTS)) {
                    userForEdipi.setString(1, principal);
                    try (ResultSet rs = userForEdipi.executeQuery()) {
                        if (rs.next()) {
                            return rs.getString(1);
                        } else {
                            return null;
                        }
                    }
                }
            });
        } catch (DataAccessException ex) {
            logger.atInfo().withCause(ex).log("Unable to lookup user.");
            throw new CwmsAuthException("Unable to lookup user.", ex);
        }
    }

    /**
     * Build a DataApiPrincipal from a given EDIPI value.
     * @param edipi the Edipi value to look up.
     * @return the DataApiPrincipal object for the given edipi.
     * @throws CwmsAuthException if the user is not in the database.
     */
    public DataApiPrincipal getPrincipalFromEdipi(Long edipi) throws CwmsAuthException {
        String username = userForEdipi(edipi);
        Set<RouteRole> roles = this.getRolesForUser(username);
        return new DataApiPrincipal(username, roles);
    }

    /**
     * Retrieve roles a user has.
     * @param user the user to look up.
     * @return a set of roles the user has.
     */
    private Set<RouteRole> getRolesForUser(String user) {
        final Set<RouteRole> roles = new HashSet<>();
        dsl.connection(c -> {
            setSessionForAuthCheck(c);
            try (PreparedStatement getRoles = c.prepareStatement(RETRIEVE_GROUPS_OF_USER)) {
                getRoles.setString(1,user);
                try (ResultSet rs = getRoles.executeQuery()) {
                    while (rs.next()) {
                        roles.add(new Role(rs.getString(1)));
                    }
                }
            } catch (SQLException ex) {
                logger.atWarning().withCause(ex).log("Failed to retrieve any roles for user.");
            }
        });
        return roles;
    }

    /**
     * Allows connection to be correctly setup, key is used to assert user, then the office
     * is set to the user specified office for further checks within the database.
     * NOTE: side affect on ctx for this session.
     *
     * @param ctx javalin context if additional parameters are required.
     * @param p User information
     */
    public static void prepareContextWithUser(Context ctx, DataApiPrincipal p) {
        Objects.requireNonNull(ctx, "A valid Javalin Context must be provided to this call.");
        Objects.requireNonNull(p, "A valid data api principal must be provided to this call.");
        logger.atInfo()
              .atMostEvery(5,TimeUnit.SECONDS)
              .log("Validated Api Key for user=%s", p.getName());
        DataSource dataSource = JooqDao.getDataSourceFromContext(ctx);
        ConnectionPreparer userPreparer = new DirectUserPreparer(p.getName());
        ctx.attribute(DATA_API_PRINCIPAL,p);
        if (dataSource instanceof ConnectionPreparingDataSource cpDs) {
            ConnectionPreparer existingPreparer = cpDs.getPreparer();
            // Have it do our extra step last.
            cpDs.setPreparer(new DelegatingConnectionPreparer(existingPreparer, userPreparer));
        } else {
            ctx.attribute(CwmsDataApiAttributes.DATA_SOURCE_KEY.getId(),
                          new ConnectionPreparingDataSource(userPreparer, dataSource));
        }
    }

    /**
     * Primary logic to determine if a given principal can perform the desired operation.
     * Throws exception if not valid, otherwise just returns.
     * @param ctx the context to check
     * @param p the principal to check
     * @param routeRoles the required roles
     * @throws CwmsAuthException if the user is not authorized
     */
    public static void isAuthorized(Context ctx, DataApiPrincipal p, Set<RouteRole> routeRoles) throws CwmsAuthException {
        isAuthorized(ctx, p, routeRoles, (principal, requiredRoles) ->
                principal.getRoles().containsAll(requiredRoles));
    }

    /**
     * logic to determine if a given principal can perform the desired operation based on a predicate.
     * Throws exception if not valid, otherwise just returns.
     * @param ctx the context to check
     * @param p the principal to check
     * @param routeRoles the route roles
     * @param authorizer the authorizer logic for the route roles
     * @throws CwmsAuthException if the user is not authorized
     */
    public static void isAuthorized(Context ctx, DataApiPrincipal p, Set<RouteRole> routeRoles,
                                    BiPredicate<DataApiPrincipal, Set<RouteRole>> authorizer) throws CwmsAuthException {
        if (routeRoles == null || routeRoles.isEmpty()) {
            logger.atFinest().log("Passthrough, no required roles defined.");
            return;
        }

        if (p != null && authorizer.test(p, routeRoles)) {
            logger.atFinest().log("User is authorized.");
        } else {
            if (p == null) {
                throw new CwmsAuthException("No credentials provided.", 401);
            } else {
                throw new MissingRolesException(getMissingRoles(routeRoles, p));
            }
        }
    }

    /**
     * Set the Context and datasource to be suitable for processing guest requests.
     */
    public void prepareGuestContext(Context ctx) {
        DataSource dataSource = ctx.appData(CwmsDataApiAttributes.DATA_SOURCE_KEY);
        SessionTimeZonePreparer utcPrep = new SessionTimeZonePreparer();
        ConnectionPreparer officePreparer = new SessionOfficePreparer(defaultOffice);
        ConnectionPreparer userPreparer = new DirectUserPreparer(connectionUser);
        ConnectionPreparer guestPreparer = new DelegatingConnectionPreparer(utcPrep, userPreparer, officePreparer);

        if (dataSource instanceof ConnectionPreparingDataSource) {
            ConnectionPreparingDataSource cpDs = (ConnectionPreparingDataSource)dataSource;
            ConnectionPreparer existingPreparer = cpDs.getPreparer();

            // Have it do our extra step last.
            cpDs.setPreparer(new DelegatingConnectionPreparer(existingPreparer, guestPreparer));
        } else {
            ctx.attribute(CwmsDataApiAttributes.DATA_SOURCE_KEY.getId(),
                          new ConnectionPreparingDataSource(guestPreparer, dataSource));
        }
    }

    private static List<String> getMissingRoles(@NotNull Set<RouteRole> requiredRoles,
                                                @NotNull DataApiPrincipal p) {
        Set<RouteRole> specifiedRoles = p.getRoles();
        Set<RouteRole> missing = new LinkedHashSet<>(requiredRoles);
        missing.removeAll(specifiedRoles);
        return missing.stream()
                .map(Object::toString)
                .toList();
    }


    /**
     * Return create an ApiKey for future authentication and authorization.
     * @param p Principal object, to get the username
     * @param sourceData new key is created based on userId, keyname and expires info from this key.
     * @return The created ApiKey
     * @throws CwmsAuthException if the key cannot be created.
     */
    public ApiKey createApiKey(DataApiPrincipal p, ApiKey sourceData) throws CwmsAuthException {

        try {
            if (!p.getName().equalsIgnoreCase(sourceData.getUserId())) {
                throw new CwmsAuthException(ONLY_OWN_KEY_MESSAGE, HttpStatus.UNAUTHORIZED.getCode());
            }
            SecureRandom randomSource = SecureRandom.getInstanceStrong();
            String secretKey = generateSecretKey(randomSource);
            String keyId = generateKeyId(randomSource);
            String fullApiKey = keyId + secretKey;
            final ApiKey newKey = new ApiKey(
                    sourceData.getUserId().toUpperCase(),
                    sourceData.getKeyName(),
                    fullApiKey,
                    ZonedDateTime.now(ZoneId.of("UTC")),
                    sourceData.getExpires()
            );
             connection(dsl, c -> {
                setSessionForAuthCheck(c);
                try (PreparedStatement createKey = c.prepareStatement(CREATE_API_KEY)) {
                    createKey.setString(1, newKey.getUserId());
                    createKey.setString(2, newKey.getKeyName());
                    createKey.setString(3, keyId + hashApiKey(secretKey));
                    createKey.setDate(4, new Date(newKey.getCreated().toInstant().toEpochMilli()),
                            Calendar.getInstance(TimeZone.getTimeZone("UTC")));
                    if (newKey.getExpires() != null) {
                        createKey.setDate(5, new Date(newKey.getExpires().toInstant().toEpochMilli()),
                                Calendar.getInstance(TimeZone.getTimeZone("UTC")));
                    } else {
                        createKey.setDate(5,null);
                    }
                    createKey.execute();
                } catch (SQLException e) {
                    if (e.getErrorCode() == 1) {
                        throw new AlreadyExists("An API key with this name already exists for this user.", e);
                    }
                    DataAccessException re = new DataAccessException(e.getMessage(), e);
                    throw JooqDao.wrapException(re);
                }
            });
            return newKey;
        } catch (NoSuchAlgorithmException ex) {
            throw new CwmsAuthException("Unable to generate appropriate key.", ex,
                    HttpStatus.INTERNAL_SERVER_ERROR.getCode());
        }


    }

    private static String generateSecretKey(SecureRandom randomSource) {
        return randomSource.ints('0', 'z') // allow a-zA-Z0-9
            .filter(i -> (i <= 57 || i >= 65) && (i <= 90 || i >= 97)) // actually filter to above
            .limit(API_KEY_SECRET_LENGTH)
            .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
            .toString();
    }

    private static String generateKeyId(SecureRandom randomSource) {
        return API_KEY_V1_PREFIX + randomSource.ints('0', 'z') // allow a-zA-Z0-9
            .filter(i -> (i <= 57 || i >= 65) && (i <= 90 || i >= 97)) // actually filter to above
            .limit(API_KEY_ID_LENGTH - API_KEY_V1_PREFIX.length())
            .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
            .toString();
    }

    /**
     * Return all API Keys for a given user.
     * @param p User for which we want the keys
     * @return List of all the keys, with the actual key removed (only user,name,created, and expires)
     */
    public List<ApiKey> apiKeysForUser(DataApiPrincipal p) {
        List<ApiKey> keys = new ArrayList<>();
        dsl.connection(c -> {
            setSessionForAuthCheck(c);
            try (PreparedStatement listKeys = c.prepareStatement(LIST_KEYS)) {
                listKeys.setString(1,p.getName());
                try (ResultSet rs = listKeys.executeQuery()) {
                    while (rs.next()) {
                        keys.add(rs2ApiKey(rs));
                    }
                }
            }
        });
        return keys;
    }

    public ApiKey apiKeyForUser(DataApiPrincipal p, String keyName) {
        return dsl.connectionResult(c -> {
            setSessionForAuthCheck(c);
            try (PreparedStatement singleKey = c.prepareStatement(GET_SINGLE_KEY)) {
                singleKey.setString(1,p.getName());
                singleKey.setString(2,keyName);
                try (ResultSet rs = singleKey.executeQuery()) {
                    if (rs.next()) {
                        return rs2ApiKey(rs);
                    } else {
                        return null;
                    }
                }
            }
        });
    }

    private static ApiKey rs2ApiKey(ResultSet rs) throws SQLException {
        String userId = rs.getString("userid");
        String keyName = rs.getString("key_name");

        // Oracle DATE has no timezone; key timestamps are stored in UTC.
        Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        ZonedDateTime created = Optional.ofNullable(rs.getTimestamp("created", utc))
            .map(Timestamp::toInstant)
            .map(i -> i.atZone(ZoneOffset.UTC))
            .orElse(null);
        ZonedDateTime expires = Optional.ofNullable(rs.getTimestamp("expires", utc))
            .map(Timestamp::toInstant)
            .map(i -> i.atZone(ZoneOffset.UTC))
            .orElse(null);
        return new ApiKey(userId,keyName,null,created,expires);
    }

    /**
     * Remove a given API Key.
     * @param p User principal to narrow and limit request
     * @param keyName name of the key to remove
     */
    public void deleteKeyForUser(DataApiPrincipal p, String keyName) {
        dsl.connection(c -> {
            setSessionForAuthCheck(c);
            try (PreparedStatement deleteKey = c.prepareStatement(REMOVE_API_KEY)) {
                deleteKey.setString(1, p.getName());
                deleteKey.setString(2, keyName);
                deleteKey.execute();
            }
        });
    }


    public DataApiPrincipal getDataApiPrincipal(Context ctx) {
        return ctx.attribute(DATA_API_PRINCIPAL);
    }

    /**
     * Used to avoid constant instancing of the AuthDao objects.
     * @param dslContext The jOOQ DSLContext
     */
    public void resetContext(DSLContext dslContext) {
        this.dsl = dslContext;
    }

    /**
     * Returns a principal from user if that user exists. otherwise empty optional
     *
     * Uses the "principle" column directly with the provided value as-is.
     *
     * @param principal provider + subject principal to lookup.
     * @return
     * @throws CwmsAuthException if anything goes wrong with the database query.
     */
    public Optional<DataApiPrincipal> getPrincipalFromPrincipal(String principal) throws CwmsAuthException {
        String user = userForPrincipal(principal);
        if (user != null) {
            Set<RouteRole> roles = this.getRolesForUser(user);
            // In this case "cac_auth" just means the user is an actually user verify by some sort of
            // identify management system. E.g. "not an apikey"
            roles.add(new Role("cac_auth"));
            return Optional.of(new DataApiPrincipal(user, roles));
        } else {
            return Optional.empty();
        }
    }


    public DataApiPrincipal createUser(String username, String principal, String fullname, String email) throws CwmsAuthException {
        try {
            dsl.connection(c -> {
                setSessionForAuthCheck(c);
                try (PreparedStatement createUser = c.prepareStatement(ADD_CWMS_USER);
                     PreparedStatement updateData = c.prepareStatement(UPDATE_INFO)) {
                    createUser.setString(1, username);
                    createUser.setNull(2, Types.VARCHAR);
                    createUser.setNull(3, Types.ARRAY, "CWMS_T_CHAR_32_ARRAY");
                    createUser.setNull(4, Types.VARCHAR);
                    createUser.execute();

                    updateData.setString(1, username);
                    updateData.setString(2,fullname);
                    updateData.setString(3, email);
                    updateData.setString(4, principal);
                    updateData.execute();
                } 
            });
            logger.atInfo().log("Created user {} from principal {}", username, principal);
            Optional<DataApiPrincipal> apiPrincipal = getPrincipalFromPrincipal(principal);
            if (apiPrincipal.isPresent()) {
                return apiPrincipal.get();
            } else {
                throw new CwmsAuthException("User " + username + " was created, however no principal object could be created.");
            }
        } catch (DataAccessException ex) {
            logger.atInfo().withCause(ex).log("Unable to create user {}", username);
            throw new CwmsAuthException("Unable to create user " + username, ex);
        }
    }
}
