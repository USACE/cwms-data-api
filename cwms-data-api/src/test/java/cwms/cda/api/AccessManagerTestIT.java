package cwms.cda.api;

import jakarta.servlet.http.HttpServletResponse;

import fixtures.TestAccounts;
import fixtures.users.UserSpecSource;
import fixtures.users.annotation.AuthType;
import fixtures.users.annotation.AuthType.UserType;
import io.javalin.http.HttpStatus;
import io.restassured.filter.log.LogDetail;
import io.restassured.specification.RequestSpecification;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ArgumentsSource;

import cwms.cda.data.dao.AuthDao;
import cwms.cda.data.dto.auth.ApiKey;
import cwms.cda.data.dto.auth.users.User;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.isOneOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import org.hamcrest.Matcher;

@Tag("integration")
final class AccessManagerTestIT extends DataApiTestIT {

    @ParameterizedTest
    @ArgumentsSource(UserSpecSource.class)
    @AuthType(userTypes = {AuthType.UserType.GUEST_AND_PRIVS})
    void can_getOne_with_user(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) {
        given()
			.log().ifValidationFails(LogDetail.ALL,true)
            .spec(authSpec)
            .contentType("application/json")
            .queryParam("office", "SPK")
            .queryParam("names", "AR*")
            .queryParam("unit", "EN")
        .when()
            .get(  "/locations")
        .then().assertThat()
			.log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(is(HttpServletResponse.SC_OK));
    }

    @ParameterizedTest
    @ArgumentsSource(UserSpecSource.class)
    @AuthType(user = TestAccounts.KeyUser.GUEST)
    void cant_create_without_user(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) throws Exception {
        final String json  = getResourceTemplate("cwms/cda/api/location_create.json.freemarker")
                                .withUser(user)
                                .render();
        assertNotNull(json);

        given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.spec(authSpec)
			.contentType("application/json")
			.queryParam("office", "SPK")
			.body(json)
		.when()
			.post(  "/locations")
		.then()
			.assertThat()
			.log().ifValidationFails(LogDetail.ALL,true)
			.statusCode(is(HttpServletResponse.SC_UNAUTHORIZED));
    }

    @ParameterizedTest
    @ArgumentsSource (UserSpecSource.class)
    @AuthType(userTypes = {UserType.GUEST_AND_PRIVS})
    void test_ts_auth_not_in_dmz_list(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) throws Exception
    {

        final String tsName = "Restricted.Stage.Inst.1Hour.0.AuthTest";
        final String office = user.getOperatingOffice() == null ? "SPK" : user.getOperatingOffice();
        createLocation("Restricted", true, office);
        createTimeseries(office, tsName, false);
        given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.spec(authSpec)
			.contentType("application/json")
			.queryParam("office", office)
            .queryParam("name", tsName)
		.when()
			.get(  "/timeseries")
		.then()
			.assertThat()
			.log().ifValidationFails(LogDetail.ALL,true)
			.statusCode(is(
                user == TestAccounts.KeyUser.GUEST ||
                user == TestAccounts.KeyUser.NONE ||
                user == TestAccounts.KeyUser.SPK_CAC_BUT_NOT_CWMS_USER
                     ? HttpServletResponse.SC_UNAUTHORIZED : HttpServletResponse.SC_OK));
    }

    @ParameterizedTest
    @ArgumentsSource (UserSpecSource.class)
    @AuthType(userTypes = {UserType.GUEST_AND_PRIVS})
    void test_ts_auth_in_dmz_list(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) throws Exception
    {

        final String tsName = "NotRestricted.Stage.Inst.1Hour.0.AuthTest";
        final String office = user.getOperatingOffice() == null ? "SPK" : user.getOperatingOffice();
        createLocation("NotRestricted", true, office);
        createTimeseries(office, tsName, true);
        given()
			.log().ifValidationFails(LogDetail.ALL,true)
			.spec(authSpec)
			.contentType("application/json")
			.queryParam("office", office)
            .queryParam("name", tsName)
		.when()
			.get(  "/timeseries")
		.then()
			.assertThat()
			.log().ifValidationFails(LogDetail.ALL,true)
			.statusCode(is(HttpServletResponse.SC_OK));
    }

    @ParameterizedTest
    @ArgumentsSource(UserSpecSource.class)
    @AuthType(userTypes = { AuthType.UserType.PRIVS })
    void can_create_with_user(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) throws Exception {
        final String json  = getResourceTemplate("cwms/cda/api/location_create.json.freemarker")
                                .withUser(user)
                                .render();
        assertNotNull(json);

        //ensure the location doesn't exist before creation
        try {
            given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType("application/json")
                .queryParam("office", user.getOperatingOffice())
                .spec(authSpec)
            .when()
                .delete(  "/locations/LOC_TEST")
            .then()
                .log().ifValidationFails(LogDetail.ALL,true);
        } catch (Exception ex) {}

        //try to create the location
        given()
			.log().ifValidationFails(LogDetail.ALL,true)
            .contentType("application/json")
            .queryParam("office", user.getOperatingOffice())
            .queryParam("fail-if-exists", "false")
            .spec(authSpec)
            .body(json)
        .when()
            .post(  "/locations/")
        .then()
			.log().ifValidationFails(LogDetail.ALL,true)
            .assertThat()
			.statusCode(is(HttpServletResponse.SC_CREATED));

        //cleanup location after creation
        try {
            given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .contentType("application/json")
                .queryParam("office", user.getOperatingOffice())
                .spec(authSpec)
            .when()
                .delete(  "/locations/LOC_TEST")
            .then()
                .log().ifValidationFails(LogDetail.ALL,true);
        } catch (Exception ex) {}

    }

    @ParameterizedTest
    @ArgumentsSource(UserSpecSource.class)
    @AuthType(userTypes = { AuthType.UserType.NO_PRIVS })
    void cant_create_with_user_without_role(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) throws Exception {
        final String json  = getResourceTemplate("cwms/cda/api/location_create.json.freemarker")
                                .with("user", user).render();

        given()
			.log().ifValidationFails(LogDetail.ALL,true)
            .contentType("application/json")
            .queryParam("office", "SPK")
            .spec(authSpec)
            .body(json)
        .when()
            .post(  "/locations")
        .then()
			.log().ifValidationFails(LogDetail.ALL,true)
            .assertThat()
			.statusCode(is(HttpServletResponse.SC_FORBIDDEN));
    }

    @ParameterizedTest
    @ArgumentsSource(UserSpecSource.class)
    @AuthType(user = TestAccounts.KeyUser.SPK_NORMAL)
    void test_jsession_doesnt_keep_apikey_working(String authType, TestAccounts.KeyUser user, RequestSpecification authSpec) {
        final ApiKey keyIn = new ApiKey(user.getName(), "short-lived");
         ApiKey returnedKey =
            given()
                .log().ifValidationFails(LogDetail.ALL,true)
                .spec(authSpec)
                .contentType("application/json")
                .body(keyIn)
            .when()
                .post("/auth/keys")
            .then()
                .log().ifValidationFails(LogDetail.ALL,true)
                .statusCode(is(HttpStatus.CREATED.getCode()))
                .body("user-id",is(keyIn.getUserId().toUpperCase()))
                .body("key-name",is(keyIn.getKeyName()))
                .body("api-key.size()",is(AuthDao.API_KEY_TOTAL_LENGTH))
                .extract().as(ApiKey.class);
        try {
            checkProfile(returnedKey.getApiKey(), is(HttpStatus.OK.getCode()));
            deleteKey(returnedKey.getKeyName(), authSpec, is(HttpStatus.NO_CONTENT.getCode()));
            checkProfile(returnedKey.getApiKey(), is(HttpStatus.UNAUTHORIZED.getCode()));
        } finally {
            // make sure we delete the key if any of the above didn't work.
            deleteKey(returnedKey.getKeyName(), authSpec, isOneOf(HttpStatus.NOT_FOUND.getCode(), HttpStatus.NO_CONTENT.getCode()));
        }
    }

    private static void deleteKey(String keyName, RequestSpecification authSpec, Matcher<Integer> check) {
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .spec(authSpec)
            .contentType("application/json")
        .when()
            .delete("/auth/keys/{key-name}", keyName)
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(check);
    }

    private static void checkProfile(String key, Matcher<Integer> check) {
        given()
            .log().ifValidationFails(LogDetail.ALL,true)
            .header("Authorization", "apikey " + key)
        .when()
            .get("/user/profile")
        .then()
            .log().ifValidationFails(LogDetail.ALL,true)
            .statusCode(check);
    }
}
