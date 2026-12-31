/*
 *
 * MIT License
 *
 * Copyright (c) 2024 Hydrologic Engineering Center
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 *  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
 * DEALINGS IN THE
 * SOFTWARE.
 */

package cwms.cda.api;

import cwms.cda.api.enums.Nation;
import cwms.cda.data.dao.DeleteRule;
import cwms.cda.data.dao.JooqDao.DeleteMethod;
import cwms.cda.data.dao.LocationsDao;
import cwms.cda.data.dao.LocationsDaoFactory;
import cwms.cda.data.dao.LookupTypeDao;
import cwms.cda.data.dao.project.ProjectDao;
import cwms.cda.data.dao.watersupply.WaterContractDao;
import cwms.cda.data.dto.CwmsId;
import cwms.cda.data.dto.Location;
import cwms.cda.data.dto.LookupType;
import cwms.cda.data.dto.project.Project;
import cwms.cda.data.dto.watersupply.PumpLocation;
import cwms.cda.data.dto.watersupply.PumpType;
import cwms.cda.data.dto.watersupply.WaterSupplyAccounting;
import cwms.cda.data.dto.watersupply.WaterSupplyPump;
import cwms.cda.data.dto.watersupply.WaterUser;
import cwms.cda.data.dto.watersupply.WaterUserContract;
import cwms.cda.formatters.ContentType;
import cwms.cda.formatters.Formats;
import cwms.cda.formatters.json.JsonV1;
import fixtures.CwmsDataApiSetupCallback;
import fixtures.TestAccounts;
import io.restassured.filter.log.LogDetail;
import java.util.HashSet;
import java.util.Set;
import mil.army.usace.hec.test.database.CwmsDatabaseContainer;
import org.apache.commons.codec.binary.Base64;
import org.jooq.DSLContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.apache.commons.io.IOUtils;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import com.google.common.flogger.FluentLogger;

import static cwms.cda.api.Controllers.UNIT;
import static cwms.cda.data.dao.DaoTest.getDslContext;
import static cwms.cda.security.ApiKeyIdentityProvider.AUTH_HEADER;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

@Tag("integration")
class WaterSupplyAccountingControllerIT extends DataApiTestIT {
    private static final FluentLogger LOGGER = FluentLogger.forEnclosingClass();
    private static final String OFFICE_ID = "SPK";
    private static WaterSupplyAccounting waterSupplyAccounting;
    private static final String START_TIME = "start";
    private static final String START_INCLUSIVE = "start-inclusive";
    private static final String END_INCLUSIVE = "end-inclusive";
    private static final String END_TIME = "end";
    private static final String ROW_LIMIT = "row-limit";
    private static final String ASCENDING = "ascending";
    private static final float ONE_CMS_IN_CFS = 35.314667F;
    private static WaterUserContract contract;
    private static LookupType testTransferType;
    private static LookupType testContractType;
    private static Location pump4;
    private static Location pump5;
    private static Location pump6;
    private static final String OFFICE_ID_TEXT = "office-id";
    private static final String MESSAGE = "message";
    private static final String IDENTIFIER = "identifier";
    private static final Set<WaterUserContract> contractsToDelete = new HashSet<>();
    private static final Set<Location> pumpLocations = new HashSet<>();

    static {
        try (InputStream accountStream = WaterSupplyAccounting.class
                .getResourceAsStream("/cwms/cda/api/pump_accounting.json");
                InputStream contractStream = WaterUserContract.class
                        .getResourceAsStream("/cwms/cda/api/waterusercontract.json")) {
            assert accountStream != null;
            assert contractStream != null;
            String contractJson = IOUtils.toString(contractStream, StandardCharsets.UTF_8);
            contract = Formats.parseContent(new ContentType(Formats.JSONV1), contractJson, WaterUserContract.class);
            String accountingJson = IOUtils.toString(accountStream, StandardCharsets.UTF_8);
            waterSupplyAccounting = Formats.parseContent(new ContentType(Formats.JSONV1),
                    accountingJson, WaterSupplyAccounting.class);
            testTransferType = new LookupType.Builder()
                    .withOfficeId(OFFICE_ID)
                    .withActive(true)
                    .withDisplayValue(waterSupplyAccounting.getPumpAccounting()
                            .get(Instant.parse("2022-11-20T21:17:28Z")).get(0).getTransferTypeDisplay())
                    .withTooltip("Test tooltip")
                    .build();
            testContractType = contract.getContractType();
            Location pump1 = buildTestLocation(waterSupplyAccounting.getPumpLocations().getPumpIn().getName(),
                    "PUMP");
            Location pump2 = buildTestLocation(waterSupplyAccounting.getPumpLocations().getPumpOut().getName(),
                    "PUMP");
            Location pump3 = buildTestLocation(waterSupplyAccounting.getPumpLocations().getPumpBelow().getName(),
                    "PUMP");
            pump4 = buildTestLocation("Lower Pump 3", "PUMP");
            pump5 = buildTestLocation("Inlet Pump 4", "PUMP");
            pump6 = buildTestLocation("Outlet Pump 5", "PUMP");
            pumpLocations.add(pump1);
            pumpLocations.add(pump2);
            pumpLocations.add(pump3);
            pumpLocations.add(pump4);
            pumpLocations.add(pump5);
            pumpLocations.add(pump6);
        } catch (Exception e) {
            LOGGER.atConfig().log("Unable to delete location: %s", e.getMessage());
        }
    }

    @BeforeAll
    static void setup() throws Exception {
        // create water contract parent location
        // create water user
        // create water user contract

        Location contractLocation = buildTestLocation(contract.getContractId().getName(), "SITE");
        Location parentLocation = buildTestLocation(contract.getWaterUser().getProjectId().getName(), "PROJECT");

        Project project = new Project.Builder().withLocation(parentLocation)
                .withFederalCost(BigDecimal.valueOf(123456789))
                .withAuthorizingLaw("NEW LAW").withCostUnit("$")
                .withProjectOwner(contract.getWaterUser().getEntityName())
                .build();

        WaterUser waterUser = contract.getWaterUser();
        createLocation(parentLocation.getName(), true, OFFICE_ID);
        createLocation(contractLocation.getName(), true, OFFICE_ID);
        CwmsDatabaseContainer<?> databaseLink = CwmsDataApiSetupCallback.getDatabaseLink();
        databaseLink.connection(c -> {
            DSLContext ctx = getDslContext(c, OFFICE_ID);
            LocationsDao locationsDao = LocationsDaoFactory.getLocationsDao(ctx);
            ProjectDao projectDao = new ProjectDao(ctx);
            LookupTypeDao lookupTypeDao = new LookupTypeDao(ctx);
            WaterContractDao waterContractDao = new WaterContractDao(ctx);
            try {
                lookupTypeDao.storeLookupType("AT_PHYSICAL_TRANSFER_TYPE","PHYS_TRANS_TYPE",
                        testTransferType);
            } catch (Exception e) {
                LOGGER.atConfig().log("Unable to store lookup type: %s", e.getMessage());
            }
            try {
                lookupTypeDao.storeLookupType("AT_WS_CONTRACT_TYPE","WS_CONTRACT_TYPE",
                        testContractType);
            } catch (Exception e) {
                LOGGER.atConfig().log("Unable to store lookup type: %s", e.getMessage());
            }
            try {
                projectDao.store(project, false);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            try {
                waterContractDao.storeWaterUser(waterUser, false);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            for (Location pump : pumpLocations) {
                try {
                    locationsDao.storeLocation(pump, false);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
            try {
                waterContractDao.storeWaterContract(contract, false, true);
                contractsToDelete.add(contract);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, CwmsDataApiSetupCallback.getWebUser());
    }

    @AfterAll
    static void cleanup() {
        // delete water user contract
        // delete water user
        // delete water contract parent location

        Location contractLocation = buildTestLocation(contract.getContractId().getName(), "SITE");
        Location parentLocation = buildTestLocation(contract.getWaterUser().getProjectId().getName(), "PROJECT");

        try
        {
            CwmsDatabaseContainer<?> databaseLink = CwmsDataApiSetupCallback.getDatabaseLink();
            databaseLink.connection(c ->
            {
                DSLContext ctx = getDslContext(c, OFFICE_ID);
                LocationsDao locationsDao = LocationsDaoFactory.getLocationsDao(ctx);
                LookupTypeDao lookupTypeDao = new LookupTypeDao(ctx);
                ProjectDao projectDao = new ProjectDao(ctx);
                WaterContractDao waterContractDao = new WaterContractDao(ctx);
                for (WaterUserContract userContract : contractsToDelete) {
                    try
                    {
                        waterContractDao.deleteWaterContract(userContract, DeleteMethod.DELETE_ALL);
                    } catch (Exception e) {
                        LOGGER.atConfig().log("Unable to delete water contract: %s", e.getMessage());
                    }
                }
                try
                {
                    lookupTypeDao.deleteLookupType("AT_PHYSICAL_TRANSFER_TYPE", "PHYS_TRANS_TYPE",
                            OFFICE_ID, testTransferType.getDisplayValue());
                } catch (Exception e) {
                    LOGGER.atConfig().log("Unable to delete lookup type: %s", e.getMessage());
                }
                try {
                    lookupTypeDao.deleteLookupType("AT_WS_CONTRACT_TYPE", "WS_CONTRACT_TYPE",
                            OFFICE_ID, testContractType.getDisplayValue());
                } catch (Exception e) {
                    LOGGER.atConfig().log("Unable to delete contract lookup type: %s", e.getMessage());
                }
                try
                {
                    projectDao.delete(contract.getOfficeId(), contract.getWaterUser().getProjectId().getName(),
                            DeleteRule.DELETE_ALL);
                } catch (Exception e) {
                    LOGGER.atConfig().log("Unable to delete project: %s", e.getMessage());
                }
                for (Location pump : pumpLocations) {
                    try
                    {
                        locationsDao.deleteLocation(pump.getName(), pump.getOfficeId(), true);
                    } catch (Exception e) {
                        LOGGER.atConfig().log("Unable to delete location: %s", e.getMessage());
                    }
                }
                try
                {
                    locationsDao.deleteLocation(contractLocation.getName(), contractLocation.getOfficeId(), true);
                } catch (Exception e) {
                    LOGGER.atConfig().log("Unable to delete location: %s", e.getMessage());
                }
                try
                {
                locationsDao.deleteLocation(parentLocation.getName(), parentLocation.getOfficeId(), true);
                } catch (Exception e) {
                    LOGGER.atConfig().log("Unable to delete location: %s", e.getMessage());
                }
            }, CwmsDataApiSetupCallback.getWebUser());
        } catch (Exception e) {
            LOGGER.atConfig().log("Unable to delete object: %s", e.getMessage());
        }
    }

    @Test
    void getAccountingWithoutCredentialsReturnsUnauthorized() {
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .accept(Formats.JSONV1)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2005-04-06T00:00:00Z")
        .when()
            .get("/projects/{office}/{project}/water-user/{user}/contracts/{contract}/accounting",
                OFFICE_ID, contract.getWaterUser().getProjectId().getName(),
                contract.getWaterUser().getEntityName(), contract.getContractId().getName())
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
            .statusCode(is(HttpServletResponse.SC_UNAUTHORIZED));
    }

    @Test
    void testCreateRetrieveDeleteWaterAccountingBase64() throws Exception {
        // Test Structure
        // 1) Create water contract with / in name
        // 2) Store pump accounting
        // 3) Retrieve pump accounting
        // 4) Assert pump accounting is same as created

        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String slashContractId = "Sac River/Pumps";

        WaterSupplyPump pumpBelow = new WaterSupplyPump.Builder()
            .withPumpLocation(pump4)
            .withPumpType(PumpType.BELOW)
            .build();
        WaterSupplyPump pumpIn = new WaterSupplyPump.Builder()
            .withPumpLocation(pump5)
            .withPumpType(PumpType.IN)
            .build();
        WaterSupplyPump pumpOut = new WaterSupplyPump.Builder()
            .withPumpLocation(pump6)
            .withPumpType(PumpType.OUT)
            .build();

        WaterUserContract slashContract = new WaterUserContract.Builder()
            .withContractId(CwmsId.buildCwmsId(OFFICE_ID, slashContractId))
            .withContractEffectiveDate(contract.getContractEffectiveDate())
            .withContractExpirationDate(contract.getContractExpirationDate())
            .withContractType(contract.getContractType())
            .withContractedStorage(contract.getContractedStorage())
            .withFutureUseAllocation(contract.getFutureUseAllocation())
            .withFutureUsePercentActivated(contract.getFutureUsePercentActivated())
            .withInitialUseAllocation(contract.getInitialUseAllocation())
            .withPumpOutBelowLocation(pumpBelow)
            .withPumpInLocation(pumpIn)
            .withPumpOutLocation(pumpOut)
            .withOfficeId(OFFICE_ID)
            .withStorageUnitsId(contract.getStorageUnitsId())
            .withWaterUser(contract.getWaterUser())
            .withTotalAllocPercentActivated(contract.getTotalAllocPercentActivated())
            .build();

        String encodedContractId = Base64.encodeBase64URLSafeString(slashContractId.getBytes(StandardCharsets.UTF_8));

        WaterUserContract badContract = new WaterUserContract.Builder()
            .withContractId(CwmsId.buildCwmsId(OFFICE_ID, encodedContractId))
            .withContractEffectiveDate(contract.getContractEffectiveDate())
            .withContractExpirationDate(contract.getContractExpirationDate())
            .withContractType(contract.getContractType())
            .withContractedStorage(contract.getContractedStorage())
            .withFutureUseAllocation(contract.getFutureUseAllocation())
            .withFutureUsePercentActivated(contract.getFutureUsePercentActivated())
            .withInitialUseAllocation(contract.getInitialUseAllocation())
            .withPumpOutBelowLocation(pumpBelow)
            .withPumpInLocation(pumpIn)
            .withPumpOutLocation(pumpOut)
            .withOfficeId(OFFICE_ID)
            .withStorageUnitsId(contract.getStorageUnitsId())
            .withWaterUser(contract.getWaterUser())
            .withTotalAllocPercentActivated(contract.getTotalAllocPercentActivated())
            .build();
        String contractJson = JsonV1.buildObjectMapper().writeValueAsString(slashContract);

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(contractJson)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName()
                + "/water-user/" + contract.getWaterUser().getEntityName() + "/contracts")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(OFFICE_ID))
            .body(MESSAGE, equalTo("Water Contract Created Successfully"))
            .body(IDENTIFIER, equalTo(contract.getWaterUser().getEntityName()));

        contractsToDelete.add(slashContract);

        WaterSupplyAccounting slashAccounting = new WaterSupplyAccounting.Builder()
            .withPumpAccounting(waterSupplyAccounting.getPumpAccounting())
            .withContractName(slashContractId)
            .withPumpLocations(new PumpLocation.Builder()
                .withPumpBelow(CwmsId.buildCwmsId(OFFICE_ID, pump4.getName()))
                .withPumpIn(CwmsId.buildCwmsId(OFFICE_ID, pump5.getName()))
                .withPumpOut(CwmsId.buildCwmsId(OFFICE_ID, pump6.getName()))
                .build())
            .withWaterUser(waterSupplyAccounting.getWaterUser())
            .build();

        String json = JsonV1.buildObjectMapper().writeValueAsString(slashAccounting);

        // create pump accounting using JSONV1, expect failure
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + slashContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND))
        ;

        // create pump accounting using JSONV1, with encoded contract ID, expect pass
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + encodedContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
        ;
        contractsToDelete.add(badContract);

        // create pump accounting with JSONV2
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .accept(Formats.JSONV2)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + encodedContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(OFFICE_ID))
            .body(MESSAGE, equalTo("The pump accounting entry was created."))
            .body(IDENTIFIER, equalTo(slashContractId))
        ;

        // retrieve pump accounting using JSONV1, expect failure
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(Formats.JSONV1)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + encodedContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        // retrieve pump accounting using JSONV1, unencoded, expect failure
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(Formats.JSONV1)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + slashContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        // retrieve pump accounting using JSONV2, unencoded, expect failure
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(Formats.JSONV2)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + slashContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_NOT_FOUND));

        // retrieve pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(Formats.JSONV2)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + encodedContractId + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("[0].contract-name", equalTo(slashAccounting.getContractName()))
            .body("[0].water-user.entity-name", equalTo(waterSupplyAccounting.getWaterUser().getEntityName()))
            .body("[0].water-user.project-id.name", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getName()))
            .body("[0].water-user.project-id.office-id", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getOfficeId()))
            .body("[0].water-user.water-right", equalTo(waterSupplyAccounting.getWaterUser().getWaterRight()))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].pump-type[2]", equalTo(String.format("%s", PumpType.IN)))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].transfer-type-display[2]", equalTo(testTransferType.getDisplayValue()))
            .body("[0].pump-locations.pump-in.name", equalTo(slashAccounting.getPumpLocations().getPumpIn().getName()))
            .body("[0].pump-locations.pump-below.name", equalTo(slashAccounting.getPumpLocations().getPumpBelow().getName()))
            .body("[0].pump-locations.pump-out.name", equalTo(slashAccounting.getPumpLocations().getPumpOut().getName()))
        ;
    }


    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV1, Formats.DEFAULT})
    void testCreateRetrieveWaterAccounting(String format) throws Exception {
        // Test Structure
        // 1) Create pump accounting
        // 2) Store pump accounting
        // 3) Retrieve pump accounting
        // 4) Assert pump accounting is same as created

        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(waterSupplyAccounting);

        // create pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(OFFICE_ID))
            .body(MESSAGE, equalTo("The pump accounting entry was created."))
            .body(IDENTIFIER, equalTo(contract.getContractId().getName()))
        ;

        // retrieve pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(format)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                + contract.getWaterUser().getEntityName() + "/contracts/"
                + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("[0].contract-name", equalTo(waterSupplyAccounting.getContractName()))
            .body("[0].water-user.entity-name", equalTo(waterSupplyAccounting.getWaterUser().getEntityName()))
            .body("[0].water-user.project-id.name", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getName()))
            .body("[0].water-user.project-id.office-id", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getOfficeId()))
            .body("[0].water-user.water-right", equalTo(waterSupplyAccounting.getWaterUser().getWaterRight()))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].pump-type[2]", equalTo(String.format("%s", PumpType.IN)))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].transfer-type-display[2]", equalTo(testTransferType.getDisplayValue()))
            .body("[0].pump-locations.pump-in.name", equalTo(waterSupplyAccounting.getPumpLocations().getPumpIn().getName()))
        ;
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV1, Formats.DEFAULT})
    void testRetrieveNotFoundOutsideTimeWindow(String format) throws Exception {

        // Test Structure
        // 1) Store accounting
        // 2) Retrieve accounting outside time window
        // 3) Assert not found

        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(waterSupplyAccounting);

        // create pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                    + contract.getWaterUser().getEntityName() + "/contracts/"
                    + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
            .body(OFFICE_ID_TEXT, equalTo(OFFICE_ID))
            .body(MESSAGE, equalTo("The pump accounting entry was created."))
            .body(IDENTIFIER, equalTo(contract.getContractId().getName()))
        ;

        // retrieve pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(format)
            .queryParam(START_TIME, "2055-04-05T00:00:00Z")
            .queryParam(END_TIME, "2085-04-06T00:00:00Z")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                    + contract.getWaterUser().getEntityName() + "/contracts/"
                    + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body(is("[]"))
        ;
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV1, Formats.DEFAULT})
    void testStoreRetrieveWithUnits(String format) throws Exception {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(waterSupplyAccounting);

        // create pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                    + contract.getWaterUser().getEntityName() + "/contracts/"
                    + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
        ;

        // retrieve pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .accept(format)
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
            .queryParam(UNIT, "cfs")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                    + contract.getWaterUser().getEntityName() + "/contracts/"
                    + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK))
            .body("[0].contract-name", equalTo(waterSupplyAccounting.getContractName()))
            .body("[0].water-user.entity-name", equalTo(waterSupplyAccounting.getWaterUser().getEntityName()))
            .body("[0].water-user.project-id.name", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getName()))
            .body("[0].water-user.project-id.office-id", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getOfficeId()))
            .body("[0].water-user.water-right", equalTo(waterSupplyAccounting.getWaterUser().getWaterRight()))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].pump-type[2]", equalTo(String.format("%s", PumpType.IN)))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].flow[2]", equalTo(ONE_CMS_IN_CFS))
            .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].transfer-type-display[2]", equalTo(testTransferType.getDisplayValue()))
            .body("[0].pump-locations.pump-in.name", equalTo(waterSupplyAccounting.getPumpLocations().getPumpIn().getName()))
        ;
    }

    @ParameterizedTest
    @ValueSource(strings = {Formats.JSONV1, Formats.DEFAULT})
    void testStoreAsCfsThenRetrieveWithUnits(String format) throws Exception {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(waterSupplyAccounting);

        json = json.replace("cms", "cfs");
        // create pump accounting
        given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .contentType(Formats.JSONV1)
                .body(json)
                .header(AUTH_HEADER, user.toHeaderValue())
                .when()
                .redirects().follow(true)
                .redirects().max(3)
                .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                        + contract.getWaterUser().getEntityName() + "/contracts/"
                        + contract.getContractId().getName() + "/accounting")
                .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_CREATED))
        ;

        // retrieve pump accounting
        given()
                .log().ifValidationFails(LogDetail.ALL, true)
                .contentType(Formats.JSONV1)
                .header(AUTH_HEADER, user.toHeaderValue())
                .accept(format)
                .queryParam(START_TIME, "2005-04-05T00:00:00Z")
                .queryParam(END_TIME, "2335-04-06T00:00:00Z")
                .queryParam(START_INCLUSIVE, "true")
                .queryParam(END_INCLUSIVE, "true")
                .queryParam(ASCENDING, "true")
                .queryParam(ROW_LIMIT, 100)
                .queryParam(UNIT, "cfs")
                .when()
                .redirects().follow(true)
                .redirects().max(3)
                .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                        + contract.getWaterUser().getEntityName() + "/contracts/"
                        + contract.getContractId().getName() + "/accounting")
                .then()
                .log().ifValidationFails(LogDetail.ALL, true)
                .assertThat()
                .statusCode(is(HttpServletResponse.SC_OK))
                .body("[0].contract-name", equalTo(waterSupplyAccounting.getContractName()))
                .body("[0].water-user.entity-name", equalTo(waterSupplyAccounting.getWaterUser().getEntityName()))
                .body("[0].water-user.project-id.name", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getName()))
                .body("[0].water-user.project-id.office-id", equalTo(waterSupplyAccounting.getWaterUser().getProjectId().getOfficeId()))
                .body("[0].water-user.water-right", equalTo(waterSupplyAccounting.getWaterUser().getWaterRight()))
                .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].pump-type[2]", equalTo(String.format("%s", PumpType.IN)))
                .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].flow[2].toDouble()", closeTo(1.0, 0.0001))
                .body("[0].pump-accounting[\"2022-11-20T21:17:28Z\"].transfer-type-display[2]", equalTo(testTransferType.getDisplayValue()))
                .body("[0].pump-locations.pump-in.name", equalTo(waterSupplyAccounting.getPumpLocations().getPumpIn().getName()))
        ;
    }

    @Test
    void testStoreNonExistentTransferType() throws Exception {
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(waterSupplyAccounting);

        json = json.replace("Temporary Inlet", "NonExistentTransferType");
        // create pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                    + contract.getWaterUser().getEntityName() + "/contracts/"
                    + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST))
        ;

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 100)
            .queryParam(UNIT, "cfs")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                         + contract.getWaterUser().getEntityName() + "/contracts/"
                         + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_OK));
    }

    @Test
    void testGet0RowLimit() throws Exception {
        // 1 Store data
        // 2 Retrieve accounting with 0 row limit
        // 3 Verify failure from row limit
        TestAccounts.KeyUser user = TestAccounts.KeyUser.SPK_NORMAL;
        String json = JsonV1.buildObjectMapper().writeValueAsString(waterSupplyAccounting);

        // create pump accounting
        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .body(json)
            .header(AUTH_HEADER, user.toHeaderValue())
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .post("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                          + contract.getWaterUser().getEntityName() + "/contracts/"
                          + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_CREATED))
        ;

        given()
            .log().ifValidationFails(LogDetail.ALL, true)
            .contentType(Formats.JSONV1)
            .header(AUTH_HEADER, user.toHeaderValue())
            .queryParam(START_TIME, "2005-04-05T00:00:00Z")
            .queryParam(END_TIME, "2335-04-06T00:00:00Z")
            .queryParam(START_INCLUSIVE, "true")
            .queryParam(END_INCLUSIVE, "true")
            .queryParam(ASCENDING, "true")
            .queryParam(ROW_LIMIT, 0)
            .queryParam(UNIT, "cfs")
        .when()
            .redirects().follow(true)
            .redirects().max(3)
            .get("/projects/" + OFFICE_ID + "/" + contract.getWaterUser().getProjectId().getName() + "/water-user/"
                         + contract.getWaterUser().getEntityName() + "/contracts/"
                         + contract.getContractId().getName() + "/accounting")
        .then()
            .log().ifValidationFails(LogDetail.ALL, true)
        .assertThat()
            .statusCode(is(HttpServletResponse.SC_BAD_REQUEST));
    }

    private static Location buildTestLocation(String name, String locationKind) {
        return new Location.Builder(OFFICE_ID, name).withLocationKind(locationKind)
                .withTimeZoneName(ZoneId.of("UTC"))
                .withHorizontalDatum("NAD84").withLongitude(-121.73).withLatitude(38.56).withVerticalDatum("WGS84")
                .withLongName("TEST CONTRACT LOCATION").withActive(true).withMapLabel("LABEL").withNation(Nation.US)
                .withElevation(456.7).withElevationUnits("m").withPublishedLongitude(-121.73).withPublishedLatitude(38.56)
                .withLocationType(locationKind).withDescription("TEST PROJECT").build();
    }
}
