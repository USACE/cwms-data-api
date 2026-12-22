/*
 * MIT License
 *
 * Copyright (c) 2026 Hydrologic Engineering Center
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to do so, subject to the
 * following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package cwms.cda.data.dao;

import static org.jooq.impl.DSL.selectOne;

import cwms.cda.api.errors.AlreadyExists;
import cwms.cda.api.errors.NotFoundException;
import cwms.cda.data.dto.VerticalDatumInfo;
import cwms.cda.data.dto.VerticalDatumInfoList;
import cwms.cda.formatters.xml.XMLv1;
import java.sql.Clob;
import java.util.ArrayList;
import java.util.List;
import org.jooq.DSLContext;
import org.jooq.Record;
import org.jooq.Record1;
import org.jooq.impl.DSL;
import usace.cwms.db.jooq.codegen.packages.CWMS_LOC_PACKAGE;
import usace.cwms.db.jooq.codegen.tables.AV_VERT_DATUM_OFFSET;
import usace.cwms.db.jooq.codegen_latest.udt.records.CLOB_TAB_T;

/**
 * DAO responsible for CRUD operations on Vertical Datum Info for a Location.
 */
public final class VerticalDatumDao extends JooqDao<VerticalDatumInfo> {

    /**
     * Creates a DAO for location vertical datum information.
     *
     * @param dsl the jOOQ context used to obtain database connections
     */
    public VerticalDatumDao(DSLContext dsl) {
        super(dsl);
    }

    /**
     * Retrieves vertical datum information for a location in the requested unit.
     *
     * @param officeId the office that owns the location
     * @param locationId the location identifier
     * @param unit the requested unit for the elevation and offsets
     * @return the location's vertical datum information, or {@code null} if CWMS returns an empty response
     * @throws NotFoundException if the location has no stored vertical datum offsets
     */
    public VerticalDatumInfo retrieveVerticalDatumInfo(String officeId, String locationId, String unit) {
        return connectionResult(dsl, conn -> {
            DSLContext ctx = getDslContext(conn, officeId);
            //using jooq to check if exists, because the package get was adding to view if it didn't exist
            verifyVerticalDatumInfoExists(ctx, officeId, locationId);
            String xml = CWMS_LOC_PACKAGE.call_GET_VERTICAL_DATUM_INFO_F__2(ctx.configuration(), locationId, unit, officeId);
            return TimeSeriesDaoImpl.parseVerticalDatumInfo(xml);
        });
    }

    public VerticalDatumInfoList retrieveVerticalDatumInfoList(String officeId, String locMask, String units) {
        List<VerticalDatumInfo> resultList = new ArrayList<>();
        connection(dsl, conn -> {
            DSLContext ctx = getDslContext(conn, officeId);
            String mask = locMask == null ? "%" : locMask;
            CLOB_TAB_T datumInfo = usace.cwms.db.jooq.codegen_latest.packages.CWMS_LOC_PACKAGE
                .call_GET_VERTICAL_DATUM_INFO_LIST(ctx.configuration(), officeId, mask, units);
            for (Object info : datumInfo) {
                if (info != null) {
                    Clob clob = (Clob) info;
                    VerticalDatumInfo vdi = new XMLv1().parseContent(clob.getAsciiStream(), VerticalDatumInfo.class);
                    resultList.add(vdi);
                }
            }
        });
        return new VerticalDatumInfoList(resultList);
    }

    /**
     * Stores vertical datum information for a location without stored offsets.
     *
     * @param officeId the office that owns the location
     * @param locationId the location identifier
     * @param vdi the vertical datum information to store
     * @throws AlreadyExists if the location already has stored vertical datum offsets
     */
    public void createVerticalDatumInfo(String officeId, String locationId, VerticalDatumInfo vdi) {
        connection(dsl, conn -> {
            DSLContext ctx = getDslContext(conn, officeId);
            verifyVerticalDatumInfoDoesNotExist(ctx, officeId, locationId);
            store(ctx, officeId, locationId, vdi);
        });
    }

    /**
     * Updates the stored vertical datum information for a location.
     *
     * @param officeId the office that owns the location
     * @param locationId the location identifier
     * @param vdi the updated vertical datum information
     * @throws NotFoundException if the location has no stored vertical datum offsets
     */
    public void updateVerticalDatumInfo(String officeId, String locationId, VerticalDatumInfo vdi) {
        connection(dsl, conn -> {
            DSLContext ctx = getDslContext(conn, officeId);
            verifyVerticalDatumInfoExists(ctx, officeId, locationId);
            store(ctx, officeId, locationId, vdi);
        });
    }

    private void store(DSLContext ctx, String officeId, String locationId, VerticalDatumInfo vdi) {
        //we pass in the location and office, and including them in the xml causes store issues in the db so, removing since they aren't necessary
        VerticalDatumInfo vdiWithoutLocAndOffice = new VerticalDatumInfo.Builder().from(vdi)
                .withOffice(null)
                .withLocation(null)
                .build();
        String xml = new XMLv1().format(vdiWithoutLocAndOffice);
        CWMS_LOC_PACKAGE.call_SET_VERTICAL_DATUM_INFO__3(ctx.configuration(), locationId, xml, formatBool(false), officeId);
    }

    /**
     * Removes a location's vertical datum offsets and local datum name.
     *
     * @param officeId the office that owns the location
     * @param locationId the location identifier
     * @throws NotFoundException if the location has no stored vertical datum offsets
     */
    public void deleteVerticalDatumInfo(String officeId, String locationId) {
        connection(dsl, conn -> {
            DSLContext ctx = getDslContext(conn, officeId);
            verifyVerticalDatumInfoExists(ctx, officeId, locationId);
            VerticalDatumInfo emptyVdi = new VerticalDatumInfo.Builder()
                    .withLocation(locationId)
                    .withOffice(officeId)
                    .withUnit("m")
                    .build();
            String emptyXml = new XMLv1().format(emptyVdi);
            CWMS_LOC_PACKAGE.call_SET_VERTICAL_DATUM_INFO(ctx.configuration(), emptyXml, formatBool(false));
            CWMS_LOC_PACKAGE.call_DELETE_LOCAL_VERT_DATUM_NAME__2(ctx.configuration(), locationId, officeId);
        });
    }

    /**
     * Returns true if the database supports the GET_VERTICAL_DATUM_INFO_LIST stored procedure.
     * @return boolean
     */
    public boolean supportsGetAll() {
        boolean supported = false;
        Record result = dsl.select(DSL.count())
            .from(DSL.table("ALL_PROCEDURES"))
            .where(DSL.field("OBJECT_NAME").eq("CWMS_LOC")
                .and(DSL.field("PROCEDURE_NAME").eq("GET_VERTICAL_DATUM_INFO_LIST")))
            .fetchOne();
        if (result != null) {
            Integer count = result.getValue(0, Integer.class);
            supported = count != null && count > 0;
        }
        return supported;
    }

    private void verifyVerticalDatumInfoExists(DSLContext ctx, String officeId, String locationId) {
        AV_VERT_DATUM_OFFSET offsets = AV_VERT_DATUM_OFFSET.AV_VERT_DATUM_OFFSET;
        boolean exists = ctx.fetchExists(selectOne()
                .from(offsets)
                .where(offsets.LOCATION_ID.eq(locationId))
                .and(offsets.OFFICE_ID.eq(officeId)));
        if (!exists) {
            throw new NotFoundException("No vertical datum info found for location " + locationId + " in office " + officeId);
        }
    }

    private void verifyVerticalDatumInfoDoesNotExist(DSLContext ctx, String officeId, String locationId) {
        try {
            verifyVerticalDatumInfoExists(ctx, officeId, locationId);
        } catch (NotFoundException e) {
            return;
        }
        throw new AlreadyExists("Vertical datum info already exists for location " + locationId + " in office " + officeId, null);
    }
}
