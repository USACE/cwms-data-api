/*
 * MIT License
 *
 * Copyright (c) 2024 Hydrologic Engineering Center
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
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
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package cwms.cda.data.dao.location.kind;

import static cwms.cda.data.dao.JooqDao.buildDouble;
import static cwms.cda.data.dao.JooqDao.formatBool;
import static cwms.cda.data.dao.JooqDao.parseBool;
import static cwms.cda.data.dao.JooqDao.toBigDecimal;

import cwms.cda.api.enums.Nation;
import cwms.cda.data.dto.CwmsId;
import cwms.cda.data.dto.Location;
import cwms.cda.data.dto.LookupType;
import cwms.cda.helpers.ZoneIdHelper;
import java.util.Optional;
import usace.cwms.db.jooq.codegen.udt.records.LOCATION_OBJ_T;
import usace.cwms.db.jooq.codegen.udt.records.LOCATION_REF_T;
import usace.cwms.db.jooq.codegen.udt.records.LOOKUP_TYPE_OBJ_T;

public final class LocationUtil {

    private LocationUtil() {
        throw new AssertionError("Utility class");
    }

    public static CwmsId getLocationIdentifier(LOCATION_REF_T ref) {
        CwmsId retval = null;
        if(ref != null) {
            String locationId = ref.getBASE_LOCATION_ID();
            String sub = ref.getSUB_LOCATION_ID();
            if (sub != null && !sub.isEmpty()) {
                locationId += "-" + sub;
            }
            retval = new CwmsId.Builder()
                    .withName(locationId)
                    .withOfficeId(ref.getOFFICE_ID())
                    .build();
        }
        return retval;
    }

    public static LOCATION_REF_T getLocationRef(CwmsId cwmsId) {
        if (cwmsId == null) {
            return null;
        }
        return getLocationRef(cwmsId.getName(), cwmsId.getOfficeId());
    }

    public static String getLocationId(LOCATION_REF_T ref) {
        String locationId = null;
        if(ref != null) {
            locationId = ref.getBASE_LOCATION_ID();
            String sub = ref.getSUB_LOCATION_ID();
            if (sub != null && !sub.isEmpty()) {
                locationId += "-" + sub;
            }
        }
        return locationId;
    }

    public static usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_REF_T getLocationRefV2(String locationId, String officeId) {
        usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_REF_T retval = null;
        if (locationId != null && !locationId.isEmpty()) {
            retval = new usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_REF_T();
            String[] split = locationId.split("-", 2);
            retval.setBASE_LOCATION_ID(split[0]);
            if (split.length > 1) {
                retval.setSUB_LOCATION_ID(split[1]);
            }
            retval.setOFFICE_ID(officeId);
        }
        return retval;
    }

    public static String getLocationId(usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_REF_T ref) {
        String locationId = null;
        if(ref != null) {
            locationId = ref.getBASE_LOCATION_ID();
            String sub = ref.getSUB_LOCATION_ID();
            if (sub != null && !sub.isEmpty()) {
                locationId += "-" + sub;
            }
        }
        return locationId;
    }

    public static LOCATION_REF_T getLocationRef(String locationId, String officeId) {
        LOCATION_REF_T retval = null;
        if (locationId != null && !locationId.isEmpty()) {
            retval = new LOCATION_REF_T();
            String[] split = locationId.split("-", 2);
            retval.setBASE_LOCATION_ID(split[0]);
            if (split.length > 1) {
                retval.setSUB_LOCATION_ID(split[1]);
            }
            retval.setOFFICE_ID(officeId);
        }
        return retval;
    }

    public static LookupType getLookupType(LOOKUP_TYPE_OBJ_T lookupType) {
        LookupType retval = null;
        if(lookupType != null) {
            retval = new LookupType.Builder()
                    .withOfficeId(lookupType.getOFFICE_ID())
                    .withActive(parseBool(lookupType.getACTIVE()))
                    .withDisplayValue(lookupType.getDISPLAY_VALUE())
                    .withTooltip(lookupType.getTOOLTIP())
                    .build();
        }
        return retval;
    }

    public static LOOKUP_TYPE_OBJ_T getLookupType(LookupType lookupType) {
        LOOKUP_TYPE_OBJ_T retval = null;
        if(lookupType != null) {
            retval = new LOOKUP_TYPE_OBJ_T();
            retval.setOFFICE_ID(lookupType.getOfficeId());
            retval.setACTIVE(formatBool(lookupType.getActive()));
            retval.setDISPLAY_VALUE(lookupType.getDisplayValue());
            retval.setTOOLTIP(lookupType.getTooltip());
        }
        return retval;
    }

    public static Location getLocation(LOCATION_OBJ_T location) {
        Location retval = null;
        if (location != null) {
            retval = new Location.Builder(getLocationId(location.getLOCATION_REF()),
                location.getLOCATION_KIND_ID(),
                ZoneIdHelper.parseZoneIdWithAliases(location.getTIME_ZONE_NAME()),
                buildDouble(location.getLATITUDE()),
                buildDouble(location.getLONGITUDE()),
                location.getHORIZONTAL_DATUM(),
                location.getLOCATION_REF().getOFFICE_ID())
                .withActive(parseBool(location.getACTIVE_FLAG()))
                .withDescription(location.getDESCRIPTION())
                .withElevation(buildDouble(location.getELEVATION()))
                .withElevationUnits(location.getELEV_UNIT_ID())
                .withCountyName(location.getCOUNTY_NAME())
                .withBoundingOfficeId(location.getBOUNDING_OFFICE_ID())
                .withNation(Nation.nationForName(location.getNATION_ID()))
                .withMapLabel(location.getMAP_LABEL())
                .withPublicName(location.getPUBLIC_NAME())
                .withPublishedLatitude(buildDouble(location.getPUBLISHED_LATITUDE()))
                .withPublishedLongitude(buildDouble(location.getPUBLISHED_LONGITUDE()))
                .withVerticalDatum(location.getVERTICAL_DATUM())
                .withLongName(location.getLONG_NAME())
                .withStateInitial(location.getSTATE_INITIAL())
                .withLocationType(location.getLOCATION_TYPE())
                .withNearestCity(location.getNEAREST_CITY())
                .build();
        }
        return retval;
    }

    public static LOCATION_OBJ_T getLocation(Location location) {
        LOCATION_OBJ_T retval = null;
        if(location != null) {
            retval = new LOCATION_OBJ_T();
            retval.setLOCATION_REF(getLocationRef(location.getName(), location.getOfficeId()));
            retval.setLOCATION_KIND_ID(location.getLocationKind());
            retval.setTIME_ZONE_NAME(location.getTimezoneName());
            retval.setLATITUDE(toBigDecimal(location.getLatitude()));
            retval.setLONGITUDE(toBigDecimal(location.getLongitude()));
            retval.setHORIZONTAL_DATUM(location.getHorizontalDatum());
            retval.setACTIVE_FLAG(formatBool(location.getActive()));
            retval.setDESCRIPTION(location.getDescription());
            retval.setELEVATION(toBigDecimal(location.getElevation()));
            retval.setELEV_UNIT_ID(location.getElevationUnits());
            retval.setCOUNTY_NAME(location.getCountyName());
            retval.setBOUNDING_OFFICE_ID(location.getBoundingOfficeId());
            retval.setNATION_ID(Optional.ofNullable(location.getNation()).map(Nation::getName).orElse(null));
            retval.setMAP_LABEL(location.getMapLabel());
            retval.setPUBLIC_NAME(location.getPublicName());
            retval.setPUBLISHED_LATITUDE(toBigDecimal(location.getPublishedLatitude()));
            retval.setPUBLISHED_LONGITUDE(toBigDecimal(location.getPublishedLongitude()));
            retval.setVERTICAL_DATUM(location.getVerticalDatum());
            retval.setLONG_NAME(location.getLongName());
            retval.setSTATE_INITIAL(location.getStateInitial());
            retval.setLOCATION_TYPE(location.getLocationType());
            retval.setNEAREST_CITY(location.getNearestCity());
        }
        return retval;
    }

    public static Location getLocation(usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_OBJ_T location) {
        Location retval = null;
        if (location != null) {
            retval = new Location.Builder(getLocationId(location.getLOCATION_REF()),
                    location.getLOCATION_KIND_ID(),
                    ZoneIdHelper.parseZoneIdWithAliases(location.getTIME_ZONE_NAME()),
                    buildDouble(location.getLATITUDE()),
                    buildDouble(location.getLONGITUDE()),
                    location.getHORIZONTAL_DATUM(),
                    location.getLOCATION_REF().getOFFICE_ID())
                    .withActive(parseBool(location.getACTIVE_FLAG()))
                    .withDescription(location.getDESCRIPTION())
                    .withElevation(buildDouble(location.getELEVATION()))
                    .withElevationUnits(location.getELEV_UNIT_ID())
                    .withCountyName(location.getCOUNTY_NAME())
                    .withBoundingOfficeId(location.getBOUNDING_OFFICE_ID())
                    .withNation(Nation.nationForName(location.getNATION_ID()))
                    .withMapLabel(location.getMAP_LABEL())
                    .withPublicName(location.getPUBLIC_NAME())
                    .withPublishedLatitude(buildDouble(location.getPUBLISHED_LATITUDE()))
                    .withPublishedLongitude(buildDouble(location.getPUBLISHED_LONGITUDE()))
                    .withVerticalDatum(location.getVERTICAL_DATUM())
                    .withLongName(location.getLONG_NAME())
                    .withStateInitial(location.getSTATE_INITIAL())
                    .withLocationType(location.getLOCATION_TYPE())
                    .withNearestCity(location.getNEAREST_CITY())
                    .build();
        }
        return retval;
    }

    public static usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_OBJ_T getLocationV2(Location location) {
        usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_OBJ_T retval = null;
        if(location != null) {
            retval = new usace.cwms.db.jooq.codegen_latest.udt.records.LOCATION_OBJ_T();
            retval.setLOCATION_REF(getLocationRefV2(location.getName(), location.getOfficeId()));
            retval.setLOCATION_KIND_ID(location.getLocationKind());
            retval.setTIME_ZONE_NAME(location.getTimezoneName());
            retval.setLATITUDE(toBigDecimal(location.getLatitude()));
            retval.setLONGITUDE(toBigDecimal(location.getLongitude()));
            retval.setHORIZONTAL_DATUM(location.getHorizontalDatum());
            retval.setACTIVE_FLAG(formatBool(location.getActive()));
            retval.setDESCRIPTION(location.getDescription());
            retval.setELEVATION(toBigDecimal(location.getElevation()));
            retval.setELEV_UNIT_ID(location.getElevationUnits());
            retval.setCOUNTY_NAME(location.getCountyName());
            retval.setBOUNDING_OFFICE_ID(location.getBoundingOfficeId());
            retval.setNATION_ID(Optional.ofNullable(location.getNation()).map(Nation::getName).orElse(null));
            retval.setMAP_LABEL(location.getMapLabel());
            retval.setPUBLIC_NAME(location.getPublicName());
            retval.setPUBLISHED_LATITUDE(toBigDecimal(location.getPublishedLatitude()));
            retval.setPUBLISHED_LONGITUDE(toBigDecimal(location.getPublishedLongitude()));
            retval.setVERTICAL_DATUM(location.getVerticalDatum());
            retval.setLONG_NAME(location.getLongName());
            retval.setSTATE_INITIAL(location.getStateInitial());
            retval.setLOCATION_TYPE(location.getLocationType());
            retval.setNEAREST_CITY(location.getNearestCity());
        }
        return retval;
    }

    public static Location updateLocation(Location existingLocation, Location updatedLocation) {
        String updatedName = updatedLocation.getName() == null
                ? existingLocation.getName() : updatedLocation.getName();
        Double updatedLatitude = updatedLocation.getLatitude() == null
                ? existingLocation.getLatitude() : updatedLocation.getLatitude();
        Double updatedLongitude = updatedLocation.getLongitude() == null
                ? existingLocation.getLongitude() : updatedLocation.getLongitude();
        Boolean updatedIsActive = updatedLocation.getActive() == null
                ? existingLocation.getActive() : updatedLocation.getActive();
        String updatedPublicName = updatedLocation.getPublicName() == null
                ? existingLocation.getPublicName() : updatedLocation.getPublicName();
        String updatedLongName = updatedLocation.getLongName() == null
                ? existingLocation.getLongName() : updatedLocation.getLongName();
        String updatedDescription = updatedLocation.getDescription() == null
                ? existingLocation.getDescription() : updatedLocation.getDescription();
        String updatedTimeZoneId = updatedLocation.getTimezoneName() == null
                ? existingLocation.getTimezoneName() : updatedLocation.getTimezoneName();
        String updatedLocationType = updatedLocation.getLocationType() == null
                ? existingLocation.getLocationType() : updatedLocation.getLocationType();
        String updatedLocationKind = updatedLocation.getLocationKind() == null
                ? existingLocation.getLocationKind() : updatedLocation.getLocationKind();
        Nation updatedNation = updatedLocation.getNation() == null
                ? existingLocation.getNation() : updatedLocation.getNation();
        String updatedStateInitial = updatedLocation.getStateInitial() == null
                ? existingLocation.getStateInitial() : updatedLocation.getStateInitial();
        String updatedCountyName = updatedLocation.getCountyName() == null
                ? existingLocation.getCountyName() : updatedLocation.getCountyName();
        String updatedNearestCity = updatedLocation.getNearestCity() == null
                ? existingLocation.getNearestCity() : updatedLocation.getNearestCity();
        String updatedHorizontalDatum = updatedLocation.getHorizontalDatum() == null
                ? existingLocation.getHorizontalDatum() : updatedLocation.getHorizontalDatum();
        Double updatedPublishedLongitude = updatedLocation.getPublishedLongitude() == null
                ? existingLocation.getPublishedLongitude() : updatedLocation.getPublishedLongitude();
        Double updatedPublishedLatitude = updatedLocation.getPublishedLatitude() == null
                ? existingLocation.getPublishedLatitude() : updatedLocation.getPublishedLatitude();
        String updatedVerticalDatum = updatedLocation.getVerticalDatum() == null
                ? existingLocation.getVerticalDatum() : updatedLocation.getVerticalDatum();
        Double updatedElevation = updatedLocation.getElevation() == null
                ? existingLocation.getElevation() : updatedLocation.getElevation();
        String updatedElevationUnits = updatedLocation.getElevationUnits() == null
                ? existingLocation.getElevationUnits() : updatedLocation.getElevationUnits();
        String updatedMapLabel = updatedLocation.getMapLabel() == null
                ? existingLocation.getMapLabel() : updatedLocation.getMapLabel();
        String updatedBoundingOfficeId = updatedLocation.getBoundingOfficeId() == null
                ? existingLocation.getBoundingOfficeId() : updatedLocation.getBoundingOfficeId();
        String updatedOfficeId = updatedLocation.getOfficeId() == null
                ? existingLocation.getOfficeId() : updatedLocation.getOfficeId();
        return new Location.Builder(updatedName, updatedLocationKind,
                ZoneIdHelper.parseZoneIdWithAliases(updatedTimeZoneId), updatedLatitude, updatedLongitude,
                updatedHorizontalDatum, updatedOfficeId)
                .withActive(updatedIsActive)
                .withPublicName(updatedPublicName)
                .withLongName(updatedLongName)
                .withDescription(updatedDescription)
                .withLocationType(updatedLocationType)
                .withNation(updatedNation)
                .withStateInitial(updatedStateInitial)
                .withCountyName(updatedCountyName)
                .withNearestCity(updatedNearestCity)
                .withPublishedLongitude(updatedPublishedLongitude)
                .withPublishedLatitude(updatedPublishedLatitude)
                .withVerticalDatum(updatedVerticalDatum)
                .withElevation(updatedElevation)
                .withElevationUnits(updatedElevationUnits)
                .withMapLabel(updatedMapLabel)
                .withBoundingOfficeId(updatedBoundingOfficeId)
                .build();
    }
}
