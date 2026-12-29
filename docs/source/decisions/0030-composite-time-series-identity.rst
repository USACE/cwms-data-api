##########################################
Identify and Protect Composite Time Series
##########################################

Summary
=======

What database fact identifies a composite time series? This is needed for
CDA to block writes to composite time series and also to list available
composite time series.

Opinions
========

There are at least three options for identifying a composite time series:
1) Use the ts_kind field in the time series specification table.
2) Use a canonical definition row in the AT_CLOB table.
3) Use a dedicated composite specification row in a new table.

All three of those options would be compatible with composite time series having a ts_code like other time series and also
allow composite time series to use ts_id like other time series (meaning that they don't have to have a special
"type" or marker in any of the ts_id parts.

Kind on the time series specification
-------------------------------------

Use ``AT_CWMS_TS_SPEC.TS_KIND`` as the source of truth. The catalog can
read the ts_kind with the time series metadata. The database write guard can
check the ts_kind without consulting the composite definition. If the ts_kind
is composite and the definition is missing, reads report an integrity
error and writes remain blocked. This option requires keeping the ts_kind
and definition consistent during creation and deletion. The same ts_kind
field can identify additional time series types in the future.

Canonical definition row in ``AT_CLOB``
---------------------------------------

Treat a time series as composite when a definition row exists at a
canonical ``AT_CLOB`` ID derived from its stable ``ts_code``. The catalog
and write guard can check for the keyed row without parsing the JSON.
This option reuses the existing schema. Database write protection still
requires the guard described below. If the row goes missing, the series
loses its composite classification and write protection.  This option puts
AT_CLOB on the hot-path for basically every timeseries read/write.

Existence of a composite specification row
------------------------------------------

Treat a time series as composite when a dedicated composite specification
row in a new table exists for its ``ts_code``. The catalog can join to that row, and the
write guard can check for it by key. A unique key and foreign key can
ensure at most one composite specification per time series and prevent
references to a nonexistent time series. The dedicated table can have
its own indexes and constraints without changing the shared ``AT_CLOB``
table for other users. This option makes the row the
sole classification record.

Write protection
================

All three options must reject the write of values to a composite ts.
We would need to add guards to the various methods used to write time series.
Before enabling the pilot, verify which paths reach that guard
and cover any other supported paths that can store values.

Decision Status
===============

Request for comments. Choose one source of truth for the catalog and
database write guard. Confirm with the CWMS database maintainers which
schema change and write-path coverage are feasible for the pilot.

References
==========

* :doc:`0029-initial-composite-time-series`
* :doc:`0020-composite-time-series`
