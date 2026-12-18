#####################################
Scope the Composite Time Series Pilot
#####################################

Summary
=======

A composite time series gives clients one CWMS time series ID (TSID) for
measurements assembled from existing source series over time.

Proposed Decision
=================

Start with a pilot for irregular composites. The pilot succeeds when:

* A user can define an irregular composite from existing time series.
* A client can list composites in the CDA time series catalog and retrieve
  one by office and TSID using paged ``GET /timeseries``.
* The database rejects direct writes of values to a composite.
* Current CDA performance is not significantly affected.

Separate ADRs will address authoritative designation, how CWMS identifies
a composite, where definitions are stored, and how member rules determine
which source values appear in the result.

ADR 0020 covers the same subject but includes plans and designs for features that may never
be implemented.  Before diving into detailed design decisions it is necessary
to identify the operational requirements.

Decision Status
===============

Proposed. Implementation pending. Upon acceptance, this ADR supersedes
the pilot scope in ADR 0020.

References
==========

* :doc:`0020-composite-time-series`
* :doc:`0030-composite-time-series-identity`
* :doc:`0031-composite-time-series-storage`
* :doc:`0032-composite-time-series-members`
* :doc:`0033-authoritative-composite-time-series`
