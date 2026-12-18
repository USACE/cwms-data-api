#############################################
Designate Authoritative Composite Time Series
#############################################

Summary
=======

An authoritative composite is a period-of-record series that the
responsible office designates as its best official, validated data.
A composite assembled for period-of-record use does not automatically
carry that designation.

Proposed Decision
=================

Represent authoritative status as a designation on the composite
definition. A definition may carry ``AUTHORITATIVE`` or have no
authoritative designation. The designation applies to the composite as
a whole. It describes the office's assessment of the data and has no
effect on member selection or the values returned by CDA.

Associate the designation with the composite's stable ``ts_code`` so
renaming its TSID preserves it. With JSON storage, the designation is
a definition property. With relational storage, it is a field on the
definition row. ADR 0031 covers the choice of storage.

Expose the designation in the CDA time series catalog and support
filtering by office and ``AUTHORITATIVE``. Multiple composites may
carry the designation for the same measurement. The filter returns
all matching composites visible to the caller. Choosing a single
series for an application such as Access to Water is a separate
selection decision.

Decision Status
===============

Proposed.

References
==========

* :doc:`0020-composite-time-series`
* :doc:`0029-initial-composite-time-series`
* `Authoritative time series discussion <https://github.com/USACE/cwms-data-api/discussions/956>`_
