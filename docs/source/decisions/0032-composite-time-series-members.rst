####################################
Define Composite Time Series Members
####################################

Summary
=======

A composite definition assigns existing source time series to time
windows. The pilot uses one source for each covered timestamp.

Proposed Decision
=================

A definition contains a nonempty list of members ordered by start time.
Each member has a source ``time-series-id``, a required ``start``
timestamp, and an ``end`` timestamp that can be null.

* Each source must exist in the composite's office and match its base and
  subparameter. Source intervals, offsets, parameter types, and durations
  may differ. A source cannot itself be a composite.  The mechanism to enforce this restriction
  will depend on other ADR decisions.
* Windows include ``start`` and exclude ``end``. Starts must be distinct.
  An explicit end must be later than its start, and windows must not overlap.
* A null end uses the next member's start. A null end on the final member
  leaves that window open-ended.
* An explicit end before the next start leaves a gap. The composite
  supplies no values during the gap or at timestamps where the selected
  source has no observation.
* The same source may appear in multiple disjoint windows. Each occurrence is
  identified by its start within the composite.

JSON representation
===================

The proposed JSON object contains ``office``, ``name`` (the composite's
TSID), and ``members``. Each member includes ``time-series-id``, ``start``,
and ``end``. Timestamps are ISO 8601 strings with an explicit UTC offset.
Use JSON ``null`` for an inferred or open end.

A source used twice
-------------------

This A–B–A example adapts the Alder Springs example in ADR 0020.
The second member owns the 1962 handoff. The third owns the 1990 handoff
and stays open-ended. Dates and TSIDs are illustrative.

.. code-block:: json

    {
      "office": "SPK",
      "name": "Alder Springs.Precip-Cumulative.Inst.0.0.Best",
      "members": [
        {
          "time-series-id": "Alder Springs.Precip-Cumulative.Inst.1DayLocal.0.Best",
          "start": "1948-04-01T14:14:00Z",
          "end": null
        },
        {
          "time-series-id": "Alder Springs.Precip-Cumulative.Inst.1Hour.0.Best",
          "start": "1962-04-01T14:14:00Z",
          "end": "1990-04-01T14:14:00Z"
        },
        {
          "time-series-id": "Alder Springs.Precip-Cumulative.Inst.1DayLocal.0.Best",
          "start": "1990-04-01T14:14:00Z",
          "end": null
        }
      ]
    }

A gap and a finite end
----------------------

Here A ends before B starts, so the composite supplies no values in
that gap. Coverage ends at B's explicit end. A resumes only if a
separate member window assigns it again.

.. code-block:: json

    {
      "office": "SPK",
      "name": "Alder Springs.Precip-Cumulative.Inst.0.0.Best",
      "members": [
        {
          "time-series-id": "Alder Springs.Precip-Cumulative.Inst.1DayLocal.0.Best",
          "start": "1948-04-01T14:14:00Z",
          "end": "1962-04-01T14:14:00Z"
        },
        {
          "time-series-id": "Alder Springs.Precip-Cumulative.Inst.1Hour.0.Best",
          "start": "1963-04-01T14:14:00Z",
          "end": "1990-04-01T14:14:00Z"
        }
      ]
    }

Decision Status
===============

Proposed.

References
==========

* :doc:`0020-composite-time-series`
* :doc:`0029-initial-composite-time-series`
* :doc:`0030-composite-time-series-identity`
* :doc:`0031-composite-time-series-storage`
