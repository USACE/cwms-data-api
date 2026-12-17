Ratings — GET /ratings/effective-dates
=========================================

What it does
------------
Returns the effective dates and times for masks of a rating specification ID and office
ID combination. A time window can be set to filter the effective dates retrieved.

The timezone is used to interpret the ``begin`` and ``end`` parameters when they have
no explicit time zone or UTC offset. This defaults to UTC. Effective timestamps in the
response are always in UTC.

When to use
-----------
- Retrieving available effective dates for a mask of a rating specification ID


.. csv-table:: GET /ratings/effective-dates - Endpoint Parameters
    :header: "Parameter", "Description", "Required", "When to Use"
    :widths: 30, 60, 25, 55

    begin, ":ref:`def-start`", "", ":ref:`when_start`"
    end, ":ref:`def-end`", "", ":ref:`when_end`"
    office-mask, ":ref:`def-office-mask`","", ":ref:`when_office_mask`"
    rating-id-mask, ":ref:`def-rating-id-mask`", "", ":ref:`when_rating_id_mask`"
    timezone, ":ref:`def-timezone`", "", "To retrieve data points in a timezone that works best with \
    your use case, such as your local timezone."


Examples
--------
1. | The user wants to retrieve the effective dates for the rating specification ID of
   | `KEYS.Elev;Area.Linear.Production` from the office of `SWT`:
   | (**office-mask**) :code:`SWT`
   |
   | (**rating-id-mask**) :code:`KEYS.Elev;Area.Linear.Production`

   .. code-block:: urlencoded

        GET /ratings/effective-dates?office-mask=SWT&rating-id-mask=KEYS.Elev%3BArea.Linear.Production

2. | The user wants to retrieve the effective dates for the rating specification ID mask of
   | `Elev;Area.Linear.Production` from all offices:
   | (**rating-id-mask**) :code:`*.Elev;Area.Linear.Production`

   .. code-block:: urlencoded

        GET /ratings/effective-dates?rating-id-mask=*.Elev%3BArea.Linear.Production

3. | The user wants to retrieve the effective dates for the rating specification ID mask of
   | `Elev;Stor.Linear.Production` from the `SWT` office in the timezone of `CST/CDT`:
   | (**office-mask**) :code:`SWT`
   |
   | (**rating-id-mask**) :code:`*.Elev;Stor.Linear.Production`
   |
   | (**timezone**) :code:`CST/CDT`

   .. code-block:: urlencoded

        GET /ratings/effective-dates?office-mask=SWT&rating-id-mask=*.Elev%3BStor.Linear.Production&timezone=CST%2FCDT

See the consolidated API documentation: :doc:`/api-references`.

.. include:: /_includes/feedback_button.rst
