Ratings — GET /ratings/metadata
===================================

What it does
------------
Returns a paginated list of rating metadata grouped by rating specification. Use the optional
``rating-id-mask`` to match one or more rating specification IDs. Each entry contains the
specification and its associated set of rating metadata records.

When to use
-----------
- Needing information about the rating without retrieving all of a rating's metadata records
  via the ``rating-id-mask``


.. csv-table:: GET /ratings/metadata - Endpoint Parameters
    :header: "Parameter", "Description", "Required", "When to Use"
    :widths: 30, 60, 25, 55

    end, ":ref:`def-end`", "", ":ref:`when_end`"
    page, ":ref:`def-page`", "", ":ref:`when_page`"
    page-size, ":ref:`def-page-size`", "", ":ref:`when_page_size`"
    start, ":ref:`def-start`", "", ":ref:`when_start`"
    rating-id-mask, ":ref:`def-rating-id-mask`", "", ":ref:`when_rating_id_mask`"
    office, ":ref:`def-office`","", ":ref:`when_office`"


Examples
--------
1. | The user wants to retrieve the metadata for the rating specification ID of
   | `KEYS.Elev;Area.Linear.Production` from the office of `SWT`:
   | (**office-mask**) :code:`SWT`
   |
   | (**rating-id-mask**) :code:`KEYS.Elev;Area.Linear.Production`

   .. code-block:: urlencoded

        GET /ratings/metadata?office=SWT&rating-id-mask=KEYS.Elev%3BArea.Linear.Production

2. | The user wants to retrieve the metadata for the rating ID mask including the parameters of
   | `Elev;Stor` for up to 100 entries:
   | (**rating-id-mask**) :code:`*Elev;Stor*`
   |
   | (**page-size**) :code:`100`

   .. code-block:: urlencoded

        GET /ratings/metadata?rating-id-mask=*Elev%3BStor*&page-size=100


3. | The user wants to retrieve the metadata for the rating ID mask including the parameters of
   | `Opening,Elev;Flow` in the office of `SWT`:
   | (**rating-id-mask**) :code:`*Opening,Elev;Flow*`
   |
   | (**office**) :code:`SWT`

   .. code-block:: urlencoded

        GET /ratings/metadata?office=SWT&rating-id-mask=*Opening%2CElev%3BFlow*

See the consolidated API documentation: :doc:`/api-references`.

.. include:: /_includes/feedback_button.rst
