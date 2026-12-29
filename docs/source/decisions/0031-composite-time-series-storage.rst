#######################################
Store Composite Time Series Definitions
#######################################

Summary
=======

Where should CWMS persist a composite time series definition for the
pilot? The storage choice affects how quickly the definition can evolve
and which integrity checks the database can enforce.

Opinions
========

Two options are under consideration for storing composite time series definitions:
1) Store each definition as a JSON document in the existing CLOB table.
2) Store definitions in dedicated relational tables.

JSON document in ``AT_CLOB``
---------------------------

Store each definition as a JSON document in the existing CLOB table.
New fields and changes to the document shape can ship without database
schema changes. Keeping the definition together also lets CDA read or
replace it as one document.

Readers must handle older document versions or migrate them. Application
code must enforce references to source series because foreign keys
cannot enforce references embedded in JSON. Database queries such as
finding every composite that uses a source series would need to inspect
all the documents.

Dedicated relational tables
---------------------------

Store definitions in dedicated tables. Foreign keys can protect source
references, and indexes can support lookups such as finding composites
that use a given source, without changing shared ``AT_CLOB`` indexes.
Database constraints can enforce integrity.

Changes to the stored structure can require a schema release and data
migration. Reading or replacing a definition may involve several rows,
and changes to those rows need to be committed together.

Decision Status
===============

Request for comments.

References
==========

* :doc:`0029-initial-composite-time-series`
* :doc:`0030-composite-time-series-identity`
