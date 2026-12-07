"""Pipelines of the data platform, extracted from ``data-platform-lab``.

``data_platform_pipelines`` sits above ``data_platform_core``, ``data_platform_connectors`` and
``data_platform_lakehouse``: it imports the Python standard library, core, connectors, the
lakehouse and DataExcept, and each driver only in the modules that need it, as an optional extra.
It never imports the lab, the private control plane or the access SDK. Package ``__init__``
modules import nothing, so importing a package never loads a driver.

* :mod:`~data_platform_pipelines.registry` - canonical registry handoffs: fetch, verify and
  ingest pinned registry objects;
* :mod:`~data_platform_pipelines.orchestration` - guards for cooperating local refresh writers;
* :mod:`~data_platform_pipelines.serving` - the persistent PostgreSQL dataset service shared by
  the GDP and ONS publications;
* :mod:`~data_platform_pipelines.gdp_resilience` - the GDP resilience study: bronze, silver and
  gold layers, PostgreSQL serving, the reader and its deployment;
* :mod:`~data_platform_pipelines.ons_pay` - the ONS pay pipeline: curation, refresh,
  publication, serving and releases, monitored by ``ons_pay.monitoring``;
* :mod:`~data_platform_pipelines.promotion` - explicit production promotion of verified
  artifacts;
* :mod:`~data_platform_pipelines.economic_dashboard` - pinned economic snapshot bundles;
* :mod:`~data_platform_pipelines.research_refresh` - the central research refresh of reviewed
  jobs into the lakehouse's research archive;
* :mod:`~data_platform_pipelines.archive` - the GDP and ONS models in that archive: their
  definitions and adapters;
* :mod:`~data_platform_pipelines.cli` - the ``data-platform-pipelines`` command.

The modules arrive one pull request at a time (README.md, "Modules"); until its first module
arrives, a package holds its docstring only.
"""
