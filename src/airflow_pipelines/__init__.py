"""Reusable building blocks for the example Airflow pipelines.

DAG files in ``dags/`` stay thin: they only describe *orchestration*. All business
logic lives here, so it can be unit-tested without a scheduler.
"""

__version__ = "1.0.0"
