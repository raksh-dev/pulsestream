"""Real-data source connectors (v3).

Each connector normalizes an external source into the same record schema the
mock producer emits, then publishes to the streaming bus so the rest of the
pipeline (consumer -> S3 -> Snowpipe -> Snowflake) is unchanged.
"""
