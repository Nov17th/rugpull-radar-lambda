"""Partition-local, retry-idempotent Elasticsearch bulk writes for Spark jobs."""
import json

from elasticsearch import Elasticsearch
from elasticsearch.helpers import streaming_bulk
from pyspark.sql import functions as F


def bulk_actions(rows, index_prefix):
    for row in rows:
        suffix = "-invalid" if row.validation_error else ""
        yield {
            "_op_type": "index",
            "_index": f"{index_prefix}{suffix}-{row.event_date}",
            "_id": row.doc_id,
            "_source": json.loads(row.document),
        }


def write_elasticsearch(batch, batch_id, url, index_prefix, chunk_size=500):
    """Failures propagate to Spark; replay overwrites the same document IDs."""
    # Serialize timestamps in Spark's UTC session, not the Python worker's local timezone.
    packed = batch.select(
        "doc_id", "event_date", "validation_error",
        F.to_json(F.struct(*batch.columns), {"timeZone": "UTC"}).alias("document"),
    )

    def write_partition(rows):
        with Elasticsearch(url, request_timeout=30) as client:
            for _ in streaming_bulk(client, bulk_actions(rows, index_prefix),
                                    chunk_size=chunk_size, max_retries=2,
                                    raise_on_error=True, raise_on_exception=True):
                pass

    packed.foreachPartition(write_partition)
    print(f"Elasticsearch batch {batch_id} committed", flush=True)
