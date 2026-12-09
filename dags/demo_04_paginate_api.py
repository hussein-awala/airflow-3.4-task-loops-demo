"""Demo 4 - loops outside AI: walk a paginated API until there is no next cursor, mapping over each page."""

from __future__ import annotations

from airflow.sdk import LoopDecision, dag, task, task_group

# Fake API: 23 records served 5 per page -> 5 iterations. Replace with a real HTTP call.
RECORDS = [{"id": i, "amount": i * 10} for i in range(1, 24)]
PAGE_SIZE = 5


def fake_api(cursor: int) -> dict:
    page = RECORDS[cursor : cursor + PAGE_SIZE]
    nxt = cursor + PAGE_SIZE
    return {"items": page, "next_cursor": nxt if nxt < len(RECORDS) else None}


@dag(schedule=None, catchup=False, tags=["demo", "loops"])
def demo_04_paginate_api():
    @task_group
    def sync_page():
        @task
        def fetch_page(*, loop):
            cursor = 0 if loop.index == 1 else loop.previous["next_cursor"]
            return fake_api(cursor)

        @task
        def items(page):
            return page["items"]

        @task
        def load(record):
            # One mapped task instance per record, within this iteration.
            print(f"loading record {record['id']}")
            return record["amount"]

        @task
        def checkpoint(page, loaded):
            return {"next_cursor": page["next_cursor"], "loaded": len(loaded), "total": sum(loaded)}

        page = fetch_page()
        checkpoint(page, load.expand(record=items(page)))

    def no_more_pages(*, loop):
        cursor = loop.result["next_cursor"]
        return LoopDecision(stop=cursor is None, reason=f"loaded {loop.result['loaded']}, next cursor {cursor}")

    pages = sync_page.loop(max_iterations=20, until=no_more_pages)

    @task
    def summary(checkpoints):
        print(f"{len(checkpoints)} pages, {sum(c['loaded'] for c in checkpoints)} records")

    summary(pages["checkpoint"].output)


demo_04_paginate_api()
