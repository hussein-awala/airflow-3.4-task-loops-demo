"""Demo 2 - fixed-count loops, and what happens when a loop never converges."""

from __future__ import annotations

from airflow.sdk import dag, task, task_group


# A fixed-count loop: no `until`, runs exactly max_iterations times and succeeds.
@dag(schedule=None, catchup=False, tags=["demo", "loops"])
def demo_02a_fixed_count():
    @task_group
    def accumulate():
        @task
        def increment(*, loop):
            return (0 if loop.index == 1 else loop.previous) + 1

        increment()

    accumulate.loop(max_iterations=3)


demo_02a_fixed_count()


# A loop that never meets its condition: the final gate fails, downstream does not run.
@dag(schedule=None, catchup=False, tags=["demo", "loops"])
def demo_02b_never_converges():
    @task_group
    def search():
        @task
        def try_once(*, loop):
            return {"attempt": loop.index, "found": False}

        try_once()

    def found(*, loop):
        return loop.result["found"]

    @task
    def publish():
        print("never printed: the loop did not converge")

    search.loop(max_iterations=4, until=found) >> publish()


demo_02b_never_converges()
