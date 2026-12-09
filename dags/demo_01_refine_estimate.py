"""Demo 1 - the basics: max_iterations, until, loop.previous, LoopDecision, reading results outside the loop."""

from __future__ import annotations

from airflow.sdk import LoopDecision, dag, task, task_group


@dag(schedule=None, catchup=False, tags=["demo", "loops"])
def demo_01_refine_estimate():
    @task_group
    def refine():
        @task
        def improve(*, loop):
            # Iteration 1 starts from a guess; later iterations build on the previous result.
            estimate = 1.0 if loop.index == 1 else loop.previous["estimate"]
            return (estimate + 2.0 / estimate) / 2.0  # Newton step towards sqrt(2)

        @task
        def evaluate(estimate):
            # The single terminal task: its return value becomes loop.result / loop.previous.
            return {"estimate": estimate, "error": abs(estimate * estimate - 2.0)}

        evaluate(improve())

    def accurate_enough(*, loop):
        error = loop.result["error"]
        return LoopDecision(stop=error < 1e-9, reason=f"error {error:.2e}, target < 1e-9")

    refinement = refine.loop(max_iterations=10, until=accurate_enough)

    @task
    def report(results):
        # Outside the loop you get one element per iteration, in order.
        print(f"{len(results)} iterations, final estimate {results[-1]['estimate']}")

    report(refinement["evaluate"].output)


demo_01_refine_estimate()
