"""
Demo 3 - AI + human in the loop: a model drafts, a person reviews, the loop repeats until they approve.

Set DEMO_USE_REAL_LLM=0 to swap the model call for a canned draft (no API key / network needed).
With a real model, configure the `pydanticai_default` connection, e.g.:
    AIRFLOW_CONN_PYDANTICAI_DEFAULT='{"conn_type": "pydanticai", "password": "<key>",
                                      "extra": {"model": "anthropic:claude-sonnet-5"}}'
"""

from __future__ import annotations

import os

from airflow.providers.standard.operators.hitl import HITLOperator
from airflow.sdk import LoopDecision, Param, dag, task, task_group

USE_REAL_LLM = os.environ.get("DEMO_USE_REAL_LLM", "1") == "1"

CHANGE = (
    "Airflow 3.4 adds Task Loops: call .loop() on a task group to repeat it until a condition is met, "
    "with a required max_iterations cap."
)


def build_prompt(loop) -> str:
    prompt = f"Write a two-sentence internal announcement for data engineers about this change: {CHANGE}"
    if loop.index > 1:
        prompt += (
            f"\n\nYour previous draft:\n{loop.previous['draft']}"
            f"\n\nThe reviewer asked for these changes:\n{loop.previous['feedback']}"
        )
    return prompt


@dag(schedule=None, catchup=False, tags=["demo", "loops", "ai"])
def demo_03_llm_review_loop():
    @task_group
    def draft_and_review():
        if USE_REAL_LLM:

            @task.llm(
                llm_conn_id="pydanticai_default",
                system_prompt="You write short, plain, specific internal announcements.",
            )
            def write(*, loop):
                return build_prompt(loop)  # @task.llm sends the returned prompt to the model

        else:

            @task
            def write(*, loop):
                drafts = [
                    "Airflow 3.4 has loops now. Try them.",
                    "Airflow 3.4 adds Task Loops: repeat a task group with .loop() until a condition is met.",
                    "Airflow 3.4 adds Task Loops: call .loop(max_iterations=..., until=...) on a task group to "
                    "repeat it until done, without cycles in your Dag. Each iteration can read the last one's result.",
                ]
                return drafts[min(loop.index, len(drafts)) - 1]

        draft = write()

        review = HITLOperator(
            task_id="review",
            subject="Review the announcement",
            body="Draft from the model:\n\n---\n\n{{ ti.xcom_pull(task_ids='draft_and_review.write') }}",
            options=["Approve", "Request changes"],
            params={"feedback": Param(None, type=["null", "string"], description="What should change?")},
        )
        draft >> review

        @task
        def decide(draft, response):
            # Terminal task: becomes loop.result for the gate and loop.previous for the next iteration.
            return {
                "draft": draft,
                "approved": response["chosen_options"] == ["Approve"],
                "feedback": response["params_input"].get("feedback") or "",
            }

        decide(draft, review.output)

    def approved(*, loop):
        if loop.result["approved"]:
            return LoopDecision(stop=True, reason="approved by reviewer")
        return LoopDecision(stop=False, reason=f"changes requested: {loop.result['feedback']}")

    reviewed = draft_and_review.loop(max_iterations=5, until=approved)

    @task
    def publish(rounds):
        print(f"Publishing after {len(rounds)} round(s):\n{rounds[-1]['draft']}")

    publish(reviewed["decide"].output)


demo_03_llm_review_loop()
