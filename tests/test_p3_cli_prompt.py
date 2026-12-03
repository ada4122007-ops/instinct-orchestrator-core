"""A CLI worker must be handed the step, not the model's JSON contract."""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from orchestrator.pipeline import Pipeline  # noqa: E402


class RecordingPipeline(Pipeline):
    """Records every role call instead of running one."""

    def __init__(self, *a, **kw):
        self.calls = []
        super().__init__(*a, **kw)

    def _open(self, tmp):
        return None

    def _call(self, task_id, role, body, extra=None):
        self.calls.append({"task_id": task_id, "role": role.name, "body": body,
                           "full": role.prompt(body), "extra": extra})
        base = {"status": "completed", "attempts": 1, "seconds": 0.0,
                "verification": {"verifier": role.verifier_name, "passed": True, "reasons": []}}
        if role.name == "planner":
            base["output"] = {"steps": [{"id": "s1", "task": "write fizz.py and run it"}]}
        elif role.name == "worker":
            base["output"] = "done"
        else:
            base["output"] = {"verdict": "accept", "defects": []}
        return base


class Client:
    name = "fake"
    model = "fake"

    def generate(self, prompt, *, timeout=None):
        return "{}"

    def last_call(self):
        return {}


class PromptShapingTests(unittest.TestCase):
    def setUp(self):
        self.pipe = RecordingPipeline(Client(), max_steps=1, max_calls=4, max_seconds=30)
        self.result = self.pipe.run("Write fizz.py that prints FizzBuzz up to 15")

    def worker_calls(self):
        return [c for c in self.pipe.calls if c["role"] == "worker"]

    def test_the_step_text_travels_beside_the_model_contract(self):
        calls = self.worker_calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["extra"]["step_task"], "write fizz.py and run it")
        self.assertEqual(calls[0]["extra"]["step_id"], "s1")
        self.assertIn("YOUR STEP", calls[0]["body"])
        # the model prompt keeps its JSON contract; the CLI text does not carry it
        self.assertIn("JSON object", calls[0]["full"])
        self.assertNotIn("JSON object", calls[0]["extra"]["step_task"])

    def test_the_reviewer_runs_after_the_step(self):
        roles = [c["role"] for c in self.pipe.calls]
        self.assertEqual(roles[:2], ["planner", "worker"])

    def test_a_cli_worker_prefers_the_step_text(self):
        from examples.cli_worker import task_text
        payload = {"prompt": "CONTRACT\n\nYOUR STEP [s1]:\nwrite fizz.py",
                   "step_task": "write fizz.py"}
        self.assertEqual(task_text(payload), "write fizz.py")

    def test_a_cli_worker_falls_back_to_the_prompt(self):
        from examples.cli_worker import task_text
        self.assertEqual(task_text({"prompt": "plain task"}), "plain task")
        self.assertEqual(task_text({"step_task": "   ", "prompt": "plain task"}), "plain task")
        self.assertEqual(task_text({}), "")


if __name__ == "__main__":
    unittest.main()
