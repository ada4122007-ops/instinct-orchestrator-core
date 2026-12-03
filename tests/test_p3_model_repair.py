"""A model that answers correctly in the wrong shape gets one more ask, not a failure.

Live run 2026-12-03: the free Gemini model replied {"result": 51} to a prompt asking for
{"answer": ...}. The strict parser is deliberate and stays strict - nothing guesses an
answer out of a stray key - but burning both attempts on a good answer wrapped wrong is
the worker's fault, not the task's. So: one repair call, then malformed_output as before.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator.agent import ModelWorker, parse_model_output  # noqa: E402
from orchestrator.modelclient import MalformedModelOutput, ModelError  # noqa: E402


class ScriptedClient:
    """A ModelClient that answers from a list, and records what it was asked."""

    name = "scripted"

    def __init__(self, replies, error=None):
        self.replies = list(replies)
        self.error = error
        self.prompts = []

    def generate(self, prompt, *, timeout=None):
        self.prompts.append(prompt)
        if self.error is not None and len(self.prompts) > 1:
            raise self.error
        return self.replies.pop(0)

    def last_call(self):
        return {"model": "scripted-1"}


class TestRepair(unittest.TestCase):
    def test_a_wrong_shape_is_answered_again(self):
        c = ScriptedClient(['{"result": 51}', '{"answer": 51}'])
        out = ModelWorker(c).run({"prompt": "what is 17*3?"})
        self.assertEqual(out["answer"], 51)
        self.assertTrue(out.get("repaired"))
        self.assertEqual(len(c.prompts), 2)
        self.assertIn("PREVIOUS REPLY", c.prompts[1])
        self.assertIn('{"result": 51}', c.prompts[1])

    def test_a_bare_json_value_is_answered_again(self):
        """Scheduled run 2026-12-03: Gemini replied `81` to a question asking for
        {"answer": ...} and the task failed as malformed_output. The answer was right;
        the shape was wrong. That is the same repair case as a stray key."""
        c = ScriptedClient(["81", '{"answer": 81}'])
        out = ModelWorker(c).run({"prompt": "what is 9*9?"})
        self.assertEqual(out["answer"], 81)
        self.assertTrue(out.get("repaired"))
        self.assertEqual(len(c.prompts), 2)

    def test_a_bare_json_value_that_stays_bare_still_fails(self):
        c = ScriptedClient(["81", "81"])
        with self.assertRaises(MalformedModelOutput) as cm:
            ModelWorker(c).run({"prompt": "what is 9*9?"})
        self.assertIn("JSON int", str(cm.exception))
        self.assertEqual(len(c.prompts), 2)

    def test_the_repair_does_not_run_for_a_good_first_reply(self):
        c = ScriptedClient(['{"answer": 51}'])
        out = ModelWorker(c).run({"prompt": "what is 17*3?"})
        self.assertEqual(out["answer"], 51)
        self.assertNotIn("repaired", out)
        self.assertEqual(len(c.prompts), 1)

    def test_two_bad_replies_still_fail_with_the_original_error(self):
        c = ScriptedClient(['{"result": 51}', 'still not json'])
        with self.assertRaises(MalformedModelOutput) as cm:
            ModelWorker(c).run({"prompt": "what is 17*3?"})
        self.assertIn("'answer' key", str(cm.exception))
        self.assertEqual(len(c.prompts), 2)

    def test_a_model_error_during_the_repair_is_not_swallowed(self):
        c = ScriptedClient(['{"result": 51}'], error=ModelError("quota", kind="quota"))
        with self.assertRaises(ModelError) as cm:
            ModelWorker(c).run({"prompt": "what is 17*3?"})
        self.assertEqual(cm.exception.kind, "quota")

    def test_lenient_mode_never_repairs(self):
        c = ScriptedClient(['{"verdict": "accept"}'])
        out = ModelWorker(c).run({"prompt": "review this", "lenient_reply": True})
        self.assertEqual(len(c.prompts), 1)
        self.assertNotIn("repaired", out)
        self.assertTrue(out["parsed"])

    def test_a_reply_that_is_not_json_at_all_is_not_repaired(self):
        c = ScriptedClient(["The answer is 51, trust me."])
        with self.assertRaises(MalformedModelOutput):
            ModelWorker(c).run({"prompt": "what is 17*3?"})
        self.assertEqual(len(c.prompts), 1, "a reply that ignores the contract is not a shape problem")

    def test_the_parser_is_still_strict(self):
        with self.assertRaises(MalformedModelOutput):
            parse_model_output('{"result": 51}')


if __name__ == "__main__":
    unittest.main()
