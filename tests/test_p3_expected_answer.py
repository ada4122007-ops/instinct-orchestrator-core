"""The expected-answer check compares answers, not Python types.

Live run 2026-12-03: the model answered 17*3 with the number 51, the task said "51", and
the verifier failed the task. An operator who sees that learns to distrust the check, so
the comparison is by value with the type noise removed, and never across meanings.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import orch_support  # noqa: E402,F401
from orchestrator.service import answers_match  # noqa: E402


class TestAnswersMatch(unittest.TestCase):
    def test_a_number_matches_its_text_form(self):
        self.assertTrue(answers_match(51, "51"))
        self.assertTrue(answers_match("51", 51))
        self.assertTrue(answers_match(51.0, "51"))

    def test_whitespace_and_case_do_not_decide_it(self):
        self.assertTrue(answers_match("  Paris ", "paris"))

    def test_different_answers_still_differ(self):
        self.assertFalse(answers_match("52", "51"))
        self.assertFalse(answers_match(51, "51.5"))

    def test_booleans_are_not_numbers(self):
        self.assertFalse(answers_match(True, 1))
        self.assertFalse(answers_match(True, "1"))
        self.assertTrue(answers_match(True, True))

    def test_nothing_matches_a_missing_answer(self):
        self.assertFalse(answers_match(None, "51"))
        self.assertFalse(answers_match("51", None))

    def test_a_dict_or_list_answer_does_not_match_text(self):
        self.assertFalse(answers_match({"v": 51}, "51"))
        self.assertFalse(answers_match([51], "51"))


if __name__ == "__main__":
    unittest.main()
