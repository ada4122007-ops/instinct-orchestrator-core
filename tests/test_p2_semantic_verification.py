"""Per-type semantic verification: the value is checked against the task's type, not
against a spelling.

The five cases the review asked for, one test each: a correct answer, an arithmetic
error, a historical error, an unsupported claim, and a task type that needs no deep
check. Plus the two properties that make the rest trustworthy: values are compared
as values ("1,000" equals "1000"), and a kind the verifier does not know is refused
rather than passed.

Nothing here calls a model: the checks recompute from the payload and the reference
facts the acceptance criteria carry, so they cost nothing and give the same answer
twice.
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402

ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)


def engine_result(acceptance, payload, result):
    from orchestrator.verification import VerificationContext, VerificationEngine

    class Spec:
        pass

    spec = Spec()
    spec.acceptance = acceptance
    eng = VerificationEngine()
    ctx = VerificationContext(spec=spec, payload=payload, result=result)
    return eng.verify(ctx)


class TestSemanticKinds(unittest.TestCase):
    # 1. a correct answer passes, and the check is the semantic one
    def test_correct_arithmetic_answer_passes(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                          "what is 17 * 23?", {"answer": "391"})
        self.assertTrue(r.passed, r.reasons)
        self.assertEqual(r.verifier, "semantic")
        self.assertEqual(r.evidence["kind"], "arithmetic")

    # 2. an arithmetic error fails, and the reason names both values
    def test_arithmetic_error_fails(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                          "what is 17 * 23?", {"answer": "400"})
        self.assertFalse(r.passed, "a wrong product was accepted")
        reason = " ".join(r.reasons)
        self.assertIn("391", reason)
        self.assertIn("400", reason)

    # 3. a historical error fails against the reference facts
    def test_historical_error_fails(self):
        r = engine_result({"verifier": "semantic", "kind": "reference",
                           "facts": {"Berlin Wall fell": "1989"}},
                          "when did the Berlin Wall fall?",
                          {"answer": "The Berlin Wall fell in 1987."})
        self.assertFalse(r.passed, "a wrong year was accepted")
        self.assertIn("1989", " ".join(r.reasons))

    # 4. a claim the payload and the facts do not support fails
    def test_unsupported_claim_fails(self):
        r = engine_result({"verifier": "semantic", "kind": "claims"},
                          "how many items were shipped? shipped: 12",
                          {"answer": "42% of items were shipped twice"})
        self.assertFalse(r.passed, "an unsupported number was accepted")
        self.assertIn("42", " ".join(r.reasons))

    # 5. a task type that needs no deep check says so instead of pretending
    def test_task_type_without_deep_check_is_recorded(self):
        r = engine_result({"verifier": "semantic", "kind": "none"},
                          "write a haiku", {"answer": "anything at all"})
        self.assertTrue(r.passed)
        self.assertEqual(r.evidence["kind"], "none")
        self.assertIn("needs no semantic check", " ".join(r.reasons))

    # 6. an unknown kind is refused, never passed
    def test_unknown_kind_is_refused(self):
        r = engine_result({"verifier": "semantic", "kind": "vibes"}, "x", {"answer": "y"})
        self.assertFalse(r.passed, "an unknown semantic kind passed as if checked")
        self.assertIn("unknown semantic kind", " ".join(r.reasons))

    # 7. values are compared as values, not as text
    def test_values_are_compared_not_spellings(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                          "total: 500 + 500", {"answer": "1,000"})
        self.assertTrue(r.passed, r.reasons)

    # 7b. digits are compared as numbers whatever script they are written in
    def test_arabic_indic_digits_compare_equal(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                          "what is 17 * 23?", {"answer": "الناتج ٣٩١"})
        self.assertTrue(r.passed, r.reasons)

    # 8. the acceptance criteria may name the expression to recompute
    def test_explicit_expression_from_acceptance(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic",
                           "expression": "20% of 250"},
                          "no arithmetic in this payload at all", {"answer": "50"})
        self.assertTrue(r.passed, r.reasons)

    # 9. a verifier that cannot read the answer fails, it does not raise
    def test_unreadable_answer_fails_instead_of_raising(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"}, None, {"other": 1})
        self.assertFalse(r.passed)


class TestPrecedenceAndComputedClaims(unittest.TestCase):
    """The three limits the first version stated, closed."""

    # 1. precedence: 2 + 3 * 4 is 14, not 20
    def test_multiplication_binds_tighter_than_addition(self):
        right = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                              "what is 2 + 3 * 4?", {"answer": "14"})
        self.assertTrue(right.passed, right.reasons)
        wrong = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                              "what is 2 + 3 * 4?", {"answer": "20"})
        self.assertFalse(wrong.passed, "left-to-right reading was accepted as arithmetic")

    # 1b. parentheses override precedence
    def test_parentheses_override_precedence(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                          "what is (2 + 3) * 4?", {"answer": "20"})
        self.assertTrue(r.passed, r.reasons)

    # 1c. a false equation in the answer fails even beside the right total
    def test_a_false_equation_in_the_answer_fails(self):
        r = engine_result({"verifier": "semantic", "kind": "arithmetic"},
                          "what is 2 + 3 * 4?",
                          {"answer": "2 + 3 * 4 = 20, so 14"})
        self.assertFalse(r.passed, "a false equation was accepted because the total was right")

    # 2. a computed number is supported when it is the result of an operation
    def test_claims_accepts_a_computed_number(self):
        r = engine_result({"verifier": "semantic", "kind": "claims"},
                          "what is 17 * 23?", {"answer": "391"})
        self.assertTrue(r.passed, r.reasons)

    # 2b. an extracted number is supported because it is in the payload
    def test_claims_accepts_an_extracted_number(self):
        r = engine_result({"verifier": "semantic", "kind": "claims"},
                          "items shipped: 12", {"answer": "12 items shipped"})
        self.assertTrue(r.passed, r.reasons)

    # 2c. an invented number is still refused
    def test_claims_still_refuses_an_invented_number(self):
        r = engine_result({"verifier": "semantic", "kind": "claims"},
                          "items shipped: 12", {"answer": "42 items shipped"})
        self.assertFalse(r.passed, "an invented number was accepted")
        self.assertIn("42", " ".join(r.reasons))


class TestSemanticGate(Base):
    """The end-to-end property: a wrong answer cannot reach completed."""

    def dispatch(self, runner, payload, acceptance):
        t = self.submit(payload, requires=["x"], acceptance=acceptance, max_attempts=1)
        self.orch.tick()
        self.assertTrue(runner.started, "task was not dispatched")
        return t.task_id, runner.started[-1]

    def test_wrong_answer_never_completes(self):
        self.make()
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, "what is 17 * 23?",
                               {"verifier": "semantic", "kind": "arithmetic"})
        r.finish(r.started[-1], {"answer": "400"})
        self.orch.tick()
        self.assertNotEqual(self.status_of(tid), "completed", "a wrong answer completed")
        self.assertEqual(self.status_of(tid), "failed")
        import json
        ev = self.orch.store.events(task_id=tid, type_="failed_terminal")
        self.assertEqual(json.loads(ev[-1]["detail"])["kind"], "verification_failed")
        failed = self.orch.store.events(task_id=tid, type_="verification_failed")
        self.assertTrue(failed, "the failed verification was not recorded")
        detail = json.loads(failed[-1]["detail"])
        self.assertEqual(detail.get("verifier"), "semantic")
        self.assertHealthy()

    def test_right_answer_completes_through_the_same_path(self):
        self.make()
        r = self.scripted(caps=["x"])
        tid, _ = self.dispatch(r, "what is 17 * 23?",
                               {"verifier": "semantic", "kind": "arithmetic"})
        r.finish(r.started[-1], {"answer": "391"})
        self.orch.tick()
        self.assertEqual(self.status_of(tid), "completed")
        import json
        out = json.loads(self.orch.core.get(tid)["result"])
        self.assertTrue(out["verification"]["passed"])
        self.assertEqual(out["verification"]["verifier"], "semantic")
        self.assertHealthy()


if __name__ == "__main__":
    unittest.main()
