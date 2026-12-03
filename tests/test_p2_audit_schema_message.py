"""A schema type name the verifier does not know failed with a message that did not
say what it does know, so a spec author could not tell from the error what to write.

The accepted names are number, int, str, bool, list, dict and null. The error now
lists them, so "string" tells the author to write "str".
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orch_support  # noqa: E402,F401
from orch_support import Base  # noqa: E402


class TestSchemaTypeMessage(Base):
    def test_unknown_type_lists_the_accepted_types(self):
        from orchestrator.verification import SchemaVerifier, VerificationContext

        v = SchemaVerifier(types={"sha": "string"})
        r = v.verify(VerificationContext(spec=None, payload=None, result={"sha": "abc"}, digest="d"))
        self.assertFalse(r.passed)
        msg = " ".join(r.reasons)
        self.assertIn("unknown expected type 'string'", msg)
        for name in ("str", "number", "int", "bool", "list", "dict", "null"):
            self.assertIn(name, msg, "the error must list %r as accepted" % name)

    def test_accepted_types_still_work(self):
        from orchestrator.verification import SchemaVerifier, VerificationContext

        v = SchemaVerifier(required=("n",), types={"n": "number", "s": "str"})
        r = v.verify(VerificationContext(spec=None, payload=None, result={"n": 3, "s": "x"}, digest="d"))
        self.assertTrue(r.passed, r.reasons)


if __name__ == "__main__":
    unittest.main()
