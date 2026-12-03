"""Checking what an answer *means*, not just that it looks like an answer.

Structural verifiers (schema) and textual ones (a command, a reviewer) can pass an
answer that is wrong: the shape is right, the words are plausible, the value is
not. The functions here recompute or re-derive the value from the task payload and
compare values, never spellings, so "1,000" and "1000" and "١٠٠٠" agree and
"391" and "400" do not.

Three kinds, one per task type that needs it:

``arithmetic``
    Every arithmetic expression in the payload (or an expression the acceptance
    criteria name) is recomputed. The answer must state one of those results, and
    any equation the answer itself states must be true.

``reference``
    The task carries reference facts ({"Berlin Wall fell": "1989"}). If the answer
    states a value for one of those names, the value must be the reference value;
    a different value is a historical error, not a different opinion.

``claims``
    Every number or date the answer asserts must be supported: either it is in the
    payload, or it is the result of an operation on numbers that are. A correct
    derived answer therefore passes and an invented number still fails.

``none``
    The task type does not need a semantic check. Recorded as such rather than
    silently passing as if something had checked it.

Arithmetic follows real precedence, parentheses included: 2 + 3 * 4 is 14.

Pure functions, standard library only, no model calls: a semantic verifier must
cost nothing and give the same answer twice.
"""
import re
from decimal import Decimal, InvalidOperation

# A number as it appears in prose: optional sign (ASCII or the unicode minus),
# thousands separators, optional decimal part.
_NUMBER = r"[-−–]?\d[\d,]*(?:\.\d+)?"
_NUM_RE = re.compile(_NUMBER)
_OPS = {"+": "+", "-": "-", "−": "-", "–": "-", "*": "*", "x": "*", "X": "*",
        "×": "*", "·": "*", "/": "/", "÷": "/", "\\": "/"}


def to_decimal(token):
    """A number token as a Decimal, or None when it is not a number."""
    if token is None:
        return None
    t = str(token).strip().replace(",", "").replace("−", "-").replace("–", "-")
    if not t:
        return None
    try:
        return Decimal(t)
    except InvalidOperation:
        return None


def numbers_in(text):
    """Every number in a piece of text, as Decimals, in order."""
    out = []
    for m in _NUM_RE.finditer(text or ""):
        d = to_decimal(m.group(0))
        if d is not None:
            out.append(d)
    return out


def close(a, b, tolerance=1e-9):
    """Numeric agreement, not textual: 391 == 391.0 == '391'."""
    if a is None or b is None:
        return False
    diff = abs(a - b)
    scale = max(Decimal(1), abs(a), abs(b))
    return diff <= Decimal(str(tolerance)) * scale


def _tokens(text):
    """Split text into number / operator / other tokens."""
    out, i = [], 0
    for m in re.finditer(_NUMBER + r"|[A-Za-z]+|[+\-−–*xX×·/÷\\%]|\S", text or ""):
        out.append(m.group(0))
    return out


def _percent_of(tokens, i):
    """'20 % of 50' at position i -> (Decimal('10'), next_index) or (None, i)."""
    if i >= len(tokens):
        return None, i
    if tokens[i].endswith("%") or (i + 1 < len(tokens) and tokens[i + 1] == "%"):
        pct = to_decimal(tokens[i].rstrip("%"))
        j = i + 1 if tokens[i].endswith("%") else i + 2
        if pct is not None and j + 1 < len(tokens) and tokens[j].lower() == "of":
            base, after = _parse_factor(tokens, j + 1)
            if base is not None:
                return (pct / Decimal(100)) * base, after
    return None, i


_ADD_OPS = ("+", "-", "−", "–")
_MUL_OPS = ("*", "x", "X", "×", "·", "/", "÷", "\\")


def _parse_factor(tokens, i):
    """A number, a parenthesised expression, a percentage of something, or a
    negated factor. Returns (value, next_index) or (None, i)."""
    if i >= len(tokens):
        return None, i
    tok = tokens[i]
    if tok in _ADD_OPS:                       # unary sign
        v, j = _parse_factor(tokens, i + 1)
        if v is None:
            return None, i
        return (-v if tok in ("-", "−", "–") else v), j
    if tok == "(":
        v, j = _parse_expression(tokens, i + 1)
        if v is not None and j < len(tokens) and tokens[j] == ")":
            return v, j + 1
        return None, i
    pct, j = _percent_of(tokens, i)
    if pct is not None:
        return pct, j
    d = to_decimal(tok)
    return (None, i) if d is None else (d, i + 1)


def _parse_term(tokens, i):
    value, i = _parse_factor(tokens, i)
    if value is None:
        return None, i
    while i < len(tokens) and tokens[i] in _MUL_OPS:
        rhs, j = _parse_factor(tokens, i + 1)
        if rhs is None:
            break
        if tokens[i] in ("/", "÷", "\\"):
            if rhs == 0:
                break
            value = value / rhs
        else:
            value = value * rhs
        i = j
    return value, i


def _parse_expression(tokens, i):
    """Add and subtract terms; each term multiplies and divides factors. This is the
    precedence that arithmetic actually has, so 2 + 3 * 4 is 14 and not 20."""
    value, i = _parse_term(tokens, i)
    if value is None:
        return None, i
    while i < len(tokens) and tokens[i] in _ADD_OPS:
        rhs, j = _parse_term(tokens, i + 1)
        if rhs is None:
            break
        value = value + rhs if tokens[i] == "+" else value - rhs
        i = j
    return value, i


def _has_operator(tokens):
    return any(t in _ADD_OPS or t in _MUL_OPS or t == "%" or t in ("(", ")") for t in tokens)


def expressions_in(text):
    """Arithmetic expressions in text, as (source, value), in order.

    Precedence is real precedence, parentheses included: 2 + 3 * 4 is 14, and
    (2 + 3) * 4 is 20. A run is only an expression when it contains an operator.
    """
    found = []
    tokens = _tokens(text)
    i = 0
    while i < len(tokens):
        value, j = _parse_expression(tokens, i)
        if value is not None and j > i and _has_operator(tokens[i:j]):
            found.append((" ".join(tokens[i:j]), value))
            i = j
            continue
        i += 1
    return found


def equations_in(text):
    """'A op B = C' claims in text as (source, computed, stated)."""
    out = []
    tokens = _tokens(text)
    for idx, tok in enumerate(tokens):
        if tok != "=" or idx + 1 >= len(tokens):
            continue
        stated = to_decimal(tokens[idx + 1])
        if stated is None:
            continue
        # the longest expression that ends exactly at the '=': earliest start wins
        best = None
        for start in range(max(0, idx - 9), idx):
            value, j = _parse_expression(tokens, start)
            if value is not None and j == idx and _has_operator(tokens[start:j]):
                best = (" ".join(tokens[start:j]), value)
                break
        if best is not None:
            out.append((best[0], best[1], stated))
    return out


def check_arithmetic(payload, answer, expression=None, tolerance=1e-9):
    """(passed, reasons) for an arithmetic task."""
    expected = []
    if expression:
        expected = [(expression, v) for _, v in expressions_in(str(expression))]
        if not expected:
            return False, ["the acceptance expression %r contains no arithmetic to check" % (expression,)]
    else:
        expected = expressions_in(str(payload or ""))
    if not expected:
        return False, ["no arithmetic in the payload to check the answer against"]

    reasons = []
    for src, computed, stated in equations_in(answer):
        if not close(computed, stated, tolerance):
            reasons.append("the answer states %s = %s, but %s = %s"
                           % (src, _fmt(stated), src, _fmt(computed)))
    if reasons:
        return False, reasons

    stated_numbers = numbers_in(answer)
    if not stated_numbers:
        return False, ["the answer states no number, so nothing about its arithmetic can be true"]
    for value, computed in expected:
        if any(close(n, computed, tolerance) for n in stated_numbers):
            return True, ["the answer's value matches %s = %s" % (value, _fmt(computed))]
    return False, ["the answer states %s, but %s = %s"
                   % (", ".join(_fmt(n) for n in stated_numbers[:4]),
                      expected[0][0], _fmt(expected[0][1]))]


def check_reference(answer, facts, window=60, tolerance=1e-9):
    """(passed, reasons) for a task with reference facts (historical or factual)."""
    if not facts:
        return False, ["no reference facts were supplied, so nothing can be checked"]
    text = str(answer or "")
    reasons = []
    checked = 0
    for name, accepted in facts.items():
        accepted_list = accepted if isinstance(accepted, (list, tuple)) else [accepted]
        accepted_nums = [n for n in (to_decimal(a) for a in accepted_list) if n is not None]
        for m in re.finditer(re.escape(str(name)), text, re.IGNORECASE):
            near = text[max(0, m.start() - window):m.end() + window]
            stated = [n for n in numbers_in(near) if n not in accepted_nums]
            # the fact's own numbers are not claims against it
            stated = [n for n in stated if not any(close(n, a, tolerance) for a in accepted_nums)]
            if stated and accepted_nums:
                checked += 1
                reasons.append("the answer gives %s for %r, the reference says %s"
                               % (_fmt(stated[0]), name, ", ".join(_fmt(a) for a in accepted_nums)))
    if reasons:
        return False, reasons
    if checked:
        return True, ["%d reference fact(s) checked" % checked]
    return True, ["no reference fact was contradicted by the answer"]


def _payload_values(payload):
    """Numbers in the payload, and the numbers they compute to.

    Two kinds of support, because an answer can state a number in two ways:
    * extracted - the number is in the payload, so it must match one of these;
    * computed  - the number is the result of an operation on payload numbers,
                  which is checked by trying the operation, not by trusting the
                  answer's own arithmetic.
    """
    text = str(payload or "")
    direct = numbers_in(text)
    derived = [v for _, v in expressions_in(text)]
    if len(direct) <= MAX_PAIRWISE_NUMBERS:
        for a in direct:
            for b in direct:
                derived.extend([a + b, a - b, a * b])
                if b != 0:
                    derived.append(a / b)
    return direct, derived


MAX_PAIRWISE_NUMBERS = 64


def check_claims(answer, payload, facts=None, tolerance=1e-9):
    """(passed, reasons): every number the answer asserts must be supported.

    A number is supported when it is in the payload (extracted) or when it is the
    result of an operation on payload numbers (computed), so a correct derived
    answer passes and an invented one still fails.
    """
    supported_direct, supported_derived = _payload_values(payload)
    for accepted in (facts or {}).values():
        for a in (accepted if isinstance(accepted, (list, tuple)) else [accepted]):
            d = to_decimal(a)
            if d is not None:
                supported_direct.append(d)
    asserted = numbers_in(answer)
    if not asserted:
        return True, ["the answer asserts no number"]
    extracted, computed, unsupported = [], [], []
    for n in asserted:
        if any(close(n, s, tolerance) for s in supported_direct):
            extracted.append(n)
        elif any(close(n, s, tolerance) for s in supported_derived):
            computed.append(n)
        else:
            unsupported.append(n)
    if unsupported:
        return False, ["the answer asserts %s, which is neither in the payload nor a "
                       "result of an operation on the payload's numbers"
                       % ", ".join(_fmt(n) for n in unsupported[:4])]
    return True, ["%d number(s) extracted from the payload, %d computed from it"
                  % (len(extracted), len(computed))]


def _fmt(d):
    """A Decimal as the shortest exact-looking text: 391 not 391.00."""
    if d is None:
        return "?"
    d = d.normalize()
    if d == d.to_integral_value():
        return str(d.quantize(Decimal(1)))
    return format(d, "f").rstrip("0").rstrip(".")


KINDS = ("arithmetic", "reference", "claims", "none")
