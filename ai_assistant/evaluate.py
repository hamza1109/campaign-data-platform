"""Measure how often the text-to-SQL assistant gets the right answer.

For each question in eval_questions.yml, run the hand-written reference query and
the assistant's query, and compare the results:
- same number of rows
- every value of each reference row appears in a matching assistant row
  (numbers may differ by 1%, text is compared case-insensitively)
Extra columns in the assistant's answer are allowed.

Usage:
    uv run --env-file .env python -m ai_assistant.evaluate
"""

from __future__ import annotations

import math
from pathlib import Path

import yaml

from .ask import ask, run_sql, schema_description, workspace

QUESTIONS = Path(__file__).with_name("eval_questions.yml")


def same_value(expected: str | None, actual: str | None) -> bool:
    if expected is None or actual is None:
        return expected == actual
    try:
        e, a = float(expected), float(actual)
        return math.isclose(e, a, rel_tol=0.01, abs_tol=1e-6)
    except ValueError:
        return expected.strip().lower() == actual.strip().lower()


def row_matches(expected_row: list, actual_row: list) -> bool:
    """Every expected value appears somewhere in the actual row."""
    remaining = list(actual_row)
    for value in expected_row:
        for i, candidate in enumerate(remaining):
            if same_value(value, candidate):
                del remaining[i]
                break
        else:
            return False
    return True


def results_match(expected: list[list], actual: list[list]) -> bool:
    if len(expected) != len(actual):
        return False
    unmatched = list(actual)
    for row in expected:
        for i, candidate in enumerate(unmatched):
            if row_matches(row, candidate):
                del unmatched[i]
                break
        else:
            return False
    return True


def main() -> None:
    w = workspace()
    schema = schema_description(w)
    cases = yaml.safe_load(QUESTIONS.read_text())
    passed = 0
    self_corrected = 0

    for n, case in enumerate(cases, start=1):
        _, expected = run_sql(w, case["reference_sql"])
        answer = ask(case["question"], w=w, schema=schema, explain_answer=False)
        ok = results_match(expected, answer.rows)
        passed += ok
        self_corrected += ok and answer.attempts > 1
        print(f"{'PASS' if ok else 'FAIL'}  {n}. {case['question']}")
        if not ok:
            print(f"      expected: {expected[:5]}")
            print(f"      got:      {answer.rows[:5]}")
            print(f"      sql:      {' '.join(answer.sql.split())[:300]}")
            if answer.errors:
                print(f"      errors:   {answer.errors[-1][:200]}")

    print(f"\nAccuracy: {passed}/{len(cases)} = {passed / len(cases):.0%}"
          f"  (self-corrected after an SQL error: {self_corrected})")


if __name__ == "__main__":
    main()
