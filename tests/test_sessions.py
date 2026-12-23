"""Tests for the seven sessions: what staff open must run, grade itself, and give the Facilitator Guide's numbers.

    pytest -q tests/test_sessions.py        (from the repo's root, about 6 minutes; session 5 needs Java 17)

GitHub runs it on every push (.github/workflows/course-ci.yml).

Covered here:
  - each session's notebook, run top to bottom in a real kernel twice: as delivered (no cell fails, and every
    exercise asks for an answer) and with its answer key filled in (every exercise passes);
  - the Trust Test (session 1 against session 4), number for number.
"""
import re
from pathlib import Path

import nbformat
import pytest
from nbclient import NotebookClient

from lnl import cleaning, config, conversions, dates, env, pipeline, trust

ROOT = Path(__file__).resolve().parents[1]
EXERCISES = {   # session: how many exercises grade themselves (6 and 7 score searches instead, so they have none)
    "01_meet_the_mess": 3, "02_cleansing": 4, "03_dates": 3, "04_types_and_payoff": 4,
    "05_pyspark": 2, "06_text_finding_good": 0, "07_text_meaning": 0,
}
TRUST_TEST = {   # question: (as loaded in session 1, cleansed and typed in session 4)
    "Q1": ("1536", "2991"), "Q2": ("19", "3"), "Q3": ("0", "3"), "Q4": ("'\\t '", "1999-11-02"),
    "Q5": ("False", "True"), "Q6": ("can't compute (dates are text)", "39.0"), "Q7": ("5635", "14194"),
    "Q8": ("5168", "6878"),
}
ASSIGNED = re.compile(r"^(\s*)([A-Za-z_]\w*)\s*=\s*(.*)$")


@pytest.fixture(scope="module", autouse=True)
def course_data():
    """The course's files, built once before any notebook needs them."""
    env.generate()


def answers(nb) -> dict:
    """{name: its line} from the notebook's answer key: the first assignment to each name in a fenced block."""
    out = {}
    for cell in nb.cells:
        if cell.cell_type == "markdown" and re.search("answer key", cell.source, re.I):
            for block in re.findall(r"```(?:python)?\n(.*?)```", cell.source, re.S):
                for line in block.split("\n"):
                    if found := ASSIGNED.match(line):
                        out.setdefault(found.group(2), line.strip())
    return out


def fill(nb) -> int:
    """Put the answer key into the notebook's blanks, in place; returns how many were filled."""
    given, filled = answers(nb), 0
    for cell in nb.cells:
        if cell.cell_type != "code":
            continue
        lines = cell.source.split("\n")
        for i, line in enumerate(lines):
            found = ASSIGNED.match(line)
            if "___" in line and found and found.group(2) in given:
                lines[i] = found.group(1) + given[found.group(2)]
                filled += 1
        cell.source = "\n".join(lines)
    return filled


def printed(nb, path) -> str:
    """Run the notebook in its own folder (a failing cell fails the test) and return everything it printed."""
    NotebookClient(nb, timeout=900, kernel_name="python3", resources={"metadata": {"path": str(path.parent)}}).execute()
    return "\n".join(o.get("text", "") for c in nb.cells if c.cell_type == "code" for o in c.outputs
                     if o.output_type == "stream")


def notebook(session):
    """(the session's notebook, its path)."""
    path = ROOT / "notebooks" / f"{session}.ipynb"
    return nbformat.read(path, as_version=4), path


def test_every_session_is_here():
    """The seven sessions, no more and no fewer, so a new or renamed notebook can't go untested."""
    assert sorted(p.stem for p in (ROOT / "notebooks").glob("0*.ipynb")) == sorted(EXERCISES)


@pytest.mark.parametrize("session", EXERCISES)
def test_the_session_runs_as_delivered(session):
    """Run All on the notebook staff open: no cell fails, nothing is marked wrong, every exercise asks."""
    text = printed(*notebook(session))
    assert text.count("✏️") == EXERCISES[session] and "❌" not in text


@pytest.mark.parametrize("session", [s for s, n in EXERCISES.items() if n])
def test_the_answer_key_passes_every_exercise(session):
    """With its own answer key filled in, the notebook marks every exercise right."""
    nb, path = notebook(session)
    assert fill(nb) >= EXERCISES[session]
    text = printed(nb, path)
    assert text.count("✅") >= EXERCISES[session] and "✏️" not in text and "❌" not in text


@pytest.mark.skipif((config.ROWS, config.SEED) != (100_000, 2026), reason="the numbers are for the default data")
def test_the_trust_test_gives_the_guides_numbers():
    """Session 1's wrong answers and session 4's right ones, as the Facilitator Guide quotes them."""
    typed = conversions.session4(dates.session3(cleaning.session2(pipeline.load_raw())))
    card = trust.scorecard(trust.naive_answers(pipeline.load_naive()), trust.typed_answers(typed))
    assert {q: (row["Session 1 (as loaded)"], row["Session 4 (cleansed + typed)"])
            for q, row in card.iterrows()} == TRUST_TEST
