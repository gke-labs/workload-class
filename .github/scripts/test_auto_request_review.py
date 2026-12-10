#!/usr/bin/env python3
"""Unit tests for auto_request_review.py."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import auto_request_review as arr


class ParseConfigTest(unittest.TestCase):

  def test_parses_reviewers_and_ignored_keywords(self):
    config = """
    # Default reviewers
    reviewers:
      - aprajitaarora13  # maintainer
      - "orizabal"

    ignored_keywords:
      - DO NOT REVIEW
      - 'WIP'
    """
    reviewers, keywords = arr.parse_config(config)
    self.assertEqual(reviewers, ["aprajitaarora13", "orizabal"])
    self.assertEqual(keywords, ["DO NOT REVIEW", "WIP"])

  def test_parses_checked_in_config(self):
    config_path = Path(__file__).resolve().parents[1] / "auto-request-review.yml"
    reviewers, keywords = arr.parse_config(
        config_path.read_text(encoding="utf-8")
    )
    self.assertEqual(reviewers, ["aprajitaarora13", "orizabal"])
    self.assertIn("DO NOT REVIEW", keywords)


class SelectReviewersTest(unittest.TestCase):

  def test_excludes_author_case_insensitively(self):
    got = arr.select_reviewers(
        configured=["aprajitaarora13", "orizabal"],
        author="AprajitaArora13",
        already_requested=set(),
        already_reviewed=set(),
        title="feat: add policy check",
        ignored_keywords=["DO NOT REVIEW"],
    )
    self.assertEqual(got, ["orizabal"])

  def test_excludes_already_requested_and_reviewed(self):
    got = arr.select_reviewers(
        configured=["aprajitaarora13", "orizabal", "extra"],
        author="someone-else",
        already_requested={"aprajitaarora13"},
        already_reviewed={"orizabal"},
        title="fix: handle conflict",
        ignored_keywords=["DO NOT REVIEW"],
    )
    self.assertEqual(got, ["extra"])

  def test_skips_when_title_has_ignored_keyword(self):
    got = arr.select_reviewers(
        configured=["aprajitaarora13", "orizabal"],
        author="someone-else",
        already_requested=set(),
        already_reviewed=set(),
        title="[do not review] experimental draft",
        ignored_keywords=["DO NOT REVIEW", "WIP"],
    )
    self.assertEqual(got, [])

  def test_deduplicates_configured_reviewers(self):
    got = arr.select_reviewers(
        configured=["orizabal", "ORIZABAL", "aprajitaarora13"],
        author="external",
        already_requested=set(),
        already_reviewed=set(),
        title="docs: clarify guide",
        ignored_keywords=[],
    )
    self.assertEqual(got, ["orizabal", "aprajitaarora13"])


if __name__ == "__main__":
  unittest.main()
