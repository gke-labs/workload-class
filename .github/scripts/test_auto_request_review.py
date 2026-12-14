#!/usr/bin/env python3
"""Unit tests for auto_request_review.py."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest
from unittest import mock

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

  def test_does_not_match_keyword_inside_larger_word(self):
    got = arr.select_reviewers(
        configured=["aprajitaarora13", "orizabal"],
        author="someone-else",
        already_requested=set(),
        already_reviewed=set(),
        title="fix: stop wiping safe-to-evict annotations",
        ignored_keywords=["DO NOT REVIEW", "WIP"],
    )
    self.assertEqual(got, ["aprajitaarora13", "orizabal"])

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


class MainTest(unittest.TestCase):

  def setUp(self):
    self.config_path = str(
        Path(__file__).resolve().parents[1] / "auto-request-review.yml"
    )

  def test_posts_remaining_reviewers(self):
    pr = {
        "draft": False,
        "title": "feat: add check",
        "user": {"login": "aprajitaarora13"},
        "requested_reviewers": [],
    }
    with mock.patch.object(arr, "gh_api", side_effect=[pr, [], {}]) as m:
      rc = arr.main(
          ["--repo", "gke-labs/workload-class", "--pr", "99", "--config", self.config_path]
      )
    self.assertEqual(rc, 0)
    self.assertEqual(m.call_count, 3)
    m.assert_called_with(
        "repos/gke-labs/workload-class/pulls/99/requested_reviewers",
        method="POST",
        payload={"reviewers": ["orizabal"]},
    )

  def test_skips_draft_and_existing_reviewers(self):
    draft_pr = {"draft": True, "title": "feat: wip", "user": {"login": "ext"}}
    with mock.patch.object(arr, "gh_api", return_value=draft_pr) as m:
      self.assertEqual(
          arr.main(["--repo", "o/r", "--pr", "1", "--config", self.config_path]),
          0,
      )
      self.assertEqual(m.call_count, 1)

    covered_pr = {
        "draft": False,
        "title": "fix: bug",
        "user": {"login": "ext"},
        "requested_reviewers": [{"login": "aprajitaarora13"}],
    }
    reviews = [{"user": {"login": "orizabal"}}]
    with mock.patch.object(
        arr, "gh_api", side_effect=[covered_pr, reviews]
    ) as m:
      self.assertEqual(
          arr.main(["--repo", "o/r", "--pr", "2", "--config", self.config_path]),
          0,
      )
      self.assertEqual(m.call_count, 2)


if __name__ == "__main__":
  unittest.main()
