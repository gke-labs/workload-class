#!/usr/bin/env python3
"""Request configured default reviewers on a GitHub pull request."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys


def parse_config(text: str) -> tuple[list[str], list[str]]:
  """Parse reviewers and ignored_keywords lists from the YAML config."""
  reviewers: list[str] = []
  ignored_keywords: list[str] = []
  section: str | None = None

  for raw_line in text.splitlines():
    line = raw_line.split("#", 1)[0].strip()
    if not line:
      continue
    if line == "reviewers:":
      section = "reviewers"
      continue
    if line == "ignored_keywords:":
      section = "ignored_keywords"
      continue
    if not line.startswith("-"):
      if line.endswith(":"):
        section = None
      continue

    value = line[1:].strip().strip("'\"")
    if not value:
      continue
    if section == "reviewers":
      reviewers.append(value)
    elif section == "ignored_keywords":
      ignored_keywords.append(value)

  return reviewers, ignored_keywords


def select_reviewers(
    configured: list[str],
    author: str,
    already_requested: set[str],
    already_reviewed: set[str],
    title: str,
    ignored_keywords: list[str],
) -> list[str]:
  """Return reviewers to request, excluding author, existing, and ignored PRs."""
  if any(
      re.search(rf"\b{re.escape(kw)}\b", title, re.IGNORECASE)
      for kw in ignored_keywords
  ):
    return []

  excluded = {
      login.lower()
      for login in ([author, *already_requested, *already_reviewed])
      if login
  }
  seen: set[str] = set()
  selected: list[str] = []
  for reviewer in configured:
    key = reviewer.lower()
    if key in excluded or key in seen:
      continue
    seen.add(key)
    selected.append(reviewer)
  return selected


def gh_api(
    endpoint: str, method: str = "GET", payload: dict | None = None
) -> object:
  """Call GitHub REST API via the gh CLI without shell interpolation."""
  cmd = ["gh", "api", endpoint]
  stdin_data = None
  if method != "GET":
    cmd.extend(["-X", method])
  if payload is not None:
    cmd.extend(["--input", "-"])
    stdin_data = json.dumps(payload)
  result = subprocess.run(
      cmd,
      input=stdin_data,
      capture_output=True,
      text=True,
      check=True,
  )
  return json.loads(result.stdout) if result.stdout.strip() else {}


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(description=__doc__)
  parser.add_argument("--repo", required=True)
  parser.add_argument("--pr", required=True, type=int)
  parser.add_argument("--config", default=".github/auto-request-review.yml")
  parser.add_argument("--dry-run", action="store_true")
  args = parser.parse_args(argv)

  config_text = Path(args.config).read_text(encoding="utf-8")
  configured, ignored_keywords = parse_config(config_text)

  pr_data = gh_api(f"repos/{args.repo}/pulls/{args.pr}")
  if not isinstance(pr_data, dict):
    raise RuntimeError(f"Unexpected pull request response: {pr_data!r}")

  if pr_data.get("draft"):
    print(f"PR #{args.pr} is a draft; skipping reviewer request.")
    return 0

  author = (pr_data.get("user") or {}).get("login", "")
  title = pr_data.get("title") or ""
  already_requested = {
      u.get("login", "")
      for u in (pr_data.get("requested_reviewers") or [])
      if isinstance(u, dict)
  }

  reviews = gh_api(f"repos/{args.repo}/pulls/{args.pr}/reviews")
  already_reviewed = {
      (r.get("user") or {}).get("login", "")
      for r in (reviews if isinstance(reviews, list) else [])
      if isinstance(r, dict)
  }

  to_request = select_reviewers(
      configured=configured,
      author=author,
      already_requested=already_requested,
      already_reviewed=already_reviewed,
      title=title,
      ignored_keywords=ignored_keywords,
  )
  if not to_request:
    print(f"No new reviewers to request on PR #{args.pr}.")
    return 0

  if args.dry_run:
    print(f"[dry-run] Would request reviewers on PR #{args.pr}: {to_request}")
    return 0

  gh_api(
      f"repos/{args.repo}/pulls/{args.pr}/requested_reviewers",
      method="POST",
      payload={"reviewers": to_request},
  )
  print(f"Requested reviewers on PR #{args.pr}: {', '.join(to_request)}")
  return 0


if __name__ == "__main__":
  sys.exit(main())
