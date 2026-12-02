# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

"""Pure transformation helpers that turn Phabricator ORM rows into ETL output.

Everything in this module is side-effect free and importable without a
database connection or environment variables, which makes it directly
unit-testable. Functions that actually query the database live in
`phabricator_etl.stats`.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from enum import IntEnum
from typing import Any


class PhabricatorEdgeConstant(IntEnum):
    """Phabricator `edge.type` constants used to walk project/dependency graphs."""

    DEPENDS_ON = 5
    DEPENDED_ON = 6
    OBJECT_HAS_PROJECT = 41
    PROJECT_HAS_MEMBER = 13


def convert_value_to_string(value: Any) -> str:
    """Coerce a transaction value to a string for a STRING field.

    If the passed value is a boolean, then we convert it to `"1"` or
    `"0"`. Otherwise we return its string form.
    """
    if isinstance(value, bool):
        # `"1"` for `True`, `"0"` for `False`.
        return str(int(value))

    return str(value)


def transform_changeset_dict(
    changeset: Any,
    revision_id: int,
    diff_id: int,
) -> dict:
    """Build the output dict for a single changeset row."""
    return {
        "revision_id": revision_id,
        "diff_id": diff_id,
        "changeset_id": changeset.id,
        "lines_added": changeset.addLines,
        "lines_removed": changeset.delLines,
        "filename": changeset.filename.decode("utf-8"),
    }


def transform_comment_dict(
    comment: Any,
    revision_id: int,
    diff_id: int | None,
    author_email: str | None,
    author_username: str | None,
) -> dict:
    """Build the output dict for a single comment row.

    Parses the JSON-encoded `attributes` field to detect whether the
    comment is an inline suggestion. A malformed `attributes` field
    raises `json.JSONDecodeError` (preserving prior behavior).
    """
    attributes = json.loads(comment.attributes)
    is_suggestion = (
        "inline.state.initial" in attributes
        and attributes["inline.state.initial"].get("hassuggestion") == "true"
    )

    return {
        "revision_id": revision_id,
        "diff_id": diff_id,
        "changeset_id": comment.changesetID,
        "comment_id": comment.id,
        "author_email": author_email,
        "author_username": author_username,
        "date_created": comment.dateCreated,
        "character_count": len(comment.content),
        "is_suggestion": is_suggestion,
    }


def transform_transaction_dict(
    transaction: Any,
    revision_id: int,
    author_email: str | None,
    author_username: str | None,
) -> dict:
    """Build the output dict for a single transaction row."""
    return {
        "revision_id": revision_id,
        "transaction_id": transaction.id,
        "transaction_type": transaction.transactionType,
        "author_email": author_email,
        "author_username": author_username,
        "date_created": transaction.dateCreated,
        "old_value": convert_value_to_string(transaction.oldValue),
        "new_value": convert_value_to_string(transaction.newValue),
    }


def should_include_diff(diff: Any) -> bool:
    """Return `True` if a diff should be emitted as part of the diffs table.

    Two kinds of diffs are skipped:
    - diffs created via the `"commit"` method, which represent landings
      rather than user-uploaded revisions (their `dateCreated` feeds
      `latest_landed_date` instead),
    - diffs whose author PHID is a `PHID-RIDT-*` repository identity,
      which are bookkeeping artifacts and not real reviewer activity.
    """
    if diff.creationMethod == "commit":
        return False
    return not diff.authorPHID.startswith(b"PHID-RIDT-")


def latest_landed_date(diffs: Iterable[Any]) -> int | None:
    """Return the latest `dateCreated` among diffs created via `"commit"`.

    Returns `None` when no commit diffs are present.
    """
    commit_dates = [
        diff.dateCreated for diff in diffs if diff.creationMethod == "commit"
    ]
    return max(commit_dates) if commit_dates else None


def transform_review_dict(
    review: Any,
    revision_id: int,
    reviewer_username: str | None,
    reviewer_email: str | None,
    is_group: bool,
    last_action_diff_id: int | None,
    last_comment_diff_id: int | None,
) -> dict:
    """Build the output dict for a single review row."""
    return {
        "revision_id": revision_id,
        "review_id": review.id,
        "reviewer_username": reviewer_username,
        "reviewer_email": reviewer_email,
        "is_group": is_group,
        "date_created": review.dateCreated,
        "date_modified": review.dateModified,
        "status": review.reviewerStatus,
        "last_action_diff_id": last_action_diff_id,
        "last_comment_diff_id": last_comment_diff_id,
    }


def latest_approved_date(reviews: Iterable[Any]) -> int | None:
    """Return the latest `dateModified` among reviews with status `"accepted"`.

    Returns `None` when no accepted reviews are present.
    """
    accepted_dates = [
        review.dateModified for review in reviews if review.reviewerStatus == "accepted"
    ]
    return max(accepted_dates) if accepted_dates else None


def parse_repository_details(target_repo: Any | None) -> dict:
    """Return the parsed `details` JSON for a repository, or `{}`.

    Returns an empty dict when the repository is missing or has no
    `details` payload.
    """
    if not target_repo or not target_repo.details:
        return {}
    return json.loads(target_repo.details)


def is_membership_edge_transaction(metadata: str | None) -> bool:
    """Return `True` for a `core:edge` transaction that changes membership.

    Project `core:edge` transactions span every edge kind; the affected kind
    is recorded as `edge:type` in the transaction's JSON `metadata`. Only
    `PROJECT_HAS_MEMBER` edges represent membership changes. Returns `False`
    when metadata is missing or names a different edge type.
    """
    if not metadata:
        return False
    try:
        parsed = json.loads(metadata)
    except (TypeError, json.JSONDecodeError):
        return False
    if not isinstance(parsed, dict):
        return False
    edge_type = parsed.get("edge:type")
    try:
        edge_type_int = int(edge_type)
    except (TypeError, ValueError):
        return False
    return edge_type_int == PhabricatorEdgeConstant.PROJECT_HAS_MEMBER.value


def parse_edge_member_phids(value: str | None) -> set[str]:
    """Return the set of member PHIDs in a `core:edge` value snapshot.

    Phabricator stores edge snapshots as a JSON object keyed by destination
    PHID, but older transactions may use a JSON list of PHIDs. Returns an
    empty set for `None`, an empty string, JSON `null`, or any other
    unexpected JSON shape.
    """
    if not value:
        return set()

    try:
        parsed = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return set()

    if isinstance(parsed, dict):
        return {key for key in parsed if isinstance(key, str)}
    if isinstance(parsed, list):
        return {phid for phid in parsed if isinstance(phid, str)}
    return set()


def decode_name_transaction_value(value: str | None) -> list[str]:
    """Decode a `project:name` transaction value into a list of strings.

    Returns `[]` for `None`, an empty string, JSON `null`, or a non-string
    JSON value; otherwise a single-element list holding the decoded name.
    """
    if not value:
        return []
    try:
        decoded = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return []
    return [decoded] if isinstance(decoded, str) else []


def transform_project_transaction_dict(
    transaction: Any,
    project_id: int | None,
    project_name: str | None,
    author_email: str | None,
    author_username: str | None,
    old_value: list[str],
    new_value: list[str],
) -> dict:
    """Build the output dict for a single project transaction row.

    Value resolution (member PHID -> username, name decoding) happens in the
    caller; this helper only assembles the row from already-resolved fields.
    """
    return {
        "project_id": project_id,
        "project_name": project_name,
        "transaction_id": transaction.id,
        "author_email": author_email,
        "author_username": author_username,
        "date_created": transaction.dateCreated,
        "transaction_type": transaction.transactionType,
        "old_value": old_value,
        "new_value": new_value,
    }


# The revision property holding a revision's latest AI change request and approval.
AI_CHANGE_PROPERTY = "mozilla.ai-change"

# Keys of an AI change request kept in the transactions table. The free-text
# `summary` and `details` can hold a diff, so they are left out.
AI_CHANGE_REQUEST_KEYS = ("kind", "changeDiffID", "baseDiffID", "confidence")


def parse_ai_change(properties: str | bytes | None) -> dict:
    """Return the AI change stored in a revision's `properties` JSON, or `{}`."""
    if not properties:
        return {}
    try:
        parsed = json.loads(properties)
    except (TypeError, json.JSONDecodeError):
        return {}
    if not isinstance(parsed, dict):
        return {}
    ai_change = parsed.get(AI_CHANGE_PROPERTY)
    return ai_change if isinstance(ai_change, dict) else {}


def ai_change_status(ai_change: dict, active_diff_phid: str | bytes | None) -> str:
    """Return the status of an AI change, matching Phabricator's `getStatus()`.

    A change is `lapsed` when the revision has a newer diff than the one holding
    the change, since normal review covers the update.
    """
    if not ai_change:
        return "none"

    if isinstance(active_diff_phid, bytes):
        active_diff_phid = active_diff_phid.decode("utf-8")
    if active_diff_phid != ai_change.get("changeDiffPHID"):
        return "lapsed"

    if ai_change.get("approverPHID"):
        return "approved"

    return "pending"


def transform_ai_change_dict(
    ai_change: dict,
    active_diff_phid: str | bytes | None,
    requester_username: str | None,
    approver_username: str | None,
    approver_email: str | None,
) -> dict:
    """Build the AI change columns of a revision row.

    User lookups happen in the caller; this helper only assembles the columns.
    """
    return {
        "ai_change_status": ai_change_status(ai_change, active_diff_phid),
        "ai_change_kind": ai_change.get("kind"),
        "ai_change_confidence": ai_change.get("confidence"),
        "ai_change_diff_id": ai_change.get("changeDiffID"),
        "ai_change_base_diff_id": ai_change.get("baseDiffID"),
        "ai_change_requester_username": requester_username,
        "ai_change_date_requested": ai_change.get("requestEpoch"),
        "ai_change_approver_username": approver_username,
        "ai_change_approver_email": approver_email,
        "ai_change_date_approved": ai_change.get("approvalEpoch"),
    }


def compact_ai_change_request_value(value: str | None) -> str:
    """Return an AI change request transaction value with only `AI_CHANGE_REQUEST_KEYS`.

    Returns `""` when the value is missing or isn't a JSON object.
    """
    if not value:
        return ""
    try:
        request = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return ""
    if not isinstance(request, dict):
        return ""
    return json.dumps({key: request.get(key) for key in AI_CHANGE_REQUEST_KEYS})


def compact_ai_change_request_row(
    row: dict, old_value: str | None, new_value: str | None
) -> dict:
    """Return a transaction row with its AI change request values compacted.

    Phabricator records `null` as the old value of a request today, so `old_value`
    is only replaced when it holds a request, in case that ever changes.
    """
    compacted_old_value = compact_ai_change_request_value(old_value)
    return {
        **row,
        "old_value": compacted_old_value or row["old_value"],
        "new_value": compact_ai_change_request_value(new_value),
    }
