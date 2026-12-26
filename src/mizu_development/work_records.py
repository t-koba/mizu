"""Shared identifiers for the work history and its receipt results."""
import re

MAX_REVISIONS = 256
MESSAGE_ID = re.compile(r"[0-9a-f]{32}\Z")
ITEM_ID = re.compile(r"wi_[0-9a-f]{32}\Z")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
