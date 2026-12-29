"""The names a dock allows for the stages and results of its cache, the
things it holds, and run records and their files."""

import re

NAME_CHARACTERS = "A-Za-z0-9._-"  # what a name may hold, as a regular expression class
NAME = re.compile(f"[{NAME_CHARACTERS}]+")
PLAIN_NAME = "[A-Za-z0-9_-][A-Za-z0-9._-]*"  # a name as openapi.yaml gives it: NAME, not starting with '.'
KEY = re.compile(f"{PLAIN_NAME}(/{PLAIN_NAME})*")
SHA256 = re.compile("[0-9a-f]{64}")
