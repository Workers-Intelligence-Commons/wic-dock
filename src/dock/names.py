"""The names a dock allows, as openapi.yaml gives them."""

import re

PLAIN_NAME = "[A-Za-z0-9_-][A-Za-z0-9._-]*"  # the pattern of a name
NAME = re.compile(PLAIN_NAME)
KEY = re.compile(f"{PLAIN_NAME}(/{PLAIN_NAME})*")
SHA256 = re.compile("[0-9a-f]{64}")
