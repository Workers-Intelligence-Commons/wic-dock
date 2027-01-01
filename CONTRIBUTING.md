# Contributing

Open an issue for a bug or an idea. For a security problem, use the
repository's **Security** tab, **Report a vulnerability**, and never post
personal details in a public issue.

## Every commit: sign off (DCO)

Every commit carries a `Signed-off-by` line with your name and email, added
by `git commit -s`. By it you certify the
[Developer Certificate of Origin](https://developercertificate.org/): you
have the right to submit the change under the project's license.

## Checks

```sh
uv run pytest -n 4 -m "not long and not docker"
```

CI runs them on every push and pull request, and with them the tests marked
`long` and `docker`, which `README.md` says how to run.

CI also compares `openapi.yaml` with the one of the last tag,
and fails when `/v1/` lost something its callers may use.
