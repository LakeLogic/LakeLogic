# Security Policy

## Reporting a security problem

Please do not open a public GitHub issue for a security problem.

Email **support@lakelogic.io** with "Security" in the subject line. Include:

- the LakeLogic version, your Python version and the engine you use (Polars, DuckDB or Spark)
- what you found and what it could allow
- the steps to reproduce it, using made up data

Do not send real data, passwords or keys.

We reply within one business day. We will confirm whether we can reproduce the problem, and tell you when a fix is released. Please give us the chance to release a fix before you share the details publicly.

## Supported versions

Security fixes go into the latest release on [PyPI](https://pypi.org/project/lakelogic/). To get them, upgrade:

```bash
pip install --upgrade lakelogic
```

Changes in each release are listed in the [change log](CHANGELOG.md).
