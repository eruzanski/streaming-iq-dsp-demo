# Security policy

This repository is a synthetic demonstration and must not contain employer, customer, government,
controlled, proprietary, or sensitive information.

## Reporting a vulnerability

Do not open a public issue for a suspected credential or security vulnerability. Use GitHub's private
security-advisory feature for the repository owner.

## Repository hygiene

Before every push:

```bash
make check
python -m pip_audit

git grep -nEi '(token|password|secret|api[_-]?key|internal[.-]|company[.-])'
```

The grep command is a review aid, not proof that the repository is free of secrets. Enable GitHub
secret scanning and push protection after creating the public repository.
