# Contributing Guide

Thanks for your interest in improving this multi-protocol chat demo! The guidelines below help keep contributions consistent and easy to review.

## Getting Started

1. **Fork & clone** the repository, then create a feature branch:
   ```bash
   git checkout -b feature/my-change
   ```
2. **Create a virtual environment** and install dependencies:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   pip install -r requirements-dev.txt
   ```
3. **Run the server and sample clients** to verify the baseline behaviour before modifying anything.

## Coding Standards

- Follow the existing code style (PEP 8 / Ruff defaults). Run `ruff format .` and `ruff check .` before committing.
- Keep functions short and focused; prefer descriptive naming over comments unless behaviour is non-obvious.
- When touching protobuf schemas, regenerate `proto/message_pb2.py` and commit the generated file.
- Include tests or scripts (even light smoke tests) that demonstrate the change whenever possible.

## Commit & PR Process

- Write clear, present-tense commit messages: `Add protobuf resend path for missing ACKs`.
- Squash noisy fix-up commits before opening a PR.
- Update documentation if behaviour, configuration, or interfaces change.
- Link related issues in the PR description and summarise the change, testing performed, and potential impacts.

## Reporting Issues

When filing an issue, please provide:

- Expected vs. actual behaviour
- Steps to reproduce (commands, sample payloads, etc.)
- Environment details (`python --version`, OS, any virtualisation)
- Relevant logs or stack traces (trim to the essential lines)

## Code of Conduct

Participation in this project is governed by the [Code of Conduct](CODE_OF_CONDUCT.md). Please report violations by opening a confidential issue or contacting the maintainers directly.

Thanks again for helping to improve the project! 🚀
