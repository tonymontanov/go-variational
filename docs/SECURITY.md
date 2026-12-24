# Security: go-variational

- The SDK is read-only and requires no credentials. Do not add trading, signing, credential handling or browser-only routes to this client.
- Keep secrets, private paths, internal project references and account data out of public files, fixtures, logs and reports.
- Use local fixtures; never contact live services from routine tests. The live integration test is separate and publication, tagging, committing and pushing require explicit authorization.
- Preserve the module path and public signatures unless the task specifically changes them.
- Report suspected leaks or vulnerabilities to the repository operator; do not disclose them outside the private workspace.
