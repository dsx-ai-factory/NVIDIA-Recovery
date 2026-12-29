# Changelog

This file records notable user-facing changes to NVIDIA Recovery.

## Unreleased

### Changed

- Include Advice Operator in Go build, generation, lint, vet, test, and CI checks;
  support explicit image builds and retain its source and standalone chart in
  release source archives.

- Accept external code and documentation contributions with maintainer approval
  of non-maintainer CI heads through NVIDIA copy-pr-bot.
- Make GitHub the sole development and CI authority; retire GitLab configuration.
- Separate public PR checks from optional private Attribution qualification.
- Read the Attribution adapter's CA, client certificate, and key from the
  standard `ca.crt`, `tls.crt`, and `tls.key` Secret keys instead of
  `.ca_cert`, `.cert_file`, and `.key_file`. Set the new `*_secret_key_name`
  values to keep reading other key names.


### Added

- Allow in-cluster scraping of Attribution adapter metrics by default. Use
  `attribution-adapter.networkPolicy.metrics.from` to narrow access, or set it
  to `[]` to close the metrics port.

- NVIDIA open source community health, closed-contribution, governance,
  support, and repository collaboration policies.

NVIDIA Recovery has not yet published a stable OSS release.
