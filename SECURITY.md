# Security policy

MageML is a fork of Mage, with its own maintainers and releases. This policy is for MageML: the
repository `jospablo777/mage-ml` and the packages it publishes (`mage-ml`, `mageml-engine`,
`mageml-cli`, `column-atlas-native`). Report a problem of the original Mage to its own project.

## Report a vulnerability

Open an [issue](https://github.com/jospablo777/mage-ml/issues/new) that says you found a security
problem and names the part it is in, such as the server, an exported service or a package. Leave
out the details, the steps and any proof: issues are public. The maintainer answers with a
private place to send them.

What helps there:

- The MageML version (`mage --version`), and how it is installed and deployed.
- The steps to reproduce it, and what someone could do with it.
- Logs or a proof of concept, without other people's data.

Please keep the problem private until a release fixes it, and test only on your own
installation.

## Supported versions

Fixes go into the next release. Upgrade to the latest one before you report: the
[release notes](docs/development/release-notes.md) say what each fixed.

## Known vulnerabilities in dependencies

A workflow audits the locked Python, Rust and JavaScript packages every day. An advisory it
already found is in the runs of
[Dependency audit](https://github.com/jospablo777/mage-ml/actions).
