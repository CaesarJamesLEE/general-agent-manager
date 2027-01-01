# Decision 0001. Keep the bootstrap offline

For revision 2027-01-01, use Python 3.11+ standard-library TOML and CSV
parsers and graph checks. A non-root image runs the same entry point. This
keeps local validation independent of model credentials and installations.
The trade-off is a minimum interpreter version and a separate container
check on a Docker host. Static evidence cannot establish runtime behavior.
