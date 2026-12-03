# Linux collector fixtures

The proc files use WSL Ubuntu and Linux cgroup counter formats, with shortened
device lists, addresses, paths and counters for deterministic samples. The
collector integration tests copy the snapshot to a temporary root and advance
cumulative kernel counters at a known interval. Cgroup v1 and v2 controller
files and process directories are populated in the tests.
