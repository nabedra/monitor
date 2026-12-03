# Linux VM reboot qualification

`boot.yml` is a one-time qualification of monitor revision `abd7421`, retained
with this QA branch and its run as evidence. It is not an evergreen product
gate. It runs only on `nabedra/linux-boot-qualification` pushes or an explicit
workflow dispatch. It does not build, release, or deploy either product. Two
independent GitHub-hosted jobs boot official Ubuntu 24.04 and Amazon Linux 2023
qcow2 images under QEMU with KVM, two vCPUs and 2 GiB RAM.

`boot_inputs.py` pins vendor image URLs and SHA-256 checksums. Monitor is the
static amd64 package from run `47115790629`, revision `abd7421`. Database is
the published-crate 0.4.0 binary from the successful build job in acceptance
run `47113219013`, revision `d5b458c7`; that overall run was cancelled, so its
existence is not acceptance evidence. The downloader checks the repository,
workflow path, run revision, artifact identity and archive digest, then the
extracted binary SHA-256. Expired artifacts fail explicitly; refresh these pins
from an equally verified build rather than silently selecting a newer run.
To reuse the harness for a future revision, update the `INPUTS` records in
`boot_inputs.py` with the intended repository run, revision, workflow path,
artifact ID/name/archive SHA-256 and independently verified binary SHA-256.
Rename the workflow to that qualification revision, preserve the old branch/run
evidence, and invoke it on a separate QA branch (updating its narrow push
trigger) or dispatch it explicitly. Both the downloader and guest runner check
the new pins; passing an arbitrary `--inputs` directory cannot bypass them.

Each job starts its own pinned RustFS container and released OLAP process on
host loopback, with a private TLS CA and random credentials. The guest has
restricted QEMU user networking, an SSH host forward bound to host loopback,
and an SSH reverse forward bound to guest loopback. Guest collection reaches
the real database over HTTPS at `127.0.0.1`; no AWS credentials or account are
used. The TLS tunnel is restored after each reboot. Connection failures during
that brief interval are expected and do not count as a seamless-network claim.

The oracle verifies OS identity, installs the exact packaged binary, records
initial persisted rows, and reboots the guest. The new kernel boot ID must
differ; the unit must be enabled and active, durable sender counters must
advance and additional rows must exist in OLAP. It then stops the service and
reboots again: the third boot ID must differ, the unit must remain disabled and
inactive, and no new rows may appear. Finally `start` must resume writes and
`uninstall --purge` must remove all managed paths. Counter equality is checked
against stored rows after the first stop. Every guest and fixture is disposable.

Missing KVM access, inaccessible images, bad checksums, cloud-init/SSH failures
and failed assertions fail their job and retain available evidence. A successful
container or WSL test cannot substitute for either guest. Reports include raw
boot IDs, OS identity, binary provenance, counter snapshots, database counts,
commands, serial output and service journal. VM disks, binaries, SSH keys, TLS
keys and credential files are outside uploaded paths. These boot checks make no
performance, fleet-capacity, 24-hour sidecar or EC2 user-data qualification claim.

Local syntax checks do not prove boot behavior. Review each job's uploaded
`report.json` and require `result: pass` before claiming the corresponding OS
passed reboot qualification.
