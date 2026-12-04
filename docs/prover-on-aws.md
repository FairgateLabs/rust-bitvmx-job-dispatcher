# ZK proofs on AWS: the pieces and how to rebuild them

## The pieces

| Piece | Where | What it is |
|---|---|---|
| Guest | union-bridge-client, `crates/check-fork/zkp/guest` | The program we prove (check fork). Its **image ID** is its fingerprint. `cargo build --release` of union-bridge-client builds it in docker, so the same source gives the same `.bin` and image ID on any machine. |
| Prover | rust-bitvmx-zk-proof, `host` | `host-gpu` (cuda build) proves the segments, joins them (recursion) and runs identity_p254. `host` (cpu build) makes the groth16 wrap in docker. |
| Prover image | rust-bitvmx-zk-proof, `scripts/build-ami.sh` | AMI with both builds, the guest `.bin` and the groth16 docker image. |
| Dispatcher | this repository | Launches an instance from the AMI for each job and runs `jobtypes/scripts/prove.sh`. `ec2.image_id` points to the AMI. |
| Verifier | bitvmx-zk-verifier (`generic` branch), built with `docker-riscv32` of BitVMX-CPU | The C program that BitVMX runs to check the groth16 proof. Copies in `rust-bitvmx-client/verifiers/generic-verifier.elf` and `union-bridge-client/resources/generic-verifier.elf`. |
| Verifier inputs | `union-verifier.yaml` in rust-bitvmx-client (`verifiers/`) and union-bridge-client (`resources/`); the DRP inputs set by the union coordinator (`dispute_channel_setup.rs`) and by the union example of rust-bitvmx-client | How the DRP splits the journal of the guest into the inputs of the verifier. |

Four things must match:
- **RISC Zero version of prover and verifier.** The verifier holds the groth16 constants of one RISC Zero version and accepts only proofs made with that version.
- **Image ID.** A new guest has a new image ID. It goes in `UNION_DRP_ELF_ID_HEX` of the union coordinator and in the union `elf_id` of the rust-bitvmx-client example.
- **Journal format.** The journal of the guest has 72 bytes: operator take key (x-only, 32), pegout id (32), slot id (4), then key parity, accepted, journal version and padding (1 each). The sizes in `union-verifier.yaml` and the DRP inputs of the coordinator and the example follow it.
- **Pegout id.** The guest computes the pegout id like `OperatorTakeManager._generatePegoutId` of the contracts and looks for it in the base event of the RSK blocks. If the two differ, the guest rejects every proof.

## Rebuild

A new RISC Zero version starts with the exact pins (`=x.y.z`) of risc0-zkvm, risc0-build, risc0-groth16 and risc0-zkp in rust-bitvmx-zk-proof and union-bridge-client (host, methods, zkp and guest crates, and their `Cargo.lock`) and the guest build image that their `build.rs` sets; then it needs every step below. A new guest needs steps 1, 2, 3 and 5.

1. **Guest** (docker and the RISC Zero Rust toolchain, `rzup install rust`), in union-bridge-client:
   ```
   cargo build --release
   target/release/check-fork-image-id
   ```
   The second command prints the image ID. The `.bin` is
   `target/riscv-guest/check-fork-zkp/check-fork-guest/riscv32im-risc0-zkvm-elf/docker/check-fork-guest.bin`.

2. **Prover image** (AWS CLI with credentials), from rust-bitvmx-zk-proof, with the commit to build checked out:
   ```
   BUCKET=<bucket> INSTANCE_PROFILE=<profile> GUEST_BIN=<check-fork-guest.bin> TEST_INPUT=<input> scripts/build-ami.sh
   ```
   It takes about 2 hours on a g4dn.2xlarge (80 minutes building, 30 minutes for the AMI snapshot) and prints the AMI ID. With `TEST_INPUT`, the instance proves it before the AMI is created and the build fails if the proof does. The instance terminates itself even if the script stops. The other variables are described at the top of the script.

3. **Dispatcher**: set `ec2.image_id` in `aws-helper/config/config.yaml` to the new AMI.

4. **Verifier** (only when the RISC Zero version changes; no AWS needed):
   - Constants: from rust-bitvmx-zk-proof with the new version, run
     `verifier template-setup --image-id <any image id file> --template ../bitvmx-zk-verifier/templates/constants_template.h --output gen.h --zero-proof`.
     Copy the vk lines (`BYTES_ALPHA`, `BYTES_BETA`, `BYTES_GAMMA`, `BYTES_DELTA`, `BYTES_GAMMA_ABC`) and `BYTES_PUBLIC_INPUTS` into `groth16-verifier/constants.h` of bitvmx-zk-verifier, and merge it into the `generic` branch.
   - ELF: in BitVMX-CPU, `git submodule update --init docker-riscv32`, then in `docker-riscv32` run `docker-build.sh` (`docker-build-mac.sh` on macOS). The verifier image clones bitvmx-zk-verifier from GitHub (`--branch generic` in `verifier/Dockerfile`) when it is built, so rebuild it with `docker build --no-cache -t verifier:latest verifier` after the constants change. Then `docker-run.sh verifier verifier/build.sh --with-mul` writes `verifier/build/zkverifier-new-mul.elf`.
   - Copy it to both places of the verifier (see the table).

5. **Union example proof** (when the guest or the RISC Zero version changes). The union example of rust-bitvmx-client carries a proof (`GROTH16_PROOF`) and an image ID:
   - Input: in union-bridge-client, `RISC0_SKIP_BUILD=1 cargo run --release -p check-fork-tester -- -o elf --output-dir <dir>` writes `check_fork_args.bin` (100 RSK blocks and fixed test values) and the expected journal and pegout id.
   - Proof: prove that input with the guest, for example through the dispatcher (see below) or as the `TEST_INPUT` of the image build.
   - `verifier extract-seal --proof output.json` (rust-bitvmx-zk-proof) prints the 128-byte seal for `GROTH16_PROOF`. Check it with the three levels below before changing the example.

## Check a proof (three levels)

1. RISC Zero: `wrap-groth16` checks the groth16 proof before returning it.
2. rust-bitvmx-zk-proof: `verifier verify --image-id <image id file> --proof output.json`.
3. BitVMX: `verifier proof-as-input --image-id <image id file> --proof output.json` gives the input for
   `emulator execute --elf generic-verifier.elf --input <hex> --no-hash` (BitVMX-CPU). `Halt(0)` accepts and `Halt(1)` rejects.

The image id file holds the image ID in hex, as `check-fork-image-id` and `host dump-id` print it.

## Run the dispatcher on AWS

Settings in `aws-helper/config/config.yaml`: `aws.region`, `ec2.image_id`, `ec2.instance_type`, `ec2.instance_profile_arn` (a profile with AmazonSSMManagedInstanceCore and read and write access to the bucket), `s3.bucket`, and optionally `ssm.execution_timeout_secs` and `ec2.instance_ready_timeout_secs`. Credentials come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`; set `AWS_REGION` to the same region as `aws.region`.

To prove one input end to end:
1. Broker, from rust-bitvmx-broker: `cargo run --release --example server -- --port 10000`.
2. Dispatcher, from this repository:
   `cargo run --release --features aws --bin bitvmx-risczero-dispatcher -- --my-priv-key ../rust-bitvmx-client/config/keys/prover.key --port 10000 --my-id 1 --mode aws --config-path aws-helper/config/config.yaml`.
3. Job: `RISCZERO_INPUT=<input> RISCZERO_ELF=/home/ubuntu/rust-bitvmx-zk-proof/guests/check-fork-guest.bin cargo run --release --example risczero`.
   `RISCZERO_ELF` is a path inside the image. The example prints the result: seal, journal and status.

The dispatcher keeps its jobs in `temp-runs/storage_job.db`: if it stops, it picks the pending job again when it starts.

## Times (RISC Zero 3.1.0)

g4dn.xlarge (one T4 GPU, 4 vCPU), proving only:

| Blocks | Segments | Stark (GPU) | Recursion (GPU) | identity_p254 (GPU) | Groth16 wrap (CPU) | Total |
|---|---|---|---|---|---|---|
| 3 | 2 | 9 s | 5 s | 1 s | 50-60 s | ~75 s |
| 10 | 4 | 14 s | 4 s | 1 s | 50 s | ~70 s |
| 100 | 33 | 131 s | 38 s | 1 s | 50 s | ~3.7 min |
| 1000 | 331 | 1337 s | 391 s | 1 s | 57 s | ~30 min |

- A g4dn.2xlarge (8 vCPU) proves 100 blocks in ~3.4 min: the stark and the recursion take the same, because the GPU is at 100%; only the groth16 wrap goes down to ~31 s.
- A job through the dispatcher adds the instance start (3 to 4 minutes) and, on the first job of an instance, about 80 seconds of disk prefetch. The job command for 100 blocks takes about 6 minutes.
- The cuda groth16 wrap crashes on the T4 (`an illegal memory access was encountered`), so the wrap stays on the CPU. It is a known bug of risc0-groth16 on every GPU: [risc0#3785](https://github.com/risc0/risc0/issues/3785).

CPU only, m7a.2xlarge (8 vCPU), same `prove.sh` without a GPU:

| Blocks | Segments | Stark | Recursion | identity_p254 | Groth16 wrap | Total |
|---|---|---|---|---|---|---|
| 3 | 2 | 175 s | 38 s | 56 s | 18 s | ~4.8 min |
| 10 | 4 | 489 s | 89 s | 56 s | 18 s | ~11 min |
| 100 | 33 | 4614 s | 825 s | 57 s | 34 s | ~92 min |

The check fork guest runs about 320K cycles per block.

## Known issues

- **Capacity**: AWS often has no g4dn in a zone. `build-ami.sh` tries every zone, retries every 2 minutes and falls back to the next instance type. The dispatcher does not retry.
- **GPU quota**: G instances have their own vCPU quota per region. A g4dn.xlarge uses 4 vCPU and a g4dn.2xlarge 8. An instance that is shutting down still counts. When the quota is full, the instance launch fails with `VcpuLimitExceeded` and the dispatcher exits; the job stays stored and runs when the dispatcher starts again.
- **Guest build toolchain**: risc0-build reads the local RISC Zero Rust toolchain even when it builds in docker; without `rzup install rust` the build stops with "Risc Zero Rust toolchain not found".
- **docker-riscv32**:
  - `riscv32/Dockerfile` pins `gawk=1:5.1.0-1ubuntu0.1`, which the Ubuntu mirrors do not serve, so the image does not build as is; unpinning gawk fixes it.
  - The image needs more than 40 GB of disk.
  - On cloud machines, sourceware.org and gcc.gnu.org may reject the toolchain clones (429/403). The GitHub mirrors `gcc-mirror/gcc`, `gnutools/binutils-gdb` and `mirror/newlib-cygwin` have the same commits.
- **Reproducible ELF**: two builds of the same verifier differ only in a random gcc temporary file name (`ccXXXXXX.o`, 6 bytes).
- **Operator key in the union DRP**: the union coordinator sets the operator take key of the DRP to placeholder values (`UNION_DRP_OPERATOR_ID` and the parity in `UNION_DRP_FLAGS`). A real dispute needs the take key of the disputed operator; with the placeholders, the DRP rejects its proof.
- **Cardinal verifier**: `rust-bitvmx-client/verifiers/cardinal-verifier.elf` has the RISC Zero 3.0.x constants.

## Next steps

- Move `scripts/build-ami.sh` and `scripts/setup-prover.sh` to this repository, with `build-ami.sh` taking the path and ref of a rust-bitvmx-zk-proof checkout.
- Give the instances of the dispatcher a watchdog like the one of `build-ami.sh`, so that an instance terminates even if the dispatcher stops for good.
- Make the dispatcher retry instance launches (no capacity in a zone, `VcpuLimitExceeded`) and take a list of zones and instance types in its config.
- Let the prove job upload the guest `.bin` like its input, so that a new guest does not need a new AMI.
- Use the take key of the disputed operator in the DRP inputs of the union coordinator.
- Run the cpu and cuda builds of `setup-prover.sh` in parallel, to shorten the AMI build.
- Move the groth16 wrap to the GPU when risc0 5.0 is out: risc0#3785 reports the wrap working on the GPU in 5.0.0-rc.1, in about 10 s.
- Make `host-gpu` fail with a clear error that points to `host` when there is no GPU. Without a GPU it stops with a panic when it starts CUDA; `prove.sh` never gets there because it checks `nvidia-smi` first. The change needs a new AMI.
- Update the cardinal verifier to RISC Zero 3.1.0 if cardinal proofs move to 3.1.0.

## Notes for agents

- `scripts/build-ami.sh` and the dispatcher in `--mode aws` start GPU instances that cost money. Ask before running them, and when done check that no instance is left running.
- While anything runs on AWS (an AMI build, a prove job, an instance you started), keep a scheduled check on it until it ends and nothing is left running. Do not wait for a log line or a notification: a capacity error, a full quota or a stuck step shows up only if you look. Each check reads the instance state and the latest output, compares the elapsed time with the expected time of the current step (see "Times" and step 2 of "Rebuild"), and then picks when to check next:
  - every 1 to 2 minutes while things change or fail fast: the instance launch, the first minutes after start, a prove job, the test proof at the end of an AMI build;
  - every 5 to 10 minutes during long steady steps, like the 80 minutes of compiling and the 30 minutes of snapshot of an AMI build;
  - back to every 1 to 2 minutes when a step should be about to end or takes longer than expected.
- Besides those checks, every instance needs a watchdog that does not depend on the agent: a timer on the instance that terminates it some time after the expected end, so it ends even if the agent, the script or the dispatcher stops. `build-ami.sh` has one (`WATCHDOG_MINUTES`). The instances of the dispatcher do not: if the dispatcher stops and does not start again, its instance keeps running. An instance started by hand needs `--instance-initiated-shutdown-behavior terminate` and `sudo shutdown -P +<minutes>` as its first command.
- Do not delete AMIs, snapshots or S3 data without asking: the dispatcher config or other branches may still point to them.
- Never print AWS credentials or write them to files; take them from the environment or an AWS CLI profile.
- Take the image ID from `check-fork-image-id`, never from a doc, a PR or an old config.
- Before replacing `GROTH16_PROOF`, an image ID or a verifier ELF, run the three checks of "Check a proof".
- Inside rust-bitvmx-workspace, `.cargo/config.toml` replaces git dependencies with the local checkouts (`paths`). If something builds in CI but not locally, check the branch of those checkouts first.
