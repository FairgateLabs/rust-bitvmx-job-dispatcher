#!/bin/sh
# Proves a RISC Zero guest: first the stark of each segment, joined into one succinct proof, then the groth16 snark
# that wraps it.
#
# Usage: prove.sh <input> <elf> <output_dir>
#
# It runs from the directory of the prover repository, so the binaries are found relative to it. It writes
# <output_dir>/succinct.bin, <output_dir>/p254.seal, <output_dir>/stark.json and <output_dir>/output.json, which is the
# result the dispatcher reads.
#
# Environment (optional):
#   PREFETCH_DIR  where to look for the files of the groth16 prover (default /var/lib/containerd).

set -u

INPUT=$1
ELF=$2
OUT=$3

BIN=../rust-bitvmx-zk-proof/target/release

# Size of each read of the prefetch, in MiB, and how many reads run at the same time.
CHUNK_MIB=64
PARALLEL_READS=128
export CHUNK_MIB

# A volume restored from an AMI snapshot fetches each block from S3 the first time it is read, at about 5 MB/s
# for a single reader. The groth16 prover reads the proving key (2.2 GB), the constraint system and the
# stark_verify binary from its docker image, so on a new instance the snark would wait about 8 minutes for the
# disk. Reading those files first, in parallel chunks, takes about 80 seconds.
# The files are found by name: nothing happens on images without them.
prefetch_groth16_files() {
    chunk_bytes=$((CHUNK_MIB * 1024 * 1024))

    # The command of xargs is in single quotes on purpose: $0, $1 and CHUNK_MIB expand in the shell that xargs
    # starts for each chunk.
    # shellcheck disable=SC2016
    find "${PREFETCH_DIR:-/var/lib/containerd}" -type f \
        \( -name stark_verify_final.pk.dmp -o -name stark_verify.cs -o -name stark_verify \) \
        -printf '%s %p\n' 2>/dev/null |
        while read -r size file; do
            # One line "<file> <chunk number>" per chunk, rounding the number of chunks up.
            chunks=$(((size + chunk_bytes - 1) / chunk_bytes))
            i=0
            while [ "$i" -lt "$chunks" ]; do
                echo "$file $i"
                i=$((i + 1))
            done
        done |
        xargs -r -P "$PARALLEL_READS" -L 1 \
            sh -c 'dd if="$0" of=/dev/null bs=1M skip=$(($1 * CHUNK_MIB)) count="$CHUNK_MIB" 2>/dev/null'
}

# `host` is the CPU build. `host-gpu` is the cuda build, present only on GPU images, and much faster for the stark
# and the recursion. It is used only when a GPU answers: the GPU image can run on an instance type without a GPU, or
# with a driver that did not load. The groth16 wrap always runs with `host`, which makes it in docker: the cuda groth16
# prover crashes on the T4 with `an illegal memory access was encountered`.
STARK_BIN=$BIN/host
if [ -x "$BIN/host-gpu" ] && nvidia-smi -L >/dev/null 2>&1; then
    STARK_BIN=$BIN/host-gpu
fi
SNARK_BIN=$BIN/host
echo "stark with $STARK_BIN, snark with $SNARK_BIN"

# A failed prefetch only makes the snark slower.
prefetch_groth16_files

# prove-succinct proves each segment, joins the proofs into one succinct proof (the recursion) and writes the seal
# that the groth16 wrap takes. Each step writes its own json, so a failed wrap cannot overwrite the result of
# prove-succinct that it reads.
"$STARK_BIN" prove-succinct \
    --input "$INPUT" \
    --elf "$ELF" \
    --output "$OUT/succinct.bin" \
    --json "$OUT/stark.json" \
    --p254-seal "$OUT/p254.seal" || exit

"$SNARK_BIN" wrap-groth16 \
    --input "$OUT/succinct.bin" \
    --p254-seal "$OUT/p254.seal" \
    --json "$OUT/output.json" \
    --json-input "$OUT/stark.json"
