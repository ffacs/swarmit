#!/bin/sh
# Run once from the repository root after building both binaries.
set -eu
umask 077
bin=./target/debug/swarmit
home=.swarmit/survey
test -x "$bin" && test -x ./target/debug/examples/survey || {
  echo 'Run cargo build --locked --bin swarmit --example survey first.' >&2
  exit 1
}
command -v ssh-keygen >/dev/null
mkdir -p .swarmit
# Never overwrite an existing enrollment or persistent Master state.
mkdir "$home"
mkdir "$home/state"
for key in state/host_ed25519 cli_ed25519 slave_ed25519; do
  ssh-keygen -q -t ed25519 -N '' -C "survey-${key##*/}" -f "$home/$key"
done
cat "$home/cli_ed25519.pub" "$home/slave_ed25519.pub" > "$home/authorized_keys"
pin=$(ssh-keygen -lf "$home/state/host_ed25519.pub" -E sha256 | awk '{print $2}')
test -n "$pin"
sed -e "s|MASTER_FINGERPRINT|$pin|" -e 's|"../target/|"../../target/|' examples/slave.json > "$home/slave.json"
"$bin" check --config examples/master.json
