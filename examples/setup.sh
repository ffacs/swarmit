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
mkdir -p .swarmit
# An existing example may contain credentials and persistent Master state.
mkdir "$home"
admin=$("$bin" token create --out "$home/admin.swarmit-token")
member=$("$bin" token create --out "$home/member.swarmit-token")
slave=$("$bin" token create --out "$home/slave.swarmit-token")
cat > "$home/access.json" <<EOF
{
  "principals": [
    {"id":"owner","token_sha256":"$admin","grants":[{"project_id":"survey","role":"admin"}]},
    {"id":"viewer","token_sha256":"$member","grants":[{"project_id":"survey","role":"member"}]},
    {"id":"local-slave","token_sha256":"$slave","grants":[{"project_id":"survey","role":"slave"}]}
  ]
}
EOF
"$bin" check --config examples/master.json
