#!/bin/sh
# Exercise muse against a local full WAL-G backup and its archived WAL.
# Usage: muse-walg.sh REPOSITORY BACKUP_NAME
set -eu
repository=$(cd "${1:?local WAL-G repository required}" && pwd)
backup=${2:?full WAL-G backup name required}
temp=$(mktemp -d "${TMPDIR:-/tmp}/muse-walg.XXXXXX")
trap 'rm -rf "$temp"' EXIT
configure() {
   cat > "$temp/muse.conf" <<CONFIG
[pgmoneta]
base_dir=$temp/target
compression=none
encryption=none
[muse]
source_tool=wal-g
source_data_dir=$1
CONFIG
}
migrate() {
   pgmoneta-muse -c "$temp/muse.conf" -s "$1" -b "$backup"
}

configure "$repository"
migrate primary
set -- "$temp"/target/primary/backup/*/data
test "$#" -eq 1
pg_verifybackup "$1"
if migrate primary; then
   echo 'Duplicate import unexpectedly succeeded' >&2
   exit 1
fi
pg_verifybackup "$1"

mkdir "$temp/incomplete"
ln -s "$repository/basebackups_005" "$temp/incomplete/basebackups_005"
configure "$temp/incomplete"
if migrate incomplete; then
   echo 'Import without recovery WAL unexpectedly succeeded' >&2
   exit 1
fi
test -z "$(ls -A "$temp/target/incomplete/backup")"
test -z "$(find "$temp/target/incomplete" -name '.muse-*' -print)"
