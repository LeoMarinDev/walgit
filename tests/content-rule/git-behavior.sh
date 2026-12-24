#!/usr/bin/env bash
# Behaviors of git on which the server depends. Runs in the image, reads no input.
set -euo pipefail
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 LC_ALL=C
export GIT_AUTHOR_NAME=a GIT_AUTHOR_EMAIL=a@example.com GIT_COMMITTER_NAME=a GIT_COMMITTER_EMAIL=a@example.com
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT; cd "$T"
fail() { echo "FAIL git: $*" >&2; exit 1; }
status() { local want=$1 rc=0; shift; "$@" >out 2>&1 || rc=$?; [ "$rc" = "$want" ] || { cat out >&2; fail "exit $rc, expected $want: $*"; }; }
has() { grep -qF -- "$1" out || { cat out >&2; fail "no text '$1'"; }; }
RELAXED=--fsck-objects=gitattributesMissing=ignore,gitmodulesMissing=ignore
git --version

git init -q -b main src
echo '*.x text' >src/.gitattributes; printf '[submodule "s"]\n\tpath = s\n\turl = https://example.com/s\n' >src/.gitmodules
echo one >src/a.txt; git -C src add .; git -C src commit -qm c1
git -C src rm -q .gitattributes .gitmodules; echo two >src/a.txt; git -C src commit -qam c2
echo three >src/a.txt; git -C src commit -qam c3
git -C src config uploadpack.allowFilter true; git -C src config uploadpack.allowAnySHA1InWant true
C1=$(git -C src rev-parse HEAD~2); C2=$(git -C src rev-parse HEAD~1); C3=$(git -C src rev-parse HEAD)
A1=$(git -C src rev-parse "$C1:a.txt"); GA=$(git -C src rev-parse "$C1:.gitattributes"); GM=$(git -C src rev-parse "$C1:.gitmodules")
git -C src rev-list --objects --no-object-names "$C2" | grep -v -e "$A1" -e "$GA" -e "$GM" | git -C src pack-objects -q --stdout >hole.pack

# index-pack: only the two exceptions accept the absent attribute files.
git init -q --bare strict.git; status 128 git -C strict.git index-pack --stdin --fsck-objects <hole.pack
git init -q --bare hole.git; status 0 git -C hole.git index-pack --stdin --rev-index "$RELAXED" <hole.pack
grep -Eq $'^pack\t[0-9a-f]{40}$' out || fail "output of index-pack"
printf '100644 .git\0' >tree; printf "$(sed 's/../\\x&/g' <<<"$A1")" >>tree
BAD=$(git -C src commit-tree -m bad "$(git -C src hash-object -t tree -w --stdin --literally <tree)")
git -C src rev-list --objects --no-object-names "$BAD" | git -C src pack-objects -q --stdout >bad.pack
git init -q --bare bad.git; status 128 git -C bad.git index-pack --stdin "$RELAXED" <bad.pack; has hasDotgit

# fsck: three lines for an absent blob, exit 2, and exit 3 with the attribute files.
git -C hole.git update-ref refs/heads/main "$C2"
status 2 git -C hole.git fsck --connectivity-only --no-dangling --no-progress
has "missing blob $A1"; has "broken link from"; [ "$(grep -c "$A1" out)" = 2 ] || fail "lines for one absent blob"
status 3 git -C hole.git fsck --full --no-dangling --no-progress; has "error in blob $GM: gitmodulesMissing"

# GIT_CONFIG_COUNT sets a value, and GIT_NO_LAZY_FETCH stops a lazy fetch.
status 0 env GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=x.y GIT_CONFIG_VALUE_0=z git -C hole.git config --get x.y; has z
git -C hole.git config remote.origin.url "$T/src"; git -C hole.git config remote.origin.promisor true
status 128 env GIT_NO_LAZY_FETCH=1 git -C hole.git cat-file -t "$A1"
status 0 git -C hole.git cat-file -t "$A1"

# A fetch beside linked packs: no private ID in a have line, one new pack without a blob.
git init -q --bare serve.git; git -C src push -q "$T/serve.git" "$C2:refs/heads/main"
git -C src checkout -q --detach "$C2"; echo p >src/p; git -C src add p; git -C src commit -qm private
PRIVATE=$(git -C src rev-parse HEAD); git -C src push -q "$T/serve.git" "HEAD:refs/heads/private"; git -C serve.git repack -adq
for f in serve.git/objects/pack/*.pack; do : >"${f%.pack}.promisor"; done
fetch() { # <directory> [option]
	git init -q --bare "$1"; echo "$T/serve.git/objects" >"$1/objects/info/alternates"
	git -C "$1" config remote.origin.promisor true; git -C "$1" config remote.origin.partialCloneFilter blob:none
	git -C "$1" update-ref refs/have/0 "$C2"
	GIT_NO_LAZY_FETCH=1 GIT_TRACE_PACKET=$T/$1.trace git -C "$1" "${@:2}" -c protocol.version=2 -c fetch.unpackLimit=1 -c gc.auto=0 \
		fetch -q --no-tags --no-write-fetch-head --filter=blob:none "file://$T/src" "$C3"
}
fetch open.git; fetch closed.git -c core.alternateRefsPrefixes=refs/none/
grep -q "fetch> have $PRIVATE" open.git.trace || fail "the control sends no private ID, so the next check proves nothing"
grep -q "fetch> have $C2" closed.git.trace || fail "no have line"
! grep -q "$PRIVATE" closed.git.trace || fail "a private ID in a have line"
[ "$(ls closed.git/objects/pack/*.pack | wc -l)" = 1 ] || fail "more than one new pack"
KINDS=$(git -C closed.git show-index <"$(ls closed.git/objects/pack/*.idx)" | cut -d' ' -f2 | GIT_NO_LAZY_FETCH=1 git -C closed.git cat-file --batch-check='%(objecttype)' | sort -u | tr '\n' ' ')
[ "$KINDS" = "commit tree " ] || fail "kinds in the new pack: $KINDS"
echo "ok   git behavior"
