#!/usr/bin/env bash
# Container tests of the content rule.
# Usage: run.sh <build|up|test|store|measure <clone>|down|all [clone]>
set -euo pipefail
export LC_ALL=C
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
P=wgproto
BASE=80e9a20b29e29aefd16a4dae6f8e274cce85cca5 # the last commit without the content rule
RETURN=bb32a555da650c8a997c09d2928b6de4ef582f47 # the last commit without the contents rule
BARE=2a76b3f84a627ee910f45fc7b517304fee34c286 # the last commit that does not know a ref without contents
LABEL=content-rule-test=1
BUILDKIT=moby/buildkit:buildx-stable-1

compose() { docker compose -p "$P" -f "$HERE/compose.yaml" --profile base "$@"; }
in_service() { compose exec -T "$@" </dev/null; }
fail() { echo "FAIL $*" >&2; exit 1; }
check() { [ "$2" = "$3" ] || fail "$1: got '$2', expected '$3'"; echo "ok   $1"; }

# Everything that carries the project name. Empty means: nothing is left.
leftovers() {
	docker ps -aq --filter "label=com.docker.compose.project=$P"
	docker ps -aq --filter "name=^buildx_buildkit_$P-"
	docker volume ls -q --filter "label=com.docker.compose.project=$P"
	docker volume ls -q --filter "name=^buildx_buildkit_$P-"
	docker network ls -q --filter "label=com.docker.compose.project=$P"
	docker image ls -aq --filter "label=$LABEL"
	docker image ls -q "$P/*"
}

# Works without the variables of the run and after a kill of the script.
down() {
	compose unpause >/dev/null 2>&1 || true
	compose down --volumes --remove-orphans --timeout 5 >/dev/null 2>&1 || true
	docker buildx rm "$P-patched" >/dev/null 2>&1 || true
	docker buildx rm "$P-base" >/dev/null 2>&1 || true
	docker buildx rm "$P-return" >/dev/null 2>&1 || true
	docker buildx rm "$P-bare" >/dev/null 2>&1 || true
	docker image ls -aq --filter "label=$LABEL" | sort -u | xargs -r docker image rm -f >/dev/null 2>&1 || true
	# This tag exists only if build() pulled the image of the builders.
	if docker image inspect "$P/builder:pulled" >/dev/null 2>&1; then
		docker image rm "$P/builder:pulled" "$BUILDKIT" >/dev/null 2>&1 || true
	fi
	[ -z "$(leftovers)" ] || fail "removal: $(leftovers | tr '\n' ' ')"
	echo "ok   removal"
}

# Reads the model without values, so that no key is in the output.
isolated() {
	compose config --no-interpolate --no-env-resolution --format json | HERE="$HERE" python3 -c '
import json, os, sys
c = json.load(sys.stdin); bad = []
for n, s in c["services"].items():
    if s.get("ports") or s.get("network_mode") or s.get("privileged"): bad.append(n + ": port or mode")
    if float(s.get("cpus", 99)) > 4 or str(s.get("mem_limit")) not in ("4g", "4294967296"): bad.append(n + ": limit")
    if list(s.get("networks", {})) != ["net"]: bad.append(n + ": network")
    for v in s.get("volumes", []):
        if v["type"] != "volume" and not v["source"].startswith(os.environ["HERE"] + "/"): bad.append(n + ": mount")
for k in ("networks", "volumes"):
    for n, v in c[k].items():
        if v.get("external"): bad.append(n + ": external")
if not c["networks"]["net"].get("internal"): bad.append("net: not internal")
sys.exit("; ".join(bad) if bad else 0)' || fail "isolation"
	echo "ok   isolation"
}

# decode manifest|record: a protobuf message on stdin as sorted JSON.
decode() {
	python3 -c '
import json, sys
def fields(b):
    i = 0
    def varint():
        nonlocal i
        v = s = 0
        while True:
            c = b[i]; i += 1; v |= (c & 127) << s; s += 7
            if c < 128: return v
    while i < len(b):
        k = varint(); w = k & 7
        if w == 0: v = varint()
        elif w == 2: n = varint(); v = b[i:i + n]; i += n
        elif w == 1: v = b[i:i + 8]; i += 8
        elif w == 5: v = b[i:i + 4]; i += 4
        else: sys.exit("bad wire type")
        yield k >> 3, v
def one(m, f, d=0): return next((v for k, v in m if k == f), d)
m = list(fields(sys.stdin.buffer.read())); t = lambda v: v.decode()
if sys.argv[1] == "manifest":
    r = one(m, 1001, None); r = r and list(fields(r))
    out = {"format": one(m, 1), "head": one(m, 4), "storage": t(one(m, 1003, b"")),
        "packs": sorted(t(one(list(fields(v)), 1)) for k, v in m if k == 8),
        "state": one(m, 1006), "marks": one(m, 1007, None) is not None,
        "record": r and {"key": t(one(r, 1)), "count": one(r, 2), "size": one(r, 3), "seq": one(r, 4)}}
else:
    n = 32 if one(m, 2) == b"sha256" else 20; o = one(m, 3, b"")
    out = {"oids": [o[i:i + n].hex() for i in range(0, len(o), n)], "paths": [t(v) for k, v in m if k == 5],
        "ranges": [[t(one(list(fields(v)), f, b"")) for f in (1, 2, 3, 4)] for k, v in m if k == 4]}
    out["bare"] = [t(one(r, 1)) for r in (list(fields(v)) for k, v in m if k == 4) if one(r, 5)]
    out["more"] = [[t(s) for f, s in fields(v) if f == 6] for k, v in m if k == 4]
    out["version"] = one(m, 1); out["refused"] = {}
    for r in (list(fields(v)) for k, v in m if k == 6):
        out["refused"][out["oids"][one(r, 1)]] = [["", "too_large", "binary"][one(r, 2)], one(r, 3)]
json.dump(out, sys.stdout, sort_keys=True)' "$1"
}

# last_packet: name and data of the packet that ends a task stream.
last_packet() {
	python3 -c '
import sys
name = last = None
for l in sys.stdin:
    if l.startswith("event: "): name = l[7:].strip()
    elif l.startswith("data: ") and name in ("result", "error"): last = name + " " + l[6:].strip()
print(last or "none")'
}

# Values of this run. A later call of the script reads them from the containers.
keys() {
	local n v service name
	for n in AWS_ACCESS_KEY_ID:minio:MINIO_ROOT_USER AWS_SECRET_ACCESS_KEY:minio:MINIO_ROOT_PASSWORD \
		RULE_TOKEN:client:RULE_TOKEN RULE_ADMIN_TOKEN:client:RULE_ADMIN_TOKEN RULE_REMOTE_TOKEN:client:RULE_REMOTE_TOKEN; do
		IFS=: read -r n service name <<<"$n"
		v=$(in_service "$service" printenv "$name" 2>/dev/null) || v=$(od -An -N20 -tx1 /dev/urandom | tr -d ' \n')
		export "$n=$v"
	done
}

# Memory in GiB and disk in GB that must be free: five containers with 4 GiB, four builds.
room() {
	local m d
	m=$(awk '/^MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
	d=$(df --output=avail -BG "$(docker info -f '{{.DockerRootDir}}')" | tail -n 1 | tr -dc 0-9)
	[ "$m" -ge 24 ] && [ "$d" -ge 60 ] || fail "room: $m GiB of memory and $d GB of disk are free"
}

# One builder for each image: they must not share the target directory of Cargo.
# git archive sends only committed files.
build() {
	[ -z "$(git -C "$ROOT" status --porcelain -- . ':!tests' ':!AGENTS.md')" ] || fail "build: uncommitted changes"
	local i commit
	local -A from=([patched]=HEAD [base]=$BASE [return]=$RETURN [bare]=$BARE)
	room
	if ! docker image inspect "$BUILDKIT" >/dev/null 2>&1; then
		docker pull -q "$BUILDKIT" >/dev/null; docker tag "$BUILDKIT" "$P/builder:pulled"
	fi
	for i in patched base return bare; do
		commit=$(git -C "$ROOT" rev-parse "${from[$i]}")
		docker buildx inspect "$P-$i" >/dev/null 2>&1 || docker buildx create --name "$P-$i" \
			--driver docker-container --driver-opt "image=$BUILDKIT,cpuset-cpus=${RULE_BUILD_CPUS:-0-3},memory=4g" >/dev/null
		git -C "$ROOT" archive "$commit" | docker buildx build --builder "$P-$i" --load --label "$LABEL" \
			-f Containerfile --build-arg "WALGIT_BUILD_SHA=$commit" -t "$P/walgit:$i" -
	done
	docker buildx build --builder "$P-patched" --load --label "$LABEL" \
		-f "$HERE/remote.Dockerfile" -t "$P/remote:local" "$HERE"
	echo "ok   build"
}

up() {
	[ -n "${RULE_STORE_IMAGE:-}" ] || fail "set RULE_STORE_IMAGE to an image of MinIO"
	isolated; room
	compose up -d --wait --wait-timeout 120 minio remote client
	in_service minio sh -c 'mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" && mc mb --ignore-existing local/wgproto && mc rm -r --force local/wgproto' >/dev/null
	cold walgit cache
	[ -z "$(docker ps -q --filter "label=com.docker.compose.project=$P" | xargs -n1 docker port)" ] || fail "a published port"
	echo "ok   start"
}

# cold <service> <volume>: a new container with an empty cache.
cold() {
	compose rm -sf "$1" >/dev/null 2>&1 || true
	docker volume rm "${P}_$2" >/dev/null 2>&1 || true
	compose up -d --wait --wait-timeout 120 "$1" >/dev/null 2>&1 || fail "start of $1"
}

# call <method> <path> [curl option...]: the body is on stdin, the status is the last line.
# AS names the variable of the token, and SERVER names the service.
call() {
	compose exec -T -e "AS=${AS:-RULE_TOKEN}" -e "SERVER=${SERVER:-walgit}" client bash -c '
		m=$1 p=$2; shift 2
		exec curl -sS -m 2400 -g -K <(printf "header = \"Authorization: Bearer %s\"\n" "${!AS}") \
			-w "\n%{http_code}" -X "$m" "$@" "http://$SERVER:8080$p"' call "$@"
}
get() { call GET "$@" </dev/null; }
status() { call "$@" </dev/null | tail -n 1; }

# Prints "result {...}", "error {...}" or, if no task started, "http <status> <text>".
task() {
	local out
	out=$(call "$@")
	if [ "${out##*$'\n'}" = 200 ]; then last_packet <<<"$out"; else echo "http ${out##*$'\n'} ${out%$'\n'*}"; fi
}
fetch() { task POST "/$1/api/content-fetch" --data-binary @-; }
op() { task POST "/$1/api/ops/$2?${3:-}" </dev/null; }

# json <expression over d>; pick <expression over v, the value of a result>; code: "<status> <code>".
json() { python3 -c 'import json, sys; d = json.load(sys.stdin); print(eval(sys.argv[1]))' "$1"; }
pick() { python3 -c '
import json, sys
n, _, t = sys.stdin.read().partition(" ")
if n != "result": sys.exit("no result: " + n + " " + t)
v = json.loads(t)["value"]; print(eval(sys.argv[1]))' "$1"; }
code() { python3 -c '
import json, sys
n, _, t = sys.stdin.read().partition(" "); s, m = 200, n
if n == "error": d = json.loads(t); s, m = d["status"], d["message"]
if n == "http": s, _, m = t.partition(" ")
print(s, m.split(":")[0].strip())'; }

# body <url> <ref> <sha> <old> <start> [rewrite] [paths as JSON]; CRED has a credential as JSON.
# The start "-" is a ref without contents.
body() {
	CRED=${CRED:-} python3 -c '
import json, os, sys
a = sys.argv[1:] + [""] * 7
r = dict(name=a[1], sha=a[2], expected_old=a[3])
r.update(dict(contents=False) if a[4] == "-" else dict(content_from=a[4]))
if a[5]: r["rewrite"] = a[5]
b = dict(remote=a[0], refs=[r])
if a[6]: b["paths"] = json.loads(a[6])
if os.environ["CRED"]: b["credential"] = json.loads(os.environ["CRED"])
print(json.dumps(b))' "$@"
}

# State of a repository, read from the bucket and from the serving copy.
object() { in_service minio mc cat "local/wgproto/repos/$1"; }
manifest() { object "$1/manifest.pb" | decode manifest; }
digest() { object "$1/manifest.pb" | sha256sum | cut -d' ' -f1; }
# folder <repository>: the place of all objects except the manifest.
folder() { manifest "$1" | R=$1 json '__import__("os").environ["R"] + (d["storage"] and "/storage/" + d["storage"])'; }
record() { object "$(folder "$1")/$(manifest "$1" | json 'd["record"]["key"]')" | decode record; }
absent() { record "$1" | json '" ".join(d["oids"])'; }
in_bucket() { # each object ID in a live pack
	local c dir; dir=$(folder "$1")
	for c in $(manifest "$1" | json '" ".join(d["packs"])'); do
		object "$dir/wal/$c.idx" | git -C "$ROOT" show-index | cut -d' ' -f2
	done | sort -u
}
in_cache() { # "<type> <ID>" of each object in the serving copy
	op "$1" sync | pick '"synced"' >/dev/null
	local id; id=$(manifest "$1" | json 'd["storage"]')
	in_service walgit env GIT_NO_LAZY_FETCH=1 git -C "/var/lib/walgit/$1${id:+@$id}.git" cat-file \
		--batch-all-objects --batch-check='%(objecttype) %(objectname)' | sort -u
}
blobs() { in_cache "$1" | sed -n 's/^blob //p' | xargs; }
# All refs. Without the option, the server lists only refs.advertise.
refs() { client 'git ls-remote --server-option=ref-view=all "http://$SERVER:8080/$1.git"' "$1" | sort; }
client() { # <script> [argument...]: git in the client, with the token of the writer. SERVER as for call.
	local script=$1; shift
	in_service -e "SERVER=${SERVER:-walgit}" client bash -c 'set -e
		export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="http.http://$SERVER:8080/.extraHeader"
		export GIT_CONFIG_VALUE_0="Authorization: Bearer $RULE_TOKEN" GIT_TERMINAL_PROMPT=0
		export GIT_AUTHOR_NAME=c GIT_AUTHOR_EMAIL=c@example.com GIT_COMMITTER_NAME=c GIT_COMMITTER_EMAIL=c@example.com
		'"$script" client "$@"
}

# IDs of the fixture: ID[c1] is a commit, ID[=a1] is the blob with this line.
declare -A ID
fixture() {
	local n i
	while read -r n i; do ID[$n]=$i; done < <(in_service remote cat /srv/log/commits)
	[ -n "${ID[r1]:-}" ] || fail "fixture"
	for n in a1 a2 a3 b3 x1 old1 s1 a1-edited r1a i1 i2 b4 e1 private; do ID[=$n]=$(git hash-object --stdin <<<"$n"); done
}
ids() { local n; for n in "$@"; do echo "${ID[$n]}"; done | sort | xargs; }
create() { local s; s=$(status PUT "/$1.git"); [[ $s = 20[01] ]] || fail "create $1: $s"; }
audit() { check "$1: audit" "$(op "$1" fsck | pick '(v["ok"], v["problems"], v["missing"])')" "(True, 0, 0)"; }
compact() { op "$1" compact 'force=1&base=1' | pick '(v["outcome"], v.get("superseded"))'; }

# No attempt directory and no temporary pack stays, at most 10 s after the end.
clean_cache() {
	local i left
	for i in $(seq 20); do
		left=$(in_service walgit find /var/lib/walgit \( -path '*/.remote-access/*' -o -path '*/.content-fetch/*' \
			-o -path '*/.push/*' -o -name 'tmp-ingest-*' -o -name 'walgit-ingest-*' \) ! -name .lock)
		[ -n "$left" ] || return 0
		sleep 0.5
	done
	fail "files stay in the cache: $left"
}

# No child process of the server stays, also no zombie.
no_child() {
	local i left
	for i in $(seq 10); do
		left=$(in_service walgit bash -c 'cat /proc/[0-9]*/comm 2>/dev/null' | { grep -E '^(git|ssh)' || true; } | xargs)
		[ -n "$left" ] || return 0
		sleep 0.5
	done
	fail "processes stay: $left"
}

# No secret is in the text on stdin. Line 2 of a key file is equal in all keys of this
# type, and line 5 has the secret part.
no_secret() {
	local text; text=$(cat)
	! grep -qF -f <(printf '%s\n' wrong-value "$RULE_REMOTE_TOKEN" "$(printf 'reader:%s' "$RULE_REMOTE_TOKEN" | base64 -w0)" \
		"$(in_service remote awk 'FNR == 2 || FNR == 5' /run/keys/user /run/keys/wrong)") <<<"$text" || fail "$1: a secret in the text"
}

HTTP=http://remote:8080 TLS=https://remote:8443
from_remote() { in_service -u git remote git -C "/srv/git/$1.git" "${@:2}"; }
# first <repository> <url> [paths]: creates the repository and fetches c3 with the content start c3.
first() { create "$1"; body "$2" refs/heads/main "${ID[c3]}" "" "${ID[c3]}" "" "${3:-}" | fetch "$1"; }
# next <repository> <url> <sha> <old> <start> [rewrite]: a later fetch of main, names from the fixture.
next() { body "$2" refs/heads/main "${ID[$3]}" "${ID[$4]}" "${ID[$5]}" "${6:-}" | fetch "$1"; }
one='(v["refs"][0]["result"], v["blobs_fetched"], v["absent_count"])'
result='v["refs"][0]["result"]'
raw() { get "/$1/api/blob/$2/$3?raw"; }
contains() { local n; for n in $3; do [[ " $2 " = *" $n "* ]] || fail "$1: no $n"; done; echo "ok   $1"; }
lacks() { local n; for n in $3; do [[ " $2 " != *" $n "* ]] || fail "$1: has $n"; done; echo "ok   $1"; }

first_fetch() {
	local r=o/first-fetch before
	check "first fetch: result" "$(first $r $TLS/git/bitmap.git | pick "$one")" "('updated', 3, 3)"
	check "first fetch: file contents" "$(blobs $r)" "$(ids =a3 =b3 =x1)"
	check "first fetch: commits and trees" "$(in_cache $r | sed -n '/^blob/!s/.* //p' | sort | xargs)" \
		"$(from_remote bitmap rev-list --objects --no-object-names --filter=blob:none "${ID[c3]}" | sort | xargs)"
	check "first fetch: bucket" "$(in_bucket $r)" "$(in_cache $r | cut -d' ' -f2 | sort -u)"
	check "first fetch: manifest" "$(manifest $r | json '(d["format"], d["record"]["count"])')" "(1002, 3)"
	check "first fetch: log" "$(in_service minio mc ls "local/wgproto/repos/$(folder $r)/log/" | wc -l)" 1
	check "first fetch: record" "$(absent $r)" "$(ids =a1 =a2 =old1)"
	check "first fetch: tree" "$(get "/$r/api/tree/${ID[c3]}" | sed '$d' | json '" ".join(sorted(e["name"] for e in d["entries"]))')" "a.txt b.txt dir"
	check "first fetch: read a.txt" "$(raw $r "${ID[c3]}" a.txt)" $'a3\n\n200'
	check "first fetch: read b.txt" "$(raw $r "${ID[c3]}" b.txt)" $'b3\n\n200'
	check "first fetch: read dir/x.txt" "$(raw $r "${ID[c3]}" dir/x.txt)" $'x1\n\n200'

	create o/nofilter; before=$(digest o/nofilter)
	check "first fetch: no filter" "$(body $HTTP/git/nofilter.git refs/heads/main "${ID[c3]}" "" "${ID[c3]}" | fetch o/nofilter | code)" "422 filter_unsupported"
	check "first fetch: no filter, manifest" "$(digest o/nofilter)" "$before"

	create o/plain
	client 'cd "$(mktemp -d)"; git clone -q "$1" w; git -C w push -q http://walgit:8080/o/plain.git "$2:refs/heads/main"' $HTTP/git/plain.git "${ID[c3]}"
	check "first fetch: repository without a record" "$(manifest o/plain | json '(d["format"], d["record"])')" "(1002, None)"
	clean_cache
}

maintenance() {
	local r=o/maintenance url=$TLS/git/plain.git private objects names field n i
	first $r $url | pick "$result" >/dev/null
	private=$(client 'cd "$(mktemp -d)"; git clone -q "$1" w; cd w; echo private >p; git add p; git commit -qm p
		git push -q "http://walgit:8080/$2.git" HEAD:refs/private/u1/w1/head; git rev-parse HEAD' $HTTP/git/plain.git $r)
	in_service remote sh -c ': >/srv/log/packets'
	check "maintenance: fetch c4" "$(next $r $url c4 c3 c3 | pick "$one")" "('updated', 1, 2)"
	n=$(in_service remote grep -c 'upload-pack< have ' /srv/log/packets) || fail "maintenance: no have line"
	check "maintenance: private ID at the remote" "$(in_service remote grep -c "$private" /srv/log/packets || true)" 0
	check "maintenance: fetch c5" "$(next $r $url c5 c4 c3 | pick "$one")" "('updated', 1, 2)"
	printf '[upstream]\ngit = "%s"\n' "$url" | AS=RULE_ADMIN_TOKEN call PUT "/$r/api/settings" --data-binary @- | tail -n 1 | grep -qx 200 || fail "maintenance: settings"
	objects=$(in_cache $r); names=$(refs $r); field=$(manifest $r | json 'd["record"]')
	for i in 1 2; do
		audit $r
		check "maintenance: repair $i" "$(op $r repair | pick '"objects" in v')" False
		n=$(manifest $r | json 'd["packs"]')
		check "maintenance: compaction $i" "$(compact $r)" "('served', None)"
		[ $i = 2 ] || [ "$(manifest $r | json 'd["packs"]')" != "$n" ] || fail "maintenance: the first compaction kept all packs"
		op $r checkpoint | pick '"at_seq" in v' >/dev/null
	done
	audit $r
	cold walgit cache
	check "maintenance: objects" "$(in_cache $r)" "$objects"
	check "maintenance: refs" "$(refs $r)" "$names"
	check "maintenance: field 1001" "$(manifest $r | json 'd["record"]')" "$field"
	lacks "maintenance: excluded contents" "$(blobs $r)" "$(ids =a2 =old1)"
}

new_server() { # continues with the repository and the cold server of maintenance
	local r=o/maintenance url=$TLS/git/plain.git names before out
	check "new server: read a.txt" "$(raw $r "${ID[c5]}" a.txt)" $'a1-edited\n\n200'
	check "new server: read b.txt" "$(raw $r "${ID[c5]}" b.txt)" $'b3\n\n200'
	audit $r
	names=$(absent $r)
	check "new server: back to c3" "$(next $r $url c3 c5 c3 accept | pick "$result")" updated
	check "new server: forward to c5" "$(next $r $url c5 c3 c3 | pick "$result")" updated
	check "new server: record" "$(absent $r)" "$names"
	check "new server: fetched" "$(record $r | json 'd["ranges"][0][:3]')" "['refs/heads/main', '${ID[c3]}', '${ID[c3]}']"
	before=$(digest $r)
	cold walgit-base cache-base
	# Each new repository has a storage ID, so the older server refuses it with and without a record.
	for out in "/o/plain/api/tree/${ID[c3]}" "/$r/api/tree/${ID[c5]}" "/$r.git/info/refs?service=git-upload-pack"; do
		out=$(SERVER=walgit-base get "$out")
		check "new server: base image, status" "${out##*$'\n'}" 500
		[[ $out = *"unsupported manifest format 1002"* ]] || fail "new server: base image: $out"
	done
	check "new server: base image, manifest" "$(digest $r)" "$before"
	compose rm -sf walgit-base >/dev/null 2>&1
}

filtered_push() {
	local r=o/push q1 q2 before out
	first $r $TLS/git/plain.git '["**", "!*.png"]' | pick "$result" >/dev/null
	read -r q1 q2 < <(client 'rm -rf /tmp/work; git clone -q "$1" /tmp/work; cd /tmp/work
		echo i1 >logo.png; echo i2 >B.PNG; echo b4 >b.txt; echo e1 >same.txt; echo e1 >same.png; git add .; git commit -qm q1
		git rm -q logo.png; git commit -qm q2; echo $(git rev-parse HEAD~1 HEAD)' $HTTP/git/plain.git)
	client 'git -C /tmp/work push -q "http://walgit:8080/$1.git" HEAD:refs/heads/ws' $r
	contains "push: required contents" "$(blobs $r)" "$(ids =b4 =e1)"
	lacks "push: serving copy" "$(blobs $r)" "$(ids =i1 =i2)"
	lacks "push: bucket" "$(in_bucket $r | xargs)" "$(ids =i1 =i2)"
	contains "push: record" "$(absent $r)" "$(ids =i1 =i2)"
	check "push: name in the tree" "$(get "/$r/api/tree/$q1" | sed '$d' | json '[e["sha"] for e in d["entries"] if e["name"] == "logo.png"][0]')" "${ID[=i1]}"
	audit $r; compact $r >/dev/null; audit $r
	cold walgit cache
	lacks "push: new server" "$(blobs $r)" "$(ids =i1 =i2)"

	before=$(digest $r)
	out=$(client 'cd /tmp/work; git mv B.PNG B.txt; git commit -qm q3; ! git push "http://walgit:8080/$1.git" HEAD:refs/heads/ws 2>&1' $r) || fail "push: the push of q3 succeeded"
	[[ $out = *"missing content for permitted paths: ${ID[=i2]}"* ]] || fail "push: refusal: $out"
	check "push: manifest after a refusal" "$(digest $r)" "$before"
	out='{"version":1,"rules":[{"name":"locked","match":{"refs":["refs/heads/locked"]},"effect":{"protect":{"restricts":["create","update","delete"]}}}]}'
	check "push: policy" "$(AS=RULE_ADMIN_TOKEN call PUT "/$r/api/policy" --data-binary @- <<<"$out" | tail -n 1)" 204
	client '! git -C /tmp/work push -q "http://walgit:8080/$1.git" "$2:refs/heads/locked" 2>/dev/null' $r "$q1" || fail "push: the policy accepted the push"
	# The body stops in the pack, and the connection ends after 3 s. 116 is the length of the first line.
	client 'cd /tmp/work; head -c 60000 /dev/urandom >big.png; git add .; git commit -qm cut
		{ printf "%04x%040d %s refs/heads/cut\0 report-status\n0000" 116 0 "$(git rev-parse HEAD)"
			git rev-parse HEAD | git pack-objects --revs --stdout -q; } >/tmp/push
		{ head -c 30000 /tmp/push; sleep 10; } | timeout 3 curl -s -o /dev/null -X POST -T - -H "Authorization: Bearer $RULE_TOKEN" \
			-H "Content-Type: application/x-git-receive-pack-request" "http://walgit:8080/$1.git/git-receive-pack" || [ $? = 124 ]' $r || fail "push: unfinished push"
	clean_cache
	check "push: manifest after step 8" "$(digest $r)" "$before"
	client 'git -C /tmp/work push -q http://walgit:8080/o/plain.git "$1:refs/heads/ws"' "$q2"
	contains "push: repository without a record" "$(blobs o/plain)" "$(ids =i1 =i2)"
}

# set_rule <repository>: at most 8 bytes, and only text.
set_rule() {
	check "$1: rule" "$(printf '[contents]\nmax_file_bytes = 8\ntext_only = true\n' |
		AS=RULE_ADMIN_TOKEN call PUT "/$1/api/settings" --data-binary @- | tail -n 1)" 200
}
refusals() { record "$1" | json '(d["version"], sorted(d["refused"].items()))'; }
# expect_refusals <ID>:<reason>:<size>...: the same form as refusals. VERSION is the version of the record.
expect_refusals() { VERSION=${VERSION:-2} python3 -c '
import os, sys
rows = (a.split(":") for a in sys.argv[1:])
print((int(os.environ["VERSION"]), sorted((i, [r, int(s)]) for i, r, s in rows)))' "$@"; }
# shown <repository> <commit> <path>: the fields of the blob API without the contents.
shown() { get "/$1/api/blob/$2/$3" | sed '$d' | json '(d["size"], d.get("too_large"), d.get("binary"), "contents" in d)'; }

contents_rule() {
	local r=o/ruled url=$TLS/git/ruled.git data tree long push new out n
	data=$(printf 'u\0\n' | git hash-object --stdin); tree=$(printf 'w\0\n' | git hash-object --stdin)
	long=$(git hash-object --stdin <<<0123456789)
	create $r; set_rule $r
	# A fetch: refused contents in the range and in the tree of the tip.
	check "rule: fetch u1" "$(body $url refs/heads/main "${ID[u1]}" "" "${ID[u1]}" | fetch $r | pick "$result")" updated
	check "rule: record of u1" "$(refusals $r)" "$(expect_refusals "$data:binary:3" "$long:too_large:11")"
	in_service remote sh -c ': >/srv/log/packets'
	check "rule: fetch u2" "$(next $r $url u2 u1 u1 | pick "$result")" updated
	check "rule: the remote got the new ID" "$(in_service remote grep -c "want $tree" /srv/log/packets)" 1
	for n in $data $long; do
		check "rule: no second request for $n" "$(in_service remote grep -c "want $n" /srv/log/packets || true)" 0
	done
	check "rule: record of u2" "$(refusals $r)" \
		"$(expect_refusals "$data:binary:3" "$tree:binary:3" "$long:too_large:11")"
	check "rule: file contents" "$(blobs $r)" "$(ids =r1a =x1)"
	lacks "rule: bucket after the fetch" "$(in_bucket $r | xargs)" "$data $tree $long"
	audit $r

	# Reads: a refused, an excluded and a stored content.
	check "rule: read a large content" "$(shown $r "${ID[u2]}" long.txt)" "(11, True, None, False)"
	check "rule: read a binary content" "$(shown $r "${ID[u2]}" tree.bin)" "(3, None, True, False)"
	out=$(get "/$r/api/blob/${ID[u2]}/tree.bin" -o /dev/null -D - | tr -d '\r' | sed -n 's/^cache-control: //Ip')
	check "rule: no cache for a refused content" "$out" no-store
	check "rule: read an excluded content" "$(status GET "/$r/api/blob/${ID[c1]}/a.txt")" 404
	check "rule: read a stored content" "$(raw $r "${ID[u2]}" a.txt)" $'r1a\n\n200'

	# A push to a repository without a record. The first refused content makes the record.
	r=o/ruled-push
	create $r; set_rule $r
	client 'rm -rf /tmp/ruled; git clone -q "$1" /tmp/ruled
		git -C /tmp/ruled push -q "http://walgit:8080/$2.git" HEAD:refs/heads/ws' $HTTP/git/plain.git $r
	check "rule: a push of permitted contents" "$(manifest $r | json 'd["record"]')" None
	push=$(client 'cd /tmp/ruled; printf "p\0\n" >code.ts; echo 9876543210 >notes.md; echo text >image.png
		git add .; git commit -qm p; git push -q "http://walgit:8080/$1.git" HEAD:refs/heads/ws; git rev-parse HEAD' $r)
	data=$(printf 'p\0\n' | git hash-object --stdin); long=$(git hash-object --stdin <<<9876543210)
	new=$(git hash-object --stdin <<<text)
	check "rule: ref after the push" "$(refs $r | sed -n 's|\trefs/heads/ws$||p')" "$push"
	check "rule: record of the push" "$(refusals $r)" "$(expect_refusals "$data:binary:3" "$long:too_large:11")"
	contains "rule: stored content of the push" "$(blobs $r)" "$new"
	lacks "rule: bucket after the push" "$(in_bucket $r | xargs)" "$data $long"
	check "rule: read a refused content of the push" "$(shown $r "$push" notes.md)" "(11, True, None, False)"
	audit $r; compact $r >/dev/null; audit $r
	cold walgit cache
	lacks "rule: new server" "$(blobs $r)" "$data $long"
	check "rule: read on the new server" "$(shown $r "$push" code.ts)" "(3, None, True, False)"
	clean_cache
}

# push_each <repository> <script> <ref>...: each ref has its own work tree. The script changes the
# files of work tree $n, and then a commit goes to the ref. Prints the commits.
push_each() {
	client 'repo=$1 script=$2 n=0; shift 2
		for ref in "$@"; do
			n=$((n + 1)); dir=/tmp/$repo/$n
			[ -d "$dir" ] || git init -q "$dir"
			cd "$dir"; eval "$script"; git add -A; git commit -qm "$n"
			git push -q "http://$SERVER:8080/$repo.git" "+HEAD:$ref"; git rev-parse HEAD
		done' "$@"
}
# The command has its own cache, because the server uses the other one.
wal_command() {
	in_service walgit sh -c 'WALGIT__CACHE__DIR=$(mktemp -d); export WALGIT__CACHE__DIR RUST_LOG=off
		trap "rm -rf $WALGIT__CACHE__DIR" EXIT; walgit wal "$@" 2>&1' wal "$@"
}
drop_refusals() { wal_command drop-refusals "$@"; }
downgrade_record() { wal_command downgrade-record "$@"; }

# The return to an image that cannot read version 2 of the record. The second repository has only tags.
return_refusals() {
	local r n out before names ids commit other old=walgit-return
	local -A of=([o/return]="refs/heads/main refs/tags/v1 refs/private/u/w" [o/return-tags]="refs/tags/v1 refs/tags/v2 refs/tags/v3")
	local -A listed absents
	local -a want
	client 'rm -rf /tmp/o' # the work trees of an earlier run
	for r in "${!of[@]}"; do
		create $r; push_each $r 'echo small >a.txt' ${of[$r]} >/dev/null
		set_rule $r
		push_each $r 'printf "b$n\0\n" >data.bin; echo "0123456789$n" >long.txt' ${of[$r]} >/dev/null
		want=()
		for n in 1 2 3; do
			want+=("$(printf "b$n\0\n" | git hash-object --stdin):binary:4" "$(git hash-object --stdin <<<"0123456789$n"):too_large:12")
		done
		check "return: $r: record with reasons" "$(refusals $r)" "$(expect_refusals "${want[@]}")"
	done

	cold $old cache-return
	for r in "${!of[@]}"; do
		# The older image refuses the settings first. Without them, it refuses the record.
		out=$(SERVER=$old op $r fsck)
		[[ $out = error* && $out = *"section [contents] may not be set"* ]] || fail "return: $r: audit with a rule: $out"
		before=$(digest $r)
		! out=$(drop_refusals $r --apply) || fail "return: $r: the command accepted a rule"
		[[ $out = *"has a contents rule"* ]] || fail "return: $r: command with a rule: $out"
		check "return: $r: no change with a rule" "$(digest $r)" "$before"

		# A section that turns nothing on: the older image refuses it too.
		printf '[contents]\ntext_only = false\n' | AS=RULE_ADMIN_TOKEN call PUT "/$r/api/settings" --data-binary @- >/dev/null
		out=$(SERVER=$old op $r fsck)
		[[ $out = error* && $out = *"section [contents] may not be set"* ]] || fail "return: $r: audit with an empty rule: $out"
		before=$(digest $r)
		! out=$(drop_refusals $r --apply) || fail "return: $r: the command accepted an empty rule"
		[[ $out = *"remove the section [contents]"* ]] || fail "return: $r: command with an empty rule: $out"
		check "return: $r: no change with an empty rule" "$(digest $r)" "$before"
		check "return: $r: rule off" "$(AS=RULE_ADMIN_TOKEN status DELETE "/$r/api/settings")" 200

		before=$(digest $r)
		out=$(SERVER=$old op $r fsck)
		[[ $out = error* && $out = *"unsupported version 2"* ]] || fail "return: $r: audit of the older image: $out"
		out=$(SERVER=$old client '! git -C "/tmp/$1/1" push "http://$SERVER:8080/$1.git" HEAD:refs/tags/other 2>&1' $r) ||
			fail "return: $r: the older image accepted a push"
		[[ $out = *"unsupported version 2"* ]] || fail "return: $r: push to the older image: $out"
		check "return: $r: the older image changes nothing" "$(digest $r)" "$before"
	done
	compose rm -sf $old >/dev/null 2>&1

	for r in "${!of[@]}"; do
		before=$(digest $r); listed[$r]=$(refs $r); absents[$r]=$(absent $r)
		names=$(record $r | json '"\n".join(f"{i} {v[0]} {v[1]}" for i, v in sorted(d["refused"].items()))')
		check "return: $r: list" "$(drop_refusals $r | grep -E '^[0-9a-f]{40} ')" "$names"
		check "return: $r: no change without --apply" "$(digest $r)" "$before"
		out=$(drop_refusals $r --apply) || fail "return: $r: --apply: $out"
		check "return: $r: list with --apply" "$(grep -E '^[0-9a-f]{40} ' <<<"$out")" "$names"
		check "return: $r: record without reasons" "$(refusals $r)" "(1, [])"
		check "return: $r: absent contents" "$(absent $r)" "${absents[$r]}"
		check "return: $r: refs" "$(refs $r)" "${listed[$r]}"
		before=$(digest $r)
		contains "return: $r: second run" "$(drop_refusals $r --apply)" "nothing"
		check "return: $r: no change in the second run" "$(digest $r)" "$before"
	done

	compose stop walgit >/dev/null 2>&1
	cold $old cache-return
	for r in "${!of[@]}"; do
		SERVER=$old audit $r; SERVER=$old compact $r >/dev/null; SERVER=$old audit $r
		check "return: $r: refs on the older image" "$(SERVER=$old refs $r)" "${listed[$r]}"
		ids=$(SERVER=$old push_each $r 'echo "new$n" >new.txt' ${of[$r]} | sort)
		check "return: $r: pushes to the older image" "$(SERVER=$old refs $r | grep -v -e HEAD -e '\^{}' | cut -f1)" "$ids"
		check "return: $r: absent contents after the pushes" "$(absent $r)" "${absents[$r]}"
	done

	# A renamed file: git does not send its content, because the older commit has it.
	r=o/return; before=$(digest $r); n=$(git hash-object --stdin <<<01234567891)
	commit=$(client 'git -C "/tmp/$1/1" rev-parse HEAD' $r)
	out=$(SERVER=$old client 'cd "/tmp/$1/1"; git mv long.txt moved.txt; git commit -qm moved
		! git push "http://$SERVER:8080/$1.git" HEAD:refs/heads/main 2>&1' $r) || fail "return: the older image accepted the rename"
	[[ $out = *"missing content for permitted paths: $n"* ]] || fail "return: rename: $out"
	check "return: no change after the rename" "$(digest $r)" "$before"
	check "return: read an absent content" "$(SERVER=$old status GET "/$r/api/blob/$commit/long.txt")" 404
	check "return: read a stored content" "$(SERVER=$old raw $r "$commit" a.txt)" $'small\n\n200'

	# A repository without the older commits sends the content. Then the rename has it too.
	SERVER=$old client 'rm -rf /tmp/sent; git init -q /tmp/sent; cd /tmp/sent; echo 01234567891 >sent.txt
		git add .; git commit -qm sent; git push -q "http://$SERVER:8080/$1.git" HEAD:refs/heads/sent' $r
	lacks "return: the sent content is not absent" "$(absent $r)" "$n"
	contains "return: the sent content is in the bucket" "$(in_bucket $r | xargs)" "$n"
	other=$(SERVER=$old client 'cd "/tmp/$1/1"; git push -q "http://$SERVER:8080/$1.git" HEAD:refs/heads/main; git rev-parse HEAD' $r)
	contains "return: rename after the content" "$(SERVER=$old refs $r | xargs)" "$other"
	SERVER=$old audit $r

	compose rm -sf $old >/dev/null 2>&1
	cold walgit cache
	for r in "${!of[@]}"; do
		audit $r; ids=$(push_each $r 'echo "last$n" >last.txt' ${of[$r]} | xargs)
		contains "return: $r: pushes to the new image" "$(refs $r | xargs)" "$ids"
		audit $r
	done
	clean_cache
}

# The return to an image that cannot read version 3 of the record. The rule and the range of main stay.
return_bare() {
	local r=o/return-bare url=$TLS/git/plain.git old=walgit-bare main=refs/heads/main other=refs/heads/other
	local data refused range names listed before out tip
	create $r; set_rule $r
	check "bare: fetch main" "$(body $url $main "${ID[c3]}" "" "${ID[c3]}" | fetch $r | pick "$result")" updated
	check "bare: fetch other" "$(body $url $other "${ID[c5]}" "" - | fetch $r | pick '(v["refs"][0]["result"], v["blobs_fetched"])')" "('updated', 0)"
	client 'rm -rf /tmp/o/return-bare' # the work tree of an earlier run
	push_each $r 'printf "b\0\n" >data.bin' refs/heads/ws >/dev/null
	data=$(printf 'b\0\n' | git hash-object --stdin); refused=$data:binary:3
	range="[['$main', '${ID[c3]}', '${ID[c3]}', '$url']]"
	check "bare: record" "$(refusals $r)" "$(VERSION=3 expect_refusals "$refused")"
	check "bare: entries without contents" "$(record $r | json 'd["bare"]')" "['$other']"
	contains "bare: absent contents" "$(absent $r)" "$(ids =a1 =a2 =old1 =a1-edited)"
	audit $r

	# A clone of the remote, on the commit of the ref without contents.
	client 'rm -rf /tmp/bare; git clone -q "$1" /tmp/bare; cd /tmp/bare; git fetch -q origin "$2"; git checkout -q FETCH_HEAD
		echo new >new.txt; git add .; git commit -qm new' $HTTP/git/plain.git "${ID[c5]}"
	tip=$(client 'git -C /tmp/bare rev-parse HEAD')
	cold $old cache-bare
	before=$(digest $r)
	out=$(SERVER=$old op $r fsck)
	[[ $out = error* && $out = *"unsupported version 3"* ]] || fail "bare: audit of the older image: $out"
	out=$(SERVER=$old client '! git -C /tmp/bare push "http://$SERVER:8080/$1.git" "HEAD:$2" 2>&1' $r $other) ||
		fail "bare: the older image accepted a push"
	[[ $out = *"unsupported version 3"* ]] || fail "bare: push to the older image: $out"
	check "bare: the older image changes nothing" "$(digest $r)" "$before"
	compose rm -sf $old >/dev/null 2>&1

	listed=$(refs $r); names=$(absent $r)
	contains "bare: list" "$(downgrade_record $r | xargs)" "$other ${ID[c5]} $url"
	check "bare: no change without --apply" "$(digest $r)" "$before"
	out=$(downgrade_record $r --apply) || fail "bare: --apply: $out"
	check "bare: record after the command" "$(refusals $r)" "$(expect_refusals "$refused")"
	check "bare: ranges after the command" "$(record $r | json 'd["ranges"]')" "$range"
	check "bare: absent contents after the command" "$(absent $r)" "$names"
	check "bare: refs after the command" "$(refs $r)" "$listed"
	before=$(digest $r)
	out=$(downgrade_record $r --apply) || fail "bare: second run: $out"
	[[ $out = *"nothing to do"* ]] || fail "bare: second run: $out"
	check "bare: no change in the second run" "$(digest $r)" "$before"

	compose stop walgit >/dev/null 2>&1
	cold $old cache-bare
	SERVER=$old audit $r; SERVER=$old compact $r >/dev/null; SERVER=$old audit $r
	SERVER=$old client 'git -C /tmp/bare push -q "http://$SERVER:8080/$1.git" "HEAD:$2"' $r $other
	contains "bare: push to the older image" "$(SERVER=$old refs $r | tr '\t\n' '= ')" "$tip=$other"
	check "bare: absent contents after the push" "$(absent $r)" "$names"
	SERVER=$old audit $r

	compose rm -sf $old >/dev/null 2>&1
	cold walgit cache
	audit $r
	check "bare: fetch other again" "$(body $url $other "${ID[c5]}" "$tip" - accept | fetch $r | pick "$result")" updated
	check "bare: record after the new fetch" "$(refusals $r)" "$(VERSION=3 expect_refusals "$refused")"
	check "bare: entries after the new fetch" "$(record $r | json 'd["bare"]')" "['$other']"
	check "bare: absent contents after the new fetch" "$(absent $r)" "$names"
	audit $r; clean_cache
}

# list <url> [seconds]: "<status> <code>: <text>" of the list of refs, or "200 " and the JSON text.
list() {
	local out
	out=$(CRED=${CRED:-} python3 -c '
import json, os, sys
b = dict(remote=sys.argv[1], timeout_seconds=int(sys.argv[2]))
if os.environ["CRED"]: b["credential"] = json.loads(os.environ["CRED"])
print(json.dumps(b))' "$1" "${2:-60}" | call POST /api/v1/remote-refs --data-binary @-)
	echo "${out##*$'\n'} ${out%$'\n'*}"
}
# refused <name> <url> <start of the answer>: also prints the answer, for the report.
refused() {
	local out; out=$(list "$2"); no_secret "remote refs: $1" <<<"$out"
	[[ $out = "$3"* ]] || fail "remote refs: $1: $out"
	echo "ok   remote refs: $1: $out"
}
# The access log of the remote. It is up to 4 s late, so the line of a last request marks its end.
access() {
	in_service remote sh -c 'mark=/mark-$(cat /proc/sys/kernel/random/uuid)
		wget -q -O /dev/null "http://127.0.0.1:8080$mark" 2>/dev/null
		for i in $(seq 100); do
			! grep -qF "$mark" /srv/log/access || exec grep -v "GET /mark-" /srv/log/access
			sleep 0.1
		done; exit 1' || fail "access log of the remote"
}
token() { python3 -c 'import json, sys; print(json.dumps(dict(kind="https_token", username="reader", token=sys.argv[1])))' "$1"; }
key() { python3 -c 'import json, sys; print(json.dumps(dict(kind="ssh_key", private_key=sys.argv[1] + "\n", known_hosts=sys.argv[2] + "\n")))' "$1" "$2"; }

remote_refs() {
	local good wrong user other host known bad ip out n ssh=ssh://git@remote:2222/srv/git/plain.git private=$TLS/private/plain.git
	good=$(token "$RULE_REMOTE_TOKEN"); wrong=$(token wrong-value)
	user=$(in_service remote cat /run/keys/user); other=$(in_service remote cat /run/keys/wrong)
	host=$(in_service remote cut -d' ' -f1,2 /etc/ssh/ssh_host_ed25519_key.pub); bad=$(in_service remote cut -d' ' -f1,2 /run/keys/user.pub)
	known="[remote]:2222 $host"
	n=$(from_remote plain for-each-ref --format='%(refname) %(objectname)' refs/heads refs/tags)
	for out in "$good|$private" "$(key "$user" "$known")|$ssh"; do
		out=$(CRED=${out%|*} list "${out##*|}"); [ "${out%% *}" = 200 ] || fail "remote refs: list: $out"
		check "remote refs: list" "$(json '"\n".join([d["head"]] + [r["name"] + " " + r["sha"] for r in d["refs"]])' <<<"${out#* }")" "refs/heads/main"$'\n'"$n"
	done
	CRED=$wrong refused "wrong token" $private "502 remote_auth_failed: authentication failed"
	refused "no token" $private "502 remote_auth_failed: authentication failed"
	refused "certificate of another issuer" https://remote:8444/git/plain.git "502 remote_tls_failed"
	CRED=$(key "$other" "$known") refused "wrong key" $ssh "502 remote_auth_failed: authentication failed"
	CRED=$(key "$user" "[remote]:2222 $bad") refused "wrong host key" $ssh "502 remote_host_key_mismatch"
	CRED=$(key "$user" "remote $host") refused "unknown host" $ssh "502 remote_host_key_mismatch"
	CRED=$(key "$user" "$known") refused "absent repository, SSH" ssh://git@remote:2222/srv/git/none.git "502 remote_not_found"
	refused "absent repository, HTTP" $HTTP/git/none.git "502 remote_not_found"
	refused "closed port" https://remote:1/SSL_x/ "502 remote_unreachable"
	refused "private address" https://other:8443/git/plain.git "422 remote_refused"
	for out in "public-first 1.1.1.1 10.255.255.1" "private-first 10.255.255.1 8.8.8.8"; do
		n=${out%% *}
		check "remote refs: addresses of $n" "$(in_service walgit getent ahosts "$n" | awk '!seen[$1]++ {print $1}' | xargs)" "${out#* }"
		refused "one private address, $n" "https://$n/git/plain.git" "422 remote_refused"
	done
	refused "only a public address, no route" https://public/git/plain.git "502 remote_unreachable"
	refused "HTTP to another host" http://other:8080/git/plain.git "422 remote_refused"
	refused "file URL" file:///srv/git/plain.git "422 remote_refused"
	n=$(access | grep -vc /moved/)
	refused "redirect" $HTTP/moved/plain.git "502 remote_failed"
	out=$(access); check "remote refs: second host" "$(grep -vc /moved/ <<<"$out")" "$n"
	grep -q /moved/ <<<"$out" || fail "remote refs: no request for the redirect"

	compose pause remote >/dev/null 2>&1
	out=$(list $HTTP/git/plain.git 5)
	compose unpause remote >/dev/null 2>&1
	check "remote refs: time limit" "$out" "504 limit_exceeded: time limit reached"
	no_child; clean_cache
	compose logs --no-color walgit 2>&1 | no_secret "remote refs: log"
	get /o/plain/api/tasks | no_secret "remote refs: tasks"
	echo "ok   remote refs: no secret, no process, no file"
}

# marks <repository>: the number of marked contents. mark <repository> <start>...: a request that keeps
# main at c3 with these starts. The first request on a repository only writes a number.
marks() { get "/$1/api/unused-contents" | sed '$d' | json 'd["marked"]["objects"]'; }
mark() {
	local r=$1 i state starts out; shift
	starts=$(for i in "$@"; do echo "\"${ID[$i]}\""; done | paste -sd,)
	for i in 1 2; do
		state=$(get "/$r/api/unused-contents" | sed '$d' | json 'd["state"]')
		out=$(AS=RULE_ADMIN_TOKEN task POST "/$r/api/unused-contents" --data-binary @- \
			<<<"{\"state\":$state,\"dry_run\":false,\"refs\":[{\"name\":\"refs/heads/main\",\"sha\":\"${ID[c3]}\",\"starts\":[$starts]}]}")
		[ "$(code <<<"$out")" = "409 state_changed" ] || break
	done
	[[ $out = result* ]] || fail "$r: mark: $out"
}
# Each object ID in a pack of the bucket, also in a retired one.
in_store() {
	local c dir; dir=$(folder "$1")
	for c in $(in_service minio mc ls "local/wgproto/repos/$dir/wal/" | sed -n 's/.* \([0-9a-f]*\)\.idx$/\1/p'); do
		object "$dir/wal/$c.idx" | git -C "$ROOT" show-index | cut -d' ' -f2
	done | sort -u | xargs
}
# The delay is 1 s. The new packs have none of the marked contents.
delete_unused() {
	sleep 2
	check "$1: delete" "$(op "$1" delete-unused | pick '(v["result"], v["objects"])')" "$2"
}

unused_contents() {
	local r=o/unused url=$TLS/git/plain.git main=refs/heads/main gone i out
	gone=$(ids =a1 =a2 =old1)
	create $r
	check "unused: fetch" "$(body $url $main "${ID[c3]}" "" "${ID[c1]}" | fetch $r | pick "$one")" "('updated', 6, 0)"
	mark $r c3
	check "unused: marks" "$(marks $r)" 3
	check "unused: read a marked content" "$(raw $r "${ID[c1]}" a.txt)" $'a1\n\n200'
	audit $r

	# The need comes back, by a fetch and by a push. No content moves.
	check "unused: fetch from c1" "$(body $url $main "${ID[c3]}" "${ID[c3]}" "${ID[c1]}" | fetch $r | pick 'v["blobs_fetched"]')" 0
	check "unused: marks after the fetch" "$(marks $r)" 0
	mark $r c3
	client 'rm -rf /tmp/unused; git clone -q "$1" /tmp/unused
		git -C /tmp/unused push -q "http://walgit:8080/$2.git" "$3:refs/heads/ws"' $HTTP/git/plain.git $r "${ID[c1]}"
	check "unused: marks after the push" "$(marks $r)" 1
	client 'git -C /tmp/unused push -q "http://walgit:8080/$1.git" :refs/heads/ws' $r

	mark $r c3; delete_unused $r "('deleted', 3)"
	check "unused: absent contents" "$(absent $r)" "$gone"
	check "unused: marks after the delete" "$(marks $r)" 0
	lacks "unused: live packs" "$(in_bucket $r | xargs)" "$gone"
	check "unused: the tree stays" "$(status GET "/$r/api/tree/${ID[c1]}")" 200
	audit $r; compact $r >/dev/null; audit $r
	for i in $(seq 10); do
		sleep 1; out=$(op $r expire-packs)
		[[ $out != result* ]] || break
	done
	[[ $out = result* ]] || fail "unused: expire-packs: $out"
	lacks "unused: all packs of the bucket" "$(in_store $r)" "$gone"
	cold walgit cache
	lacks "unused: new server" "$(blobs $r)" "$gone"
	check "unused: read a deleted content" "$(status GET "/$r/api/blob/${ID[c1]}/a.txt")" 404

	# The contents come back, by a fetch and by a push that sends them.
	check "unused: fetch the deleted contents" "$(body $url $main "${ID[c3]}" "${ID[c3]}" "${ID[c1]}" | fetch $r | pick 'v["blobs_fetched"]')" 3
	check "unused: no absent content" "$(absent $r)" ""
	check "unused: read it again" "$(raw $r "${ID[c1]}" a.txt)" $'a1\n\n200'
	mark $r c3; delete_unused $r "('deleted', 3)"
	client 'rm -rf /tmp/o/unused' # the work tree of an earlier run
	push_each $r 'echo a1 >sent.txt' refs/heads/sent >/dev/null
	check "unused: absent contents after the push" "$(absent $r)" "$(ids =a2 =old1)"
	contains "unused: content of the push" "$(blobs $r)" "$(ids =a1)"
	audit $r; clean_cache
}

# The return with marks, a number and more than one start.
return_marks() {
	local r=o/return-marks url=$TLS/git/plain.git old=walgit-bare main=refs/heads/main kept names out tip
	kept=$(ids =a2 =a3 =b3 =x1)
	create $r
	check "marks: fetch" "$(body $url $main "${ID[c3]}" "" "${ID[c1]}" | fetch $r | pick "$result")" updated
	mark $r c3; delete_unused $r "('deleted', 3)"
	check "marks: fetch from c2" "$(body $url $main "${ID[c3]}" "${ID[c3]}" "${ID[c2]}" | fetch $r | pick 'v["blobs_fetched"]')" 1
	names=$(absent $r)
	client 'rm -rf /tmp/o/return-marks'
	push_each $r 'echo marked >marked.txt' refs/heads/ws >/dev/null
	client 'git -C "/tmp/$1/1" push -q "http://walgit:8080/$1.git" :refs/heads/ws' $r
	mark $r c2 c3
	check "marks: manifest" "$(manifest $r | json '(d["state"] > 0, d["marks"])')" "(True, True)"
	check "marks: record" "$(record $r | json '(d["version"], len(d["more"][0]))')" "(3, 1)"

	out=$(downgrade_record $r --apply) || fail "marks: --apply: $out"
	check "marks: manifest after the command" "$(manifest $r | json '(d["state"], d["marks"])')" "(0, False)"
	check "marks: record after the command" "$(record $r | json '(d["version"], d["more"], d["ranges"][0][:3])')" \
		"(1, [[]], ['$main', '${ID[c3]}', '${ID[c3]}'])"
	check "marks: absent contents after the command" "$(absent $r)" "$names"
	out=$(downgrade_record $r --apply) || fail "marks: second run: $out"
	[[ $out = *"nothing to do"* ]] || fail "marks: second run: $out"

	compose stop walgit >/dev/null 2>&1
	cold $old cache-bare
	SERVER=$old audit $r; SERVER=$old compact $r >/dev/null; SERVER=$old audit $r
	tip=$(SERVER=$old client 'rm -rf /tmp/marks; git clone -q "$1" /tmp/marks; cd /tmp/marks; echo new >new.txt
		git add .; git commit -qm new; git push -q "http://$SERVER:8080/$2.git" HEAD:refs/heads/ws; git rev-parse HEAD' $HTTP/git/plain.git $r)
	contains "marks: push to the older image" "$(SERVER=$old refs $r | xargs)" "$tip"
	SERVER=$old audit $r
	compose rm -sf $old >/dev/null 2>&1
	cold walgit cache
	contains "marks: no lost content" "$(blobs $r)" "$kept"
	audit $r; clean_cache
}

# ask <url> <seconds> <commit>[=<ref>]...: "<status> <code>: <text>", or "200" and for each entry
# "<exists>[:<reason>]/<contained>[:<reason>]".
ask() {
	local out
	out=$(CRED=${CRED:-} python3 -c '
import json, os, sys
entries = [dict(zip(("sha", "ref"), a.split("="))) for a in sys.argv[3:]]
b = dict(remote=sys.argv[1], timeout_seconds=int(sys.argv[2]), entries=entries)
if os.environ["CRED"]: b["credential"] = json.loads(os.environ["CRED"])
print(json.dumps(b))' "$@" | call POST /api/v1/remote-commits --data-binary @-)
	no_secret "remote commits: answer" <<<"$out"
	[ "${out##*$'\n'}" = 200 ] || { echo "${out##*$'\n'} ${out%$'\n'*}"; return; }
	echo "200 $(json '" ".join("/".join(":".join(e[k] for k in (n, n + "_reason") if k in e) for n in ("exists", "contained")) for e in d["entries"])' <<<"${out%$'\n'*}")"
}
stored() { in_service minio mc ls -r local/wgproto | sort; }

remote_commits() {
	local good user other host bad known n out before i main==refs/heads/main none=7777777777777777777777777777777777777777
	local ssh=ssh://git@remote:2222/srv/git/plain.git private=$TLS/private/plain.git answer
	good=$(token "$RULE_REMOTE_TOKEN"); before=$(stored)
	user=$(in_service remote cat /run/keys/user); other=$(in_service remote cat /run/keys/wrong)
	host=$(in_service remote cut -d' ' -f1,2 /etc/ssh/ssh_host_ed25519_key.pub); bad=$(in_service remote cut -d' ' -f1,2 /run/keys/user.pub)
	known="[remote]:2222 $host"
	# c1 is old, s1 is on another branch, and no repository has the last ID.
	answer="200 yes/yes yes/no no/unknown:commit_absent yes/"
	for n in "HTTPS|$good|$private" "SSH|$(key "$user" "[remote]:2223 $host")|${ssh/2222/2223}" "no filter||$HTTP/git/nofilter.git"; do
		out=${n#*|}
		out=$(CRED=${out%|*} ask "${out##*|}" 60 "${ID[c1]}$main" "${ID[s1]}$main" "$none$main" "${ID[c1]}")
		check "remote commits: ${n%%|*}" "$out" "$answer"
	done
	# Without protocol 2, the refusal of an absent commit proves nothing.
	out=$(CRED=$(key "$user" "$known") ask $ssh 60 "${ID[c1]}$main" "${ID[s1]}$main" "$none$main")
	check "remote commits: SSH without protocol 2" "$out" "200 yes/yes yes/no unknown:refused_by_remote/no"
	out=$(ask $HTTP/git/shallow.git 60 "${ID[c3]}$main" "${ID[c1]}$main" "${ID[s1]}$main")
	check "remote commits: shallow remote" "$out" "200 yes/yes yes/yes yes/unknown:shallow_remote"

	for n in "502 remote_auth_failed|$(token wrong-value)|$private" "502 remote_auth_failed|$(key "$other" "$known")|$ssh" \
		"502 remote_host_key_mismatch|$(key "$user" "[remote]:2222 $bad")|$ssh" "502 remote_unreachable||https://remote:1/r.git"; do
		out=${n#*|}; out=$(CRED=${out%|*} ask "${out##*|}" 60 "${ID[c1]}$main")
		check "remote commits: refusal" "${out%%:*}" "${n%%|*}"
	done
	no_child; clean_cache

	# A kill of the server during a call. The next start deletes the files of the call.
	compose pause remote >/dev/null 2>&1
	CRED=$good ask $private 60 "${ID[c1]}$main" >/dev/null 2>&1 &
	for i in $(seq 50); do
		n=$(in_service walgit find /var/lib/walgit/.remote-access -name 'access-*'); [ -z "$n" ] || break
		sleep 0.1
	done
	compose kill walgit >/dev/null 2>&1; wait $! || true
	compose unpause remote >/dev/null 2>&1
	[ -n "$n" ] || fail "remote commits: no directory during the call"
	compose up -d --wait --wait-timeout 120 walgit >/dev/null 2>&1 || fail "start after the kill"
	check "remote commits: files after the kill" "$(in_service walgit find /var/lib/walgit/.remote-access -name 'access-*')" ""
	no_child; clean_cache
	compose logs --no-color walgit 2>&1 | no_secret "remote commits: log"
	check "remote commits: objects in the bucket" "$(stored)" "$before"
	echo "ok   remote commits: no secret, no process, no file"
}

# accepted <token|key>: how many times the remote accepted this credential for contents or a connection.
accepted() {
	if [ "$1" = token ]; then
		access | { grep -cE ' reader \[[^]]*\] "POST /private/plain\.git/git-upload-pack [^"]*" 200 ' || true; }
	else
		compose logs --no-color remote 2>&1 | grep -F 'Accepted publickey for git from ' |
			grep -cF "$(in_service remote ssh-keygen -lf /run/keys/user.pub | cut -d' ' -f2)" || true
	fi
}

# A fetch of contents with a token and with a key. The wrong credential comes first.
credential_fetch() {
	local n r url good wrong user other known before count now out log
	user=$(in_service remote cat /run/keys/user); other=$(in_service remote cat /run/keys/wrong)
	known="[remote]:2222 $(in_service remote cut -d' ' -f1,2 /etc/ssh/ssh_host_ed25519_key.pub)"
	for n in token key; do
		r=o/with-$n
		if [ $n = token ]; then
			url=$TLS/private/plain.git; good=$(token "$RULE_REMOTE_TOKEN"); wrong=$(token wrong-value)
		else
			url=ssh://git@remote:2222/srv/git/plain.git; good=$(key "$user" "$known"); wrong=$(key "$other" "$known")
		fi
		create $r; before=$(digest $r); count=$(accepted $n)
		# The complete stream, because each packet of it must be without a secret.
		out=$(CRED=$wrong body $url refs/heads/main "${ID[c3]}" "" "${ID[c3]}" | call POST "/$r/api/content-fetch" --data-binary @-)
		no_secret "fetch with a $n: refusal" <<<"$out"
		check "fetch with a $n: wrong $n" "$(last_packet <<<"$out" | sed 's/^error //' | json '(d["status"], d["message"])')" \
			"(502, 'remote_auth_failed: authentication failed')"
		check "fetch with a $n: manifest after the wrong $n" "$(digest $r)" "$before"
		now=$(accepted $n); check "fetch with a $n: the remote refused the wrong $n" "$now" "$count"

		out=$(CRED=$good body $url refs/heads/main "${ID[c3]}" "" "${ID[c3]}" | call POST "/$r/api/content-fetch" --data-binary @-)
		no_secret "fetch with a $n: answer" <<<"$out"
		check "fetch with a $n: result" "$(last_packet <<<"$out" | pick "$one")" "('updated', 3, 3)"
		now=$(accepted $n); [ "$now" -gt "$count" ] || fail "fetch with a $n: the remote did not accept the $n"
		echo "ok   fetch with a $n: the remote accepted the $n"
		check "fetch with a $n: ref" "$(refs $r | tr '\t' ' ')" "${ID[c3]} HEAD"$'\n'"${ID[c3]} refs/heads/main"
		check "fetch with a $n: file contents" "$(blobs $r)" "$(ids =a3 =b3 =x1)"
		check "fetch with a $n: commits and trees" "$(in_cache $r | sed -n '/^blob/!s/.* //p' | sort | xargs)" \
			"$(from_remote plain rev-list --objects --no-object-names --filter=blob:none "${ID[c3]}" | sort | xargs)"
		check "fetch with a $n: bucket" "$(in_bucket $r)" "$(in_cache $r | cut -d' ' -f2 | sort -u)"
		check "fetch with a $n: record" "$(absent $r)" "$(ids =a1 =a2 =old1)"
		audit $r

		out=$(get "/$r/api/tasks"); no_secret "fetch with a $n: tasks" <<<"$out"
		check "fetch with a $n: task records" "$(sed '$d' <<<"$out" | json 'sorted(t["ok"] for t in d["recent"] if t["kind"] == "content-fetch")')" "[False, True]"
	done
	no_child; clean_cache
	log=$(compose logs --no-color walgit 2>&1); no_secret "fetch with a credential: log" <<<"$log"
	for r in o/with-token o/with-key; do
		check "fetch with a credential: log of $r" "$(grep -F '"content fetch"' <<<"$log" | grep -cF "\"$r\"")" 2
	done
	echo "ok   fetch with a credential: no secret, no process, no file"
}

rewritten_ref() {
	local r=o/rewritten-ref url=$TLS/git/plain.git stage=refs/staging/heads/main names range before
	first $r $url | pick "$result" >/dev/null
	names=$(blobs $r); range=$(record $r | json 'd["ranges"]'); before=$(digest $r)
	check "rewritten ref: wrong old ID, stage" "$(next $r $url r1 c2 c3 stage | code)" "409 ref_conflict"
	check "rewritten ref: manifest" "$(digest $r)" "$before"
	check "rewritten ref: stage" "$(next $r $url r1 c3 c3 stage | pick "$result")" staged
	contains "rewritten ref: refs" "$(refs $r | tr '\t\n' '= ')" "${ID[c3]}=refs/heads/main ${ID[r1]}=$stage"
	check "rewritten ref: no new content" "$(blobs $r)" "$names"
	contains "rewritten ref: record" "$(absent $r)" "$(ids =a1 =a2 =old1 =r1a)"
	check "rewritten ref: range" "$(record $r | json 'd["ranges"]')" "$range"
	audit $r; compact $r >/dev/null; audit $r
	before=$(digest $r)
	check "rewritten ref: wrong old ID, accept" "$(next $r $url r1 c2 r1 accept | code)" "409 ref_conflict"
	check "rewritten ref: manifest" "$(digest $r)" "$before"
	check "rewritten ref: accept" "$(next $r $url r1 c3 r1 accept | pick "$result")" updated
	contains "rewritten ref: refs" "$(refs $r | tr '\t\n' '= ')" "${ID[r1]}=refs/heads/main"
	[[ $(refs $r) != *$stage* ]] || fail "rewritten ref: the staging ref stays"
	contains "rewritten ref: required content" "$(blobs $r)" "$(ids =r1a)"
	check "rewritten ref: start" "$(record $r | json 'd["ranges"][0][:2]')" "['refs/heads/main', '${ID[r1]}']"
	audit $r; clean_cache
}

# The contract test of the store and the script tests/e2e.sh, on the host, against the store of this network.
store() {
	local address out
	address=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(compose ps -q minio)")
	in_service minio mc mb --ignore-existing local/contract >/dev/null
	export WALGIT_TEST_S3_ENDPOINT="http://$address:9000" WALGIT_TEST_BUCKET=contract
	out=$(cd "$ROOT" && timeout 1200 cargo test -p walgit-store --test contract s3_contract -- --exact --nocapture 2>&1) || fail "contract: $out"
	[[ $out = *"1 passed"* && $out != *"skipping s3_contract"* ]] || fail "contract: the test did not run: $out"
	echo "ok   store: contract"
	(cd "$ROOT" && timeout 1200 cargo build -q -p walgit-cli)
	out=$(cd "$ROOT" && WALGIT="$ROOT/target/debug/walgit" timeout 600 bash tests/e2e.sh 2>&1) || fail "e2e: $out"
	[[ $out = *"phase 2: S3 backend"*"refs match exactly"*"walgit e2e: PASS"* ]] || fail "e2e: phase 2 did not run"
	echo "ok   store: e2e"
	check "store: contract objects" "$(in_service minio mc ls -r local/contract | grep -c contract-test- || true)" 0
}

git_behavior() { compose exec -T client bash -s <"$HERE/git-behavior.sh"; }

run_tests() {
	fixture; git_behavior
	first_fetch; maintenance; new_server; filtered_push; remote_refs; remote_commits; credential_fetch; rewritten_ref; contents_rule; unused_contents; return_refusals; return_bare; return_marks
	echo "ok   all tests"
}

# expected <clone> <start> <tip>: contents of the tip that no tree of <start>..<tip> has.
expected() {
	comm -23 <(git -C "$1" rev-list --objects --no-object-names "$3" | git -C "$1" cat-file --batch-check='%(objecttype) %(objectname)' | sed -n 's/^blob //p' | sort -u) \
		<({ echo "$2"; git -C "$1" rev-list "$2..$3"; } | while read -r c; do git -C "$1" ls-tree -r "$c"; done | sed -n 's/^[0-9]* blob \([0-9a-f]*\).*/\1/p' | sort -u)
}

# Peaks of the attempt directory and of the anonymous memory, until /tmp/stop exists.
# A file with a second link is a pack of the serving copy and needs no more space.
sampler() {
	in_service walgit bash -c 'disk=0 anon=0
		while [ ! -e /tmp/stop ] && [ $SECONDS -lt 2400 ]; do
			d=$(find /var/lib/walgit/.content-fetch -type f -links 1 -printf "%s\n" 2>/dev/null | awk "{s += \$1} END {print s + 0}")
			a=$(sed -n "s/^anon //p" /sys/fs/cgroup/memory.stat)
			[ "$d" -le "$disk" ] || disk=$d; [ "$a" -le "$anon" ] || anon=$a
			sleep 0.1
		done; echo "$disk $anon"'
}
sent() { in_service remote cat /sys/class/net/eth0/statistics/tx_bytes; }
millis() { echo $(($(date +%s%N) / 1000000)); }

# measured <name> <clone> <tip> <old>: one fetch into o/large, then its numbers.
measured() {
	local r=o/large out from start disk anon oom
	in_service walgit rm -f /tmp/stop
	exec 3< <(sampler)
	from=$(sent); start=$(millis)
	out=$(body $TLS/git/large.git refs/heads/main "$3" "$4" "$FIRST" | fetch $r)
	start=$(($(millis) - start)); from=$(($(sent) - from))
	in_service walgit touch /tmp/stop; read -r disk anon <&3; exec 3<&-
	pick "$result" <<<"$out" >/dev/null
	echo "$1: ms=$start sent_by_remote=$from peak_attempt=$disk peak_anon=$anon"
	echo "$1: $(pick '" ".join(f"{k}={v[k]}" for k in ("bytes", "blobs_fetched", "absent_count"))' <<<"$out")"
	echo "$1: store=$(in_service minio mc du --json "local/wgproto/repos/$r" | json 'd["size"]') record=$(manifest $r | json '(d["record"]["count"], d["record"]["size"])')"
	cmp <(absent $r | tr ' ' '\n') <(expected "$2" "$FIRST" "$3") || fail "$1: the record is not equal to the expected list"
	oom=$(in_service walgit sed -n 's/^oom_kill //p' /sys/fs/cgroup/memory.events); check "$1: ended processes" "$oom" 0
	start=$(millis); audit $r; echo "$1: audit_ms=$(($(millis) - start))"
	clean_cache
}

# measure <bare clone>: a first fetch 20 commits before the tip, then the tip.
measure() {
	local clone=$1 last start
	FIRST=$(git -C "$clone" rev-parse HEAD~20); last=$(git -C "$clone" rev-parse HEAD)
	compose cp "$clone" remote:/srv/git/large.git >/dev/null 2>&1
	in_service remote sh -c 'chown -R git:git /srv/git/large.git; : >/srv/log/packets'
	from_remote large config uploadpack.allowFilter true
	from_remote large config uploadpack.allowAnySHA1InWant true
	cold walgit cache; create o/large
	echo "full: pack=$(git -C "$clone" pack-objects --revs --stdout -q <<<"$last" | wc -c)"
	measured first "$clone" "$FIRST" ""
	measured second "$clone" "$last" "$FIRST"
	start=$(millis); compact o/large >/dev/null
	echo "compact: ms=$(($(millis) - start)) store=$(in_service minio mc du --json local/wgproto/repos/o/large | json 'd["size"]')"
	echo "server: memory_peak=$(in_service walgit cat /sys/fs/cgroup/memory.peak)"
	audit o/large
}

case "${1:-}" in
build) build ;;
up) keys; up ;;
test) keys; run_tests ;;
store) keys; store ;;
measure) keys; measure "${2:?path of a bare clone}" ;;
down) down ;;
all)
	trap 'exit 130' INT; trap 'exit 143' TERM HUP
	trap 'rc=$?; trap "" INT TERM HUP; [ $rc = 0 ] || compose logs --no-color --tail 200 walgit >&2 || true; down; exit $rc' EXIT
	build; keys; up; run_tests; store
	[ -z "${2:-}" ] || measure "$2"
	;;
*) fail "usage: run.sh <build|up|test|store|measure <clone>|down|all [clone]>" ;;
esac
