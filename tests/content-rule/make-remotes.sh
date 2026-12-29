#!/bin/sh
# Entry point of the test remote: certificates, keys, repositories, servers.
# Each start of a new container makes new certificates and keys.
set -eu

export GIT_AUTHOR_NAME=fixture GIT_AUTHOR_EMAIL=fixture@example.com
export GIT_COMMITTER_NAME=fixture GIT_COMMITTER_EMAIL=fixture@example.com
export GIT_AUTHOR_DATE='1700000000 +0000' GIT_COMMITTER_DATE='1700000000 +0000'

certificate() {
	openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 7 \
		-subj "/CN=$1" -addext 'subjectAltName=DNS:remote' \
		-keyout "/etc/remote-tls/$1.key" -out "/etc/remote-tls/$1.pem" 2>/dev/null
}

commit() { # <name>: records the ID of the new commit under this name
	git add -A
	git commit -q -m "$1"
	git rev-parse HEAD | sed "s/^/$1 /" >>/srv/log/commits
}

fixture() {
	git init -q -b main /tmp/work
	cd /tmp/work
	mkdir dir
	echo a1 >a.txt; echo old1 >old.txt; echo x1 >dir/x.txt; commit c1
	git branch side
	echo a2 >a.txt; rm old.txt; commit c2
	git branch rewritten
	echo a3 >a.txt; echo b3 >b.txt; commit c3
	git branch start
	echo a1 >a.txt; commit c4
	echo a1-edited >a.txt; commit c5
	git checkout -q side; echo s1 >side.txt; commit s1
	git checkout -q rewritten; echo r1a >a.txt; commit r1
	git checkout -q -b ruled
	printf 'u\0\n' >data.bin; echo 0123456789 >long.txt; commit u1
	git rm -q data.bin; printf 'w\0\n' >tree.bin; commit u2
}

bare() { # <name> <bitmaps: true or false>
	git init -q --bare -b main "/srv/git/$1.git"
	git -C /tmp/work push -q "/srv/git/$1.git" \
		main:refs/keep/all rewritten:refs/keep/rewritten side:refs/heads/side start:refs/heads/main
	git -C "/srv/git/$1.git" config uploadpack.allowFilter true
	git -C "/srv/git/$1.git" config uploadpack.allowAnySHA1InWant true
	git -C "/srv/git/$1.git" -c "repack.writeBitmaps=$2" repack -adq
}

mkdir -p /etc/remote-tls /etc/ssh/authorized_keys /run/sshd /srv/git /srv/log /run/keys /trust
certificate trusted
certificate other
cp /etc/remote-tls/trusted.pem /trust/ca.pem
chmod 644 /trust/ca.pem
ssh-keygen -q -t ed25519 -N '' -f /etc/ssh/ssh_host_ed25519_key
ssh-keygen -q -t ed25519 -N '' -f /run/keys/user
ssh-keygen -q -t ed25519 -N '' -f /run/keys/wrong
cp /run/keys/user.pub /etc/ssh/authorized_keys/git
printf 'reader:%s\n' "$RULE_REMOTE_TOKEN" >/srv/log/users
fixture
bare bitmap true
bare plain false
bare nofilter false
bare ruled false
git -C /tmp/work push -q -f /srv/git/ruled.git ruled:refs/heads/main
git -C /srv/git/nofilter.git config uploadpack.allowFilter false
# main ends at c2 here, and side has s1 and c1. The mark at c2 hides that c1 is its parent.
git clone -q --bare --depth 2 --no-single-branch file:///srv/git/plain.git /srv/git/shallow.git
git -C /srv/git/shallow.git config uploadpack.allowFilter true
: >/srv/log/packets
chown -R git:git /srv/git /srv/log
chmod 600 /srv/log/users

lighttpd -f /etc/lighttpd/remote.conf
set -- -D -e -o PasswordAuthentication=no -o KbdInteractiveAuthentication=no \
	-o AllowUsers=git -o AuthorizedKeysFile=/etc/ssh/authorized_keys/%u
# A client can select protocol 2 only at the port 2223.
/usr/sbin/sshd "$@" -p 2223 -o AcceptEnv=GIT_PROTOCOL -o PidFile=none &
exec /usr/sbin/sshd "$@" -p 2222
