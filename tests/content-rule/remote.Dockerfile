# A Git remote for the tests of this directory: smart HTTP, HTTPS and SSH.
FROM alpine:3.21
RUN apk add --no-cache git git-daemon lighttpd lighttpd-mod_auth openssh-server openssl \
	&& adduser -D -h /srv/git -s /usr/bin/git-shell git \
	&& echo 'git:*' | chpasswd -e \
	&& rm -f /etc/ssh/ssh_host_*
COPY lighttpd.conf /etc/lighttpd/remote.conf
COPY make-remotes.sh /usr/local/bin/make-remotes.sh
ENTRYPOINT ["/bin/sh", "/usr/local/bin/make-remotes.sh"]
