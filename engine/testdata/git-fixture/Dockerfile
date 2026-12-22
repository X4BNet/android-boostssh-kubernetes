FROM alpine:3.25
RUN apk add --no-cache git git-daemon busybox-extras
COPY gitops/workload.yaml /seed/workload.yaml
COPY git-http-backend.sh /srv/http/cgi-bin/git
RUN chmod 755 /srv/http/cgi-bin/git \
    && git -C /seed init -b main \
    && git -C /seed add workload.yaml \
    && git -C /seed -c user.name=Fixture -c user.email=fixture@example.invalid commit -m fixture \
    && git clone --bare /seed /srv/git/fixture.git
EXPOSE 8080
CMD ["httpd", "-f", "-p", "8080", "-h", "/srv/http"]
