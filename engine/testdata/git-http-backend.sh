#!/bin/sh
export GIT_PROJECT_ROOT=/srv/git
export GIT_HTTP_EXPORT_ALL=1
exec /usr/libexec/git-core/git-http-backend
