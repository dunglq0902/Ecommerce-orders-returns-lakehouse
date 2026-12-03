#!/bin/sh
# HTTP may be available before the query engine has finished initialization.
response=$(curl -fsS http://localhost:8080/v1/info) || exit 1
case "$response" in
    *'"starting":false'*) exit 0 ;;
    *) exit 1 ;;
esac
