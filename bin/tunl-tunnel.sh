#!/usr/bin/env bash
# Example: expose the local ingest server (127.0.0.1:8765) through an
# SSH-based tunnel service with a reserved subdomain (tunl.online shown;
# any SSH remote-forward tunnel works the same way).
#
# The gateway drops non-PTY sessions after ~30s, so the ssh client runs
# under `script` to allocate a pseudo-TTY (equivalent to ssh -tt).
#
# Required env:
#   TUNL_SUBDOMAIN   your reserved subdomain label, e.g. "myrelay"
#   TUNL_KEY         path to the SSH private key registered with the service
# Optional env:
#   TUNL_PROXY_COMMAND   full ProxyCommand value if your egress needs a proxy
set -eu
: "${TUNL_SUBDOMAIN:?set TUNL_SUBDOMAIN}"
: "${TUNL_KEY:?set TUNL_KEY}"
PROXY_OPT=()
if [ -n "${TUNL_PROXY_COMMAND:-}" ]; then
  PROXY_OPT=(-o "ProxyCommand=${TUNL_PROXY_COMMAND}")
fi
exec script -qefc "ssh -tt -p 2222 -i ${TUNL_KEY} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -o ExitOnForwardFailure=yes -o IdentitiesOnly=yes ${PROXY_OPT[*]} -R 80:127.0.0.1:8765 ${TUNL_SUBDOMAIN}@tunl.online" /dev/null
