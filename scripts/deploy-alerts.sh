#!/usr/bin/env bash
set -euo pipefail
# Deliberately not a generic production deployer: only this new service and snippet.
cd "$(dirname "$0")/.."
HOST="${DEPLOY_HOST:-42.193.174.105}"
USER_NAME="${DEPLOY_USER:-ubuntu}"
KEY="${SSH_KEY:?Set SSH_KEY to your dedicated deployment private key path}"
[[ "$HOST" =~ ^[a-zA-Z0-9.-]+$ && "$USER_NAME" =~ ^[a-zA-Z0-9_-]+$ ]] || exit 1
SSH=(ssh -i "$KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes "$USER_NAME@$HOST")
node --test tests/alerts*.test.js
node --check src/alert-server.js
node --check public/alerts/app.js
release="$(date -u +%Y%m%d%H%M%S)"
root=/opt/products/feishu-ai-coach/live
"${SSH[@]}" "sudo -n install -d -m 755 '$root/releases/$release'; sudo -n chown '$USER_NAME' '$root/releases/$release'"
# Explicit allowlist: never copy .env, recordings, cookies, local data, or node_modules.
COPYFILE_DISABLE=1 tar -czf - src public deploy scripts docs tests package.json package-lock.json README.md |
  "${SSH[@]}" "tar -xzf - -C '$root/releases/$release'"
if [[ "${CONFIGURE_ALERTS:-0}" == 1 ]]; then
  node scripts/export-alert-credentials.mjs | "${SSH[@]}" "sudo -n python3 '$root/releases/$release/scripts/configure-alerts.py'"
fi
if [[ "${STAGE_ONLY:-0}" == 1 ]]; then
  echo "Staged $root/releases/$release; deploy CRM before activating alert relay."
  exit 0
fi
"${SSH[@]}" sudo -n bash -s -- "$release" <<'REMOTE'
set -euo pipefail
release="$1"
root=/opt/products/feishu-ai-coach/live
test -s /etc/feishu-ai-coach/alerts.env
node -e 'if(Number(process.versions.node.split(".")[0])<18)process.exit(1)'
if ! systemctl is-active --quiet feishu-alerts && ss -ltnH 'sport = :3235' | grep -q .; then
  echo 'Port 3235 is occupied; refusing to replace another service.' >&2; exit 1
fi
id -u feishu-alerts >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin feishu-alerts
chown -R root:root "$root/releases/$release"
chmod -R u=rwX,go=rX "$root/releases/$release"
previous="$(readlink "$root/current" || true)"
snippet=/etc/nginx/juan-products/live/feishu-alerts.conf
backup="$root/releases/$release/previous-nginx.conf"
had_snippet=0
if test -f "$snippet"; then cp "$snippet" "$backup"; had_snippet=1; fi
rollback(){
  trap - ERR
  if test -n "$previous"; then ln -sfn "$previous" "$root/current"; systemctl restart feishu-alerts; else systemctl stop feishu-alerts || true; fi
  if test "$had_snippet" = 1; then cp "$backup" "$snippet"; else test ! -f "$snippet" || mv "$snippet" "$root/releases/$release/rejected-nginx.conf"; fi
  nginx -t && systemctl reload nginx
  echo 'Alert deployment failed; previous alert release restored.' >&2
  exit 1
}
trap rollback ERR
install -m 644 "$root/releases/$release/deploy/feishu-alerts.conf" "$snippet"
nginx -t
install -m 644 "$root/releases/$release/deploy/feishu-alerts.service" /etc/systemd/system/feishu-alerts.service
ln -sfn "$root/releases/$release" "$root/current"
systemctl daemon-reload
systemctl enable feishu-alerts
systemctl restart feishu-alerts
ready=0
for attempt in $(seq 1 15); do
  if curl --max-time 2 -fsS http://127.0.0.1:3235/health >/dev/null; then ready=1; break; fi
  sleep 1
done
test "$ready" = 1
systemctl reload nginx
systemctl is-active feishu-alerts juan-beauty-crm-live
echo "Deployed isolated alert release $release"
REMOTE
