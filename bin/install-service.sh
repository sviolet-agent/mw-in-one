#!/usr/bin/env bash

# 把mw-in-all设置为自启动的服务 (Linux)

set -euo pipefail

if [[ "${EUID:-$(id -u)}" -ne 0 ]]; then
  echo "错误：请使用 root 或 sudo 运行此脚本，例如：sudo $0" >&2
  exit 1
fi

SERVICE_NAME="mw-in-one"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
START_SCRIPT="${SCRIPT_DIR}/mw-in-one.sh"
SERVICE_FILE="/etc/systemd/system/${SERVICE_NAME}.service"

# 若通过 sudo 执行，默认以原用户运行服务；直接 root 执行则为 root
RUN_USER="${SUDO_USER:-root}"

if [[ ! -f "$START_SCRIPT" ]]; then
  echo "错误：未找到启动脚本 ${START_SCRIPT}" >&2
  exit 1
fi

chmod +x "$START_SCRIPT"

JAVA_BIN=""
if [[ -L /etc/alternatives/java ]] && JAVA_TARGET="$(readlink -f /etc/alternatives/java 2>/dev/null)" && [[ -x "$JAVA_TARGET" ]]; then
  JAVA_BIN="$JAVA_TARGET"
else
  JAVA_BIN="$(command -v java || true)"
fi

JAVA_HOME_ENV=""
if [[ -n "$JAVA_BIN" ]]; then
  JAVA_HOME_ENV="$(cd "$(dirname "$(dirname "$JAVA_BIN")")" && pwd)"
fi

cat > "$SERVICE_FILE" <<EOF
[Unit]
Description=MW In One Java Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${RUN_USER}
WorkingDirectory=${SCRIPT_DIR}
ExecStart=/bin/bash ${START_SCRIPT}
Restart=always
RestartSec=10
SuccessExitStatus=143

Environment="PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
$( [[ -n "$JAVA_HOME_ENV" ]] && echo "Environment=\"JAVA_HOME=${JAVA_HOME_ENV}\"" )

LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable "${SERVICE_NAME}.service"
systemctl restart "${SERVICE_NAME}.service"

echo "安装完成：${SERVICE_FILE}"
echo "运行用户：${RUN_USER}"
echo "查看状态：systemctl status ${SERVICE_NAME}.service"
echo "查看日志：journalctl -u ${SERVICE_NAME}.service -f"