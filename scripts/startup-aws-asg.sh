#!/bin/bash
set -euo pipefail

dnf install -y gcc git

export HOME=/root
export CARGO_HOME=/root/.cargo
export RUSTUP_HOME=/root/.rustup
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
export PATH="/root/.cargo/bin:$PATH"

# Install ClockBound 3.0 daemon and cbctl (no libclockbound C FFI needed).
git clone --depth 1 https://github.com/aws/clock-bound /opt/clock-bound
cd /opt/clock-bound
cargo build --release -p clock-bound --features daemon --bin clockbound --bin cbctl

install -m 755 target/release/clockbound /usr/bin/clockbound
install -m 755 target/release/cbctl /usr/bin/cbctl
install -m 755 clock-bound/assets/configure_phc /usr/sbin/configure_phc
install -m 644 clock-bound/assets/clockbound.service /usr/lib/systemd/system/clockbound.service

mkdir -p /var/log/clockbound /var/run/clockbound
install -m 644 clock-bound/assets/example-config-logging-only.toml /etc/clockbound.toml

# Enable ENA PHC if supported by the instance type.
/usr/sbin/configure_phc || true

# ClockBound 3.0 replaces chronyd/ntpd/systemd-timesyncd directly.
systemctl disable --now chronyd 2>/dev/null || true
systemctl daemon-reload
systemctl enable --now clockbound

# Download latest hedge-rs release binary (hedge-example-cb).
dnf install -y jq tar gzip || true
VERSION=$(curl -s https://api.github.com/repos/flowerinthenight/hedge-rs/releases/latest | jq -r ".tag_name")
mkdir -p /etc/hedge
METADATA_TOKEN=$(curl -sS -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600")
INTERNAL_IP=$(curl -sS -H "X-aws-ec2-metadata-token: $METADATA_TOKEN" http://169.254.169.254/latest/meta-data/local-ipv4)
echo -n "$INTERNAL_IP" > /etc/hedge/internal-ip

cd /tmp
curl -fsSLO "https://github.com/flowerinthenight/hedge-rs/releases/download/${VERSION}/hedge-${VERSION}-x86_64-linux.tar.gz"
tar -xzf "hedge-${VERSION}-x86_64-linux.tar.gz"
install -m 755 hedge-example-cb /usr/local/bin/hedge-cb

# Update --dsn before launching an ASG.
cat >/usr/lib/systemd/system/hedge-cb.service <<EOL
[Unit]
Description=Hedge ClockBound Example
After=clockbound.service

[Service]
Type=simple
Restart=always
RestartSec=10
ExecStart=/usr/bin/sh -c "RUST_LOG=info /usr/local/bin/hedge-cb --dsn postgres://postgres:postgres@localhost:5432/postgres --table locktable --name hedge-cb --id \$(cat /etc/hedge/internal-ip):8080 --ctl \$(cat /etc/hedge/internal-ip):9090 --dbg"

[Install]
WantedBy=multi-user.target
EOL

systemctl daemon-reload
systemctl enable --now hedge-cb
systemctl status hedge-cb --no-pager || true
