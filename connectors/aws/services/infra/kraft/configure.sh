#!/usr/bin/env bash
# Run as root on AL2023 after copying the verified archives and generated configuration.
set -euo pipefail
source_dir=${1:?Path to the uploaded bundle}
id atlas-kafka >/dev/null 2>&1 || useradd -r -s /sbin/nologin atlas-kafka
install -d -m 755 /opt/atlas-kafka /opt/atlas-java
install -d -m 750 -o atlas-kafka -g atlas-kafka /var/lib/atlas-kafka /etc/atlas-kafka
tar -xf "$source_dir/kafka.tgz" -C /opt/atlas-kafka --strip-components=1
tar -xf "$source_dir/java.tgz" -C /opt/atlas-java --strip-components=1
install -m 640 -o root -g atlas-kafka "$source_dir/server.properties" "$source_dir/server.p12" "$source_dir/ca.pem" /etc/atlas-kafka/
install -m 600 "$source_dir/admin.properties" /etc/atlas-kafka/admin.properties
export JAVA_HOME=/opt/atlas-java KAFKA_HEAP_OPTS="-Xms96m -Xmx192m"
if [[ ! -f /var/lib/atlas-kafka/meta.properties ]]; then
    cluster_id=$(/opt/atlas-kafka/bin/kafka-storage.sh random-uuid)
    scram=()
    while IFS='=' read -r name password; do
        scram+=(--add-scram "SCRAM-SHA-512=[name=$name,password=$password]")
    done < "$source_dir/scram"
    runuser -u atlas-kafka -- /opt/atlas-kafka/bin/kafka-storage.sh format \
        -t "$cluster_id" -c /etc/atlas-kafka/server.properties "${scram[@]}"
fi
install -m 644 "$source_dir/atlas-kafka.service" /etc/systemd/system/atlas-kafka.service
systemctl daemon-reload
systemctl enable --now atlas-kafka
