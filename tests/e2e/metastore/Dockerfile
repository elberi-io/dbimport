# Hive metastore on MySQL for the local end-to-end environment
# (compose.e2e.yaml). Hive 4.0.0 is the newest release whose metastore
# still serves the Thrift call get_table, which the Hive 2.3 client in
# Spark 4.1 uses for Iceberg's Hive catalog (removed in 4.0.1). The image
# has no MySQL JDBC driver.
FROM apache/hive:4.0.0

ADD --chmod=644 --checksum=sha256:cef70caf532833c9ab8f41f74773ce22c08bf503fad215c9c2ee1e9db87e759e \
    https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.jar \
    /opt/hive/lib/

# The warehouse volume takes its owner from this directory on first use,
# so the metastore (hive, uid 1000) and the runner (uid 1000) can write.
USER root
RUN mkdir /warehouse && chown hive /warehouse
USER hive
