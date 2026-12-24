# syntax=docker/dockerfile:1
FROM apache/nifi:2.13.0

# Created as the nifi user, so the driver is readable and the volume is writable.
RUN mkdir -p /opt/nifi/drivers /opt/nifi/dead-letter

# NiFi does not ship the PostgreSQL driver.
ADD --chown=nifi:nifi --chmod=644 \
    --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar \
    /opt/nifi/drivers/postgresql.jar
