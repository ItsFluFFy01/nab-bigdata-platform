FROM eclipse-temurin:11-jdk
COPY apache-flume-1.11.0-bin.tar.gz /tmp/flume.tgz
COPY hbase-2.5.5-bin.tar.gz /tmp/hbase.tgz
RUN tar -xzf /tmp/flume.tgz -C /opt && ln -s /opt/apache-flume-1.11.0-bin /opt/flume \
 && tar -xzf /tmp/hbase.tgz -C /opt && ln -s /opt/hbase-2.5.5 /opt/hbase \
 && rm /tmp/flume.tgz /tmp/hbase.tgz
COPY hbase-site.xml /opt/hbase/conf/hbase-site.xml
ENV HBASE_HOME=/opt/hbase
ENV PATH=$PATH:/opt/flume/bin:/opt/hbase/bin
CMD ["flume-ng", "agent", "--conf", "/opt/flume/conf", "--conf-file", "/opt/flume-conf/kafka-hbase.conf", "--name", "agent", "-Dflume.root.logger=INFO,console", "-Xms256m", "-Xmx1g"]
