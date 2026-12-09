FROM eclipse-temurin:11-jdk
RUN apt-get update && apt-get install -y socat && rm -rf /var/lib/apt/lists/*
COPY hbase-2.5.5-bin.tar.gz /tmp/hbase.tgz
RUN tar -xzf /tmp/hbase.tgz -C /opt && ln -s /opt/hbase-2.5.5 /opt/hbase && rm /tmp/hbase.tgz
ENV HBASE_HOME=/opt/hbase
ENV PATH=$PATH:/opt/hbase/bin
COPY hbase-site.xml /opt/hbase/conf/hbase-site.xml
EXPOSE 2181 16000 16010 16020 16030
CMD ["bash", "-c", "socat TCP-LISTEN:2181,bind=$(hostname -i | awk '{print $1}'),fork,reuseaddr TCP:127.0.0.1:2181 & exec hbase master start"]