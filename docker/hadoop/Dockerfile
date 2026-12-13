# Один образ на всё: NameNode, DataNode, MapReduce-задачу и проверки.
#
# Базовый apache/hadoop:3.3.6 собран на !!!CentOS 7.6!!!. 
# Зеркала CentOS 7 отдают 404!!!
# Переключаем yum на архив vault.centos.org (7.9.2009) и ставим оттуда python3 (не хочу в Java).
FROM apache/hadoop:3.3.6

USER root

RUN set -eux; \
    if command -v python3 > /dev/null 2>&1; then \
        echo "python3 уже есть в образе"; \
    elif command -v apt-get > /dev/null 2>&1; then \
        apt-get update; \
        apt-get install -y --no-install-recommends python3; \
        rm -rf /var/lib/apt/lists/*; \
    elif command -v yum > /dev/null 2>&1; then \
        rm -f /etc/yum.repos.d/*.repo; \
        { \
            echo '[vault-base]'; \
            echo 'name=CentOS-7.9 - Base'; \
            echo 'baseurl=http://vault.centos.org/7.9.2009/os/x86_64/'; \
            echo 'gpgcheck=0'; \
            echo 'enabled=1'; \
            echo '[vault-updates]'; \
            echo 'name=CentOS-7.9 - Updates'; \
            echo 'baseurl=http://vault.centos.org/7.9.2009/updates/x86_64/'; \
            echo 'gpgcheck=0'; \
            echo 'enabled=1'; \
        } > /etc/yum.repos.d/vault.repo; \
        yum install -y python3; \
        yum clean all; \
        rm -rf /var/cache/yum; \
    elif command -v apk > /dev/null 2>&1; then \
        apk add --no-cache python3; \
    else \
        echo 'Не понял, как ставить пакеты. Пришлите вывод: cat /etc/os-release'; \
        cat /etc/os-release || true; \
        exit 1; \
    fi; \
    python3 --version

# Каталоги для named volumes, иначе контейнер не сможет писать.
RUN mkdir -p /data/namenode /data/datanode

# Чтобы наверняка сбилдить.
ENV PATH=/opt/hadoop/bin:${PATH}

WORKDIR /opt/hadoop
