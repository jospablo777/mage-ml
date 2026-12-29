# Sync MySQL through an SSH bastion

*Copy a table from a MySQL server that only a bastion host can reach into PostgreSQL, with an SSH tunnel and the bastion's host key pinned.*

You start a MySQL server on a private Docker network, a bastion host in front of it and
PostgreSQL, then build a data integration pipeline that reads MySQL through the bastion
and writes PostgreSQL. You pin the bastion's host key so the pipeline refuses any other.
It takes about ten minutes.

## Before you start

- MageML with the integrations: `uv pip install "mage-ml[integrations,mysql,postgres]"`.
  It installs the engine (`mage-service`, Linux x86_64 and aarch64, macOS on Apple
  silicon), which opens the tunnel and runs the MySQL source and the PostgreSQL
  destination.
- Docker.

## 1. Start MySQL behind a bastion, and PostgreSQL

MySQL gets no published port: only containers on the `private` network reach it. The
bastion runs OpenSSH with the user `mage` and TCP forwarding allowed, on port 2222.

```bash
docker network create private
docker run -d --name mysql --network private -e MYSQL_ROOT_PASSWORD=mage mysql:8.4
docker run -d --name bastion --network private -p 2222:22 alpine:3.22 sh -c "
  apk add --no-cache openssh-server && ssh-keygen -A && adduser -D mage &&
  echo 'mage:bastion-pass' | chpasswd &&
  sed -i -E '/^#?(AllowTcpForwarding|PasswordAuthentication)/d' /etc/ssh/sshd_config &&
  printf 'PasswordAuthentication yes\nAllowTcpForwarding yes\n' >> /etc/ssh/sshd_config &&
  exec /usr/sbin/sshd -D -e"
docker run -d --name postgres -p 5432:5432 -e POSTGRES_PASSWORD=mage postgres:17
sleep 30
docker exec mysql mysql -uroot -pmage -e "
  CREATE DATABASE shop;
  CREATE TABLE shop.orders (id bigint PRIMARY KEY, note varchar(20));
  INSERT INTO shop.orders VALUES (1, 'one'), (2, 'two');"
```

## 2. Build the pipeline

Start MageML (`MYSQL_PASSWORD=mage SSH_PASSWORD=bastion-pass PGPASSWORD=mage mage start
tunnel_demo`), then follow
[How to build a data integration pipeline](data-integration-pipeline.md):

1. **New pipeline** → **Data integration**.
2. Source **MySQL**. `host` is MySQL's name on the private network, as the bastion sees
   it; the `ssh_` settings reach the bastion:

   ```yaml
   database: shop
   host: mysql
   port: 3306
   username: root
   password: "{{ env_var('MYSQL_PASSWORD') }}"
   connection_method: ssh_tunnel
   ssh_host: localhost
   ssh_port: 2222
   ssh_username: mage
   ssh_password: "{{ env_var('SSH_PASSWORD') }}"
   ```

   Select the stream `orders`. The source's discovery already went through the tunnel.
3. Destination **PostgreSQL**:

   ```yaml
   database: postgres
   host: localhost
   port: 5432
   username: postgres
   password: "{{ env_var('PGPASSWORD') }}"
   schema: public
   ```

## 3. Run it, then pin the host key

Run the pipeline once (**Run@once** in its triggers). The source block's logs have a line
like this one:

```text
The SSH bastion localhost:2222 has the host key SHA256:3W5mTYzKkETxKVSA1kH8lcH6+8nEeKVYeJ7yiQ6WgME, taken unchecked: set ssh_host_key to it to refuse any other.
```

Add your fingerprint to the source's configuration and run the pipeline again:

```yaml
ssh_host_key: "SHA256:3W5mTYzKkETxKVSA1kH8lcH6+8nEeKVYeJ7yiQ6WgME"
```

The line is gone from the new run's logs. A bastion that shows another key now stops the sync: `The bastion
localhost:2222 showed the host key SHA256:..., not the one in ssh_host_key`.

## 4. Check the table

```bash
docker exec postgres psql -U postgres -c "SELECT id, note FROM public.orders ORDER BY id"
```

It has the two rows, `1 one` and `2 two`, once each: keyed by MySQL's primary key, the
second run updated them.

## Clean up

```bash
docker rm -f mysql bastion postgres
docker network rm private
```

## Next

- [MySQL source: through an SSH bastion](../data-integrations/sources/mysql.md#through-an-ssh-bastion):
  keys, passphrases, known_hosts files, reconnection.
- [Copy a MySQL table into another database](mysql-rust-sync.md).
