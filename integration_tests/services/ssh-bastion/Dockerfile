# An SSH bastion for the ssh_tunnel tests and an SFTP server for the SFTP source's: OpenSSH's
# sshd with its sftp-server, the user mage with a password (keys are added by the tests),
# TCP forwarding allowed, on the compose network with the databases. sshd keeps the first value of a setting: Alpine's own lines are removed.
FROM alpine:3.22
RUN apk add --no-cache openssh-server openssh-sftp-server \
    && ssh-keygen -A \
    && adduser -D -s /bin/sh mage \
    && echo 'mage:bastion-pass' | chpasswd \
    && mkdir -p /home/mage/.ssh \
    && touch /home/mage/.ssh/authorized_keys \
    && chown -R mage:mage /home/mage/.ssh \
    && chmod 700 /home/mage/.ssh \
    && chmod 600 /home/mage/.ssh/authorized_keys \
    && sed -i -E '/^#?(AllowTcpForwarding|PasswordAuthentication|PermitRootLogin)/d' \
        /etc/ssh/sshd_config \
    && printf 'PasswordAuthentication yes\nAllowTcpForwarding yes\nPermitRootLogin no\n' \
        >> /etc/ssh/sshd_config
EXPOSE 22
CMD ["/usr/sbin/sshd", "-D", "-e"]
