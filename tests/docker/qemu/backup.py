#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Backs up the disks of a VM without a system like Proxmox VE does.

QEMU remembers what was written since the last backup, as long as it runs. Such
a backup must send only that, and its content must be right.
"""

import json
import os
import socket
import subprocess
import sys
import time
import urllib.request

MIB = 1 << 20
CHUNK = 4 * MIB
QMP = "/tmp/qmp"
KEY = "/tmp/key.json"
# The second one is as odd as an EFI disk.
DISKS = {"drive-scsi0": 100 * MIB, "drive-efidisk0": 540672}


def client(*args):
    subprocess.run(["proxmox-backup-client", *args], check=True, stdout=subprocess.DEVNULL)


def connect_sftp(enabled):
    """Interrupts or restores the connection between the proxy and its server."""
    body = json.dumps({"enabled": enabled}).encode()
    request = urllib.request.Request("http://toxiproxy:8474/proxies/openssh", body)
    urllib.request.urlopen(request, timeout=10).close()


class Vm:
    def __init__(self):
        args = ["qemu-system-x86_64", "-accel", "tcg", "-m", "64", "-display", "none"]
        args += ["-nodefaults", "-S", "-qmp", f"unix:{QMP},server=on"]
        for name in DISKS:
            args += ["-drive", f"file=/tmp/{name},if=none,id={name},format=raw"]
            args += ["-device", f"virtio-blk-pci,drive={name}"]
        self.process = subprocess.Popen(args)
        connection = socket.socket(socket.AF_UNIX)
        for _ in range(50):
            time.sleep(0.1)
            if connection.connect_ex(QMP) == 0:
                break
        self.qmp = connection.makefile("rw")
        self.qmp.readline()
        self.run("qmp_capabilities")

    def run(self, command, **arguments):
        request = {"execute": command, "arguments": arguments}
        self.qmp.write(json.dumps(request) + "\n")
        self.qmp.flush()
        for line in self.qmp:
            reply = json.loads(line)
            if "error" in reply:
                raise RuntimeError(reply["error"]["desc"])
            if "return" in reply:
                return reply["return"]
        raise RuntimeError("QEMU has ended")

    def write(self, disk, pattern, offset, size):
        """Writes like the system in the VM would."""
        command = f'qemu-io {disk} "write -P {pattern} {offset} {size}"'
        self.run("human-monitor-command", **{"command-line": command})

    def start_backup(self, vmid, **options):
        """Returns the name of the new backup."""
        now = int(time.time())
        with open(os.environ["PBS_PASSWORD_FILE"]) as file:
            password = file.read().strip()
        arguments = {
            "format": "pbs",
            "backup-file": os.environ["PBS_REPOSITORY"],
            "fingerprint": os.environ["PBS_FINGERPRINT"],
            "password": password,
            "backup-id": vmid,
            "backup-time": now,
            "devlist": ",".join(DISKS),
            "keyfile": KEY,
            "encrypt": True,
            "use-dirty-bitmap": True,
        }
        self.run("backup", **arguments, **options)
        stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
        return f"vm/{vmid}/{stamp}"

    def finish_backup(self):
        """Returns how much had to be read."""
        while (status := self.run("query-backup"))["status"] == "active":
            time.sleep(0.2)
        if status["status"] != "done":
            raise RuntimeError(status.get("errmsg", status))
        for disk in self.run("query-pbs-bitmap-info"):
            print("  {drive}: {action}, {dirty} of {size} bytes".format(**disk))
        time.sleep(1)
        return status["dirty"]

    def backup(self, vmid):
        snapshot = self.start_backup(vmid)
        return self.finish_backup(), snapshot

    def failed_backup(self, vmid, interrupt):
        """Starts a slow backup and stops it halfway."""
        self.start_backup(vmid, speed=4 * MIB)
        time.sleep(2)
        interrupt()
        try:
            self.finish_backup()
        except RuntimeError as err:
            print(f"failed as expected: {err}")
            return
        raise AssertionError("the backup succeeded")

    def stop(self):
        self.run("quit")
        self.process.wait()


def check(snapshot):
    for name in DISKS:
        client("restore", snapshot, f"{name}.img", "/tmp/restored", "--keyfile", KEY)
        subprocess.run(["cmp", f"/tmp/{name}", "/tmp/restored"], check=True)
        os.remove("/tmp/restored")


def expect(what, dirty, expected):
    print(f"{what}: {dirty} bytes to read", flush=True)
    assert dirty == expected, f"expected {expected}"


def expect_at_least(what, dirty, minimum):
    print(f"{what}: {dirty} bytes to read", flush=True)
    assert dirty >= minimum, f"expected at least {minimum}"


def main():
    vmid = sys.argv[1]
    total = sum(DISKS.values())
    # Whole chunks, but the last one of a disk may be smaller.
    efi = DISKS["drive-efidisk0"]
    if not os.path.exists(KEY):
        client("key", "create", KEY, "--kdf", "none")
    for name, size in DISKS.items():
        with open(f"/tmp/{name}", "wb") as disk:
            disk.write(os.urandom(size // 2))
            disk.truncate(size)

    vm = Vm()
    dirty, first = vm.backup(vmid)
    expect("first backup", dirty, total)
    check(first)

    vm.write("drive-scsi0", 5, 9 * MIB, 4096)
    vm.write("drive-scsi0", 6, 60 * MIB, 8 * MIB)
    dirty, second = vm.backup(vmid)
    expect("after writing to three chunks", dirty, 3 * CHUNK)
    check(second)

    vm.write("drive-efidisk0", 7, efi - 512, 512)
    dirty, third = vm.backup(vmid)
    expect("after writing to the small disk", dirty, efi)
    check(third)

    dirty, same = vm.backup(vmid)
    expect("without changes", dirty, 0)
    check(same)

    # The one before has the same content, so that is as good.
    client("snapshot", "forget", same)
    vm.write("drive-scsi0", 8, 0, 4096)
    dirty, fourth = vm.backup(vmid)
    expect("after an identical backup was deleted", dirty, CHUNK)
    check(fourth)

    client("snapshot", "forget", fourth)
    vm.write("drive-scsi0", 9, 20 * MIB, 4096)
    dirty, fifth = vm.backup(vmid)
    # The content of the other disk is still the same.
    expect("after the last backup was deleted", dirty, DISKS["drive-scsi0"])
    check(fifth)

    # Whatever a failed backup has read must not be missing in the next one.
    vm.write("drive-scsi0", 10, 0, 40 * MIB)
    vm.failed_backup(vmid, lambda: vm.run("backup-cancel"))
    vm.write("drive-scsi0", 11, 80 * MIB, 4096)
    dirty, sixth = vm.backup(vmid)
    expect_at_least("after a cancelled backup", dirty, 11 * CHUNK)
    check(sixth)

    vm.write("drive-scsi0", 12, 0, 40 * MIB)
    vm.failed_backup(vmid, lambda: connect_sftp(False))
    connect_sftp(True)
    time.sleep(12)
    vm.write("drive-scsi0", 13, 90 * MIB, 4096)
    dirty, seventh = vm.backup(vmid)
    expect_at_least("after an outage", dirty, 11 * CHUNK)
    check(seventh)

    vm.write("drive-scsi0", 14, 20 * MIB, 4096)
    dirty, eighth = vm.backup(vmid)
    expect("incremental again", dirty, CHUNK)
    vm.stop()

    vm = Vm()
    dirty, ninth = vm.backup(vmid)
    expect("after a restart of the VM", dirty, total)
    vm.stop()
    for snapshot in (eighth, ninth):
        check(snapshot)


main()
