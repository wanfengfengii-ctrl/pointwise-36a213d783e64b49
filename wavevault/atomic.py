import os


def write_atomic(disk, name, temporary, content, events):
    midpoint = len(content) // 2
    with disk.open(temporary, os.O_CREAT | os.O_TRUNC | os.O_WRONLY) as descriptor:
        disk.write(descriptor, content[:midpoint], 0)
        disk.sync(descriptor)
        events.emit('publish-partial')
        disk.write(descriptor, content[midpoint:], midpoint)
        disk.sync(descriptor)
    disk.replace(temporary, name)
    disk.sync_directory()
    events.emit('publish-durable')
