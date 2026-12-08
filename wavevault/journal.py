import os
import struct
import threading

from . import record
from .errors import FormatError
from .layout import is_journal_artifact, journal_name


SEGMENT_HEADER = struct.Struct('<4sQ')
SEGMENT_MAGIC = b'WVJ2'


class Journal:
    def __init__(self, disk, events, generation=0):
        self.disk = disk
        self.events = events
        self.commit_gate = threading.Lock()
        self.name = journal_name(generation)
        self.first_record = SEGMENT_HEADER.size if generation else 0
        flags = os.O_RDWR if generation else os.O_RDWR | os.O_CREAT
        with disk.open(self.name, flags) as descriptor:
            if generation:
                header = disk.read(descriptor, SEGMENT_HEADER.size, 0)
                if header != SEGMENT_HEADER.pack(SEGMENT_MAGIC, generation):
                    raise FormatError('journal does not match checkpoint generation')
            self._end = disk.size(descriptor)
        disk.sync_directory()

    def roll(self, generation):
        name = journal_name(generation)
        with self.disk.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY) as descriptor:
            self.disk.write(descriptor, SEGMENT_HEADER.pack(SEGMENT_MAGIC, generation), 0)
            self.disk.sync(descriptor)
        self.disk.sync_directory()
        self.name = name
        self.first_record = SEGMENT_HEADER.size
        self._end = self.first_record

    def append(self, serial, body, tag):
        frame = record.encode(serial, body)
        middle = record.HEADER.size + len(body) // 2
        offset = self._end
        with self.disk.open(self.name, os.O_RDWR) as descriptor:
            self.disk.write(descriptor, frame[:middle], offset)
            self.disk.sync(descriptor)
            self.events.emit('batch-partial', tag)
            self.disk.write(descriptor, frame[middle:], offset + middle)
            self.disk.sync(descriptor)
        self._end += len(frame)

    def scan(self):
        records = []
        offset = self.first_record
        with self.disk.open(self.name) as descriptor:
            size = self.disk.size(descriptor)
            while offset < size:
                try:
                    entry, next_offset = record.read_record(self.disk, descriptor, offset, size)
                except FormatError:
                    break
                records.append(entry)
                offset = next_offset
        return records, offset

    def repair_tail(self, good_end):
        with self.disk.open(self.name, os.O_RDWR) as descriptor:
            if self.disk.size(descriptor) != good_end:
                self.disk.truncate(descriptor, good_end)
                self.disk.sync(descriptor)
        self._end = good_end

    def reset(self):
        self.repair_tail(self.first_record)

    def retire_others(self):
        for name in self.disk.names():
            if name != self.name and is_journal_artifact(name):
                self.disk.unlink(name)
        self.disk.sync_directory()
