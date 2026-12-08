import os
import struct
import threading

from . import record
from .errors import FormatError
from .layout import (
    JOURNAL_TEMP,
    is_journal_artifact,
    journal_name,
)


SEGMENT_HEADER = struct.Struct('<4sQ')
SEGMENT_MAGIC = b'WVJ2'


def journal_generation(name):
    if name == 'journal.bin':
        return 0
    if name.startswith('journal-') and name.endswith('.bin'):
        digits = name[len('journal-'):-len('.bin')]
        if digits.isdigit() and digits[0] != '0':
            return int(digits)
    return None


def list_segments(disk):
    """Return journal segment (generation, filename) pairs in generation order."""
    segments = []
    for name in disk.names():
        generation = journal_generation(name)
        if generation is not None:
            segments.append((generation, name))
    segments.sort(key=lambda item: item[0])
    return segments


def scan_segment(disk, name, generation):
    """Read all complete frames of one segment.

    Returns the entries as (serial, rows, frame) tuples and the offset just
    past the last complete frame. A torn trailing frame stops the scan.
    """
    header = SEGMENT_HEADER.pack(SEGMENT_MAGIC, generation)
    first_record = SEGMENT_HEADER.size if generation else 0
    with disk.open(name) as descriptor:
        size = disk.size(descriptor)
        if generation:
            prefix = disk.read(descriptor, SEGMENT_HEADER.size, 0)
            if prefix != header:
                raise FormatError('journal does not match checkpoint generation')
        entries = []
        offset = first_record
        while offset < size:
            try:
                serial, rows, frame, next_offset = record.read_frame(
                    disk, descriptor, offset, size)
            except FormatError:
                break
            entries.append((serial, rows, frame))
            offset = next_offset
    return entries, offset


class Journal:
    def __init__(self, disk, events, generation=0):
        self.disk = disk
        self.events = events
        self.commit_gate = threading.Lock()
        self.name = journal_name(generation)
        self.generation = generation
        self.first_record = SEGMENT_HEADER.size if generation else 0
        flags = os.O_RDWR | os.O_CREAT
        with disk.open(self.name, flags) as descriptor:
            if generation and disk.size(descriptor):
                header = disk.read(descriptor, SEGMENT_HEADER.size, 0)
                if header != SEGMENT_HEADER.pack(SEGMENT_MAGIC, generation):
                    raise FormatError('journal does not match checkpoint generation')
            self._end = disk.size(descriptor)
        disk.sync_directory()

    def roll(self, generation):
        name = journal_name(generation)
        if self.disk.exists(name):
            # A previous turn may have created and used this segment before the
            # checkpoint publication was lost. Reopen it and append after the
            # durable prefix instead of rejecting the whole directory.
            with self.disk.open(name, os.O_RDWR) as descriptor:
                header = self.disk.read(descriptor, SEGMENT_HEADER.size, 0)
                if header != SEGMENT_HEADER.pack(SEGMENT_MAGIC, generation):
                    raise FormatError('journal does not match checkpoint generation')
                end = self.disk.size(descriptor)
        else:
            with self.disk.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY) as descriptor:
                self.disk.write(
                    descriptor,
                    SEGMENT_HEADER.pack(SEGMENT_MAGIC, generation),
                    0,
                )
                self.disk.sync(descriptor)
            end = SEGMENT_HEADER.size
        self.disk.sync_directory()
        self.name = name
        self.generation = generation
        self.first_record = SEGMENT_HEADER.size
        self._end = end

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
        entries = []
        offset = self.first_record
        with self.disk.open(self.name) as descriptor:
            size = self.disk.size(descriptor)
            while offset < size:
                try:
                    entry, next_offset = record.read_record(
                        self.disk, descriptor, offset, size)
                except FormatError:
                    break
                entries.append(entry)
                offset = next_offset
        return entries, offset

    def repair_tail(self, good_end):
        with self.disk.open(self.name, os.O_RDWR) as descriptor:
            if self.disk.size(descriptor) != good_end:
                self.disk.truncate(descriptor, good_end)
                self.disk.sync(descriptor)
        self._end = good_end

    def compact_tail(self, through):
        """Drop frames already folded into the checkpoint.

        Frames with serials above ``through`` still hold confirmed writes that
        no published table contains, so they must survive. The segment is
        rewritten through a temporary file so a crash leaves either the old or
        the new complete segment, never a half-truncated one.
        """
        entries, good_end = self._read_frames()
        if good_end != self._end:
            self.repair_tail(good_end)
        kept = [frame for serial, _rows, frame in entries if serial > through]
        if not kept:
            if self.generation:
                self.repair_tail(self.first_record)
            else:
                self.repair_tail(0)
            return
        if len(kept) == len(entries):
            return
        prefix = (
            SEGMENT_HEADER.pack(SEGMENT_MAGIC, self.generation)
            if self.generation
            else b''
        )
        content = prefix + b''.join(kept)
        with self.disk.open(
            JOURNAL_TEMP, os.O_CREAT | os.O_TRUNC | os.O_WRONLY
        ) as descriptor:
            self.disk.write(descriptor, content, 0)
            self.disk.sync(descriptor)
        self.disk.replace(JOURNAL_TEMP, self.name)
        self.disk.sync_directory()
        self._end = len(content)

    def _read_frames(self):
        entries = []
        offset = self.first_record
        with self.disk.open(self.name) as descriptor:
            size = self.disk.size(descriptor)
            while offset < size:
                try:
                    serial, rows, frame, next_offset = record.read_frame(
                        self.disk, descriptor, offset, size)
                except FormatError:
                    break
                entries.append((serial, rows, frame))
                offset = next_offset
        return entries, offset

    def reset(self):
        self.repair_tail(self.first_record)

    def retire_others(self):
        for name in self.disk.names():
            if name == JOURNAL_TEMP:
                self.disk.unlink(name)
            elif is_journal_artifact(name) and name != self.name:
                self.disk.unlink(name)
        self.disk.sync_directory()
