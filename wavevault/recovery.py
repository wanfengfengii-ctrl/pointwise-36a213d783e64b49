import os

from .index import VersionIndex
from .journal import list_segments, scan_segment
from .layout import JOURNAL_TEMP
from .state import VersionState


def restore(checkpoint, journal):
    index = VersionIndex()
    through = checkpoint.current.through
    index.apply(through, checkpoint.rows())

    # A journal rewrite temp file can only be a crash leftover: a live
    # compact_tail always atomically replaces it before the vault returns.
    if checkpoint.disk.exists(JOURNAL_TEMP):
        checkpoint.disk.unlink(JOURNAL_TEMP)

    position = through
    retained = set()
    for generation, name in list_segments(checkpoint.disk):
        entries, good_end = scan_segment(checkpoint.disk, name, generation)
        if name == journal.name:
            journal.repair_tail(good_end)
        else:
            _repair_other(checkpoint.disk, name, good_end)
        segment_kept = False
        for serial, rows, _frame in entries:
            position = max(position, serial)
            if serial > through:
                index.apply(serial, rows)
                segment_kept = True
        if segment_kept:
            retained.add(name)

    # Segments without any frame beyond the checkpoint carry no unique data.
    # The live segment stays (truncated to its durable prefix) so writes can
    # continue; stale segments are removed.
    for _generation, name in list_segments(checkpoint.disk):
        if name in retained or name == journal.name:
            continue
        checkpoint.disk.unlink(name)
    checkpoint.disk.sync_directory()

    checkpoint.cleanup()
    index.keep_latest()
    return VersionState(index, position)


def _repair_other(disk, name, good_end):
    with disk.open(name, os.O_RDWR) as descriptor:
        if disk.size(descriptor) != good_end:
            disk.truncate(descriptor, good_end)
            disk.sync(descriptor)
