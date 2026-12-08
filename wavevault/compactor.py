import threading


class Compactor:
    def __init__(self, state, checkpoint, journal):
        self.state = state
        self.checkpoint = checkpoint
        self.journal = journal
        self._single = threading.Lock()

    def compact(self):
        with self._single:
            with self.journal.commit_gate:
                through, rows = self.state.freeze()
                self.journal.roll(self.checkpoint.current.generation + 1)
            prepared = self.checkpoint.prepare(rows)
            self.checkpoint.install(prepared, through)
            with self.journal.commit_gate:
                self.journal.retire_others()
                # Keep frames newer than the published checkpoint so a batch
                # confirmed while this compaction was in flight survives both
                # crashes and later directory reopenings.
                self.journal.compact_tail(through)
            self.state.prune()
            return through
