from .batch import encode_batch, normalize


class BatchWriter:
    def __init__(self, state, journal):
        self.state = state
        self.journal = journal

    def write(self, mapping, tag):
        if not isinstance(tag, str):
            raise ValueError('tag must be a string')
        rows = normalize(mapping)
        body = encode_batch(rows)
        with self.journal.commit_gate:
            position = self.state.next_position()
            self.journal.append(position, body, tag)
            self.state.publish(position, rows)
        return position
