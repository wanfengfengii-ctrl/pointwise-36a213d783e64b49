import json
from dataclasses import dataclass
from typing import Optional

from .atomic import write_atomic
from .errors import FormatError
from .layout import CURRENT, CURRENT_TEMP, run_number


@dataclass(frozen=True)
class Manifest:
    table: Optional[str]
    through: int
    segmented: bool = False

    @property
    def generation(self):
        return 0 if self.table is None else run_number(self.table)

    @property
    def journal_generation(self):
        return self.generation if self.segmented else 0


def load(disk):
    if not disk.exists(CURRENT):
        return Manifest(None, 0)
    try:
        data = json.loads(disk.read_all(CURRENT))
        name = data['table']
        through = data['through']
        segmented = data.get('segmented', False)
        run_number(name)
        if type(through) is not int or through < 0:
            raise ValueError('invalid checkpoint position')
        if type(segmented) is not bool:
            raise ValueError('invalid journal layout')
    except (ValueError, KeyError, TypeError) as exc:
        raise FormatError('invalid CURRENT descriptor') from exc
    return Manifest(name, through, segmented)


def publish(disk, manifest, events):
    fields = {'table': manifest.table, 'through': manifest.through}
    if manifest.segmented:
        fields['segmented'] = True
    data = json.dumps(fields, sort_keys=True, separators=(',', ':')).encode('utf-8')
    write_atomic(disk, CURRENT, CURRENT_TEMP, data, events)
