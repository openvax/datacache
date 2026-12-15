# Progress and logging

This page shows how to display download and build progress, receive it in
your own callback, and control DataCache's log messages. Replace the
`example.org` URLs with your own.

See the [API reference](api.md) for signatures, defaults, return values, and errors.

Set `show_progress=True` (or `show_progress="auto"` to enable only on an
interactive stderr TTY) on `fetch_file` or `Cache.fetch` to display progress
bars. Set `OPENVAX_NO_PROGRESS=1` (or `DATACACHE_NO_PROGRESS=1`) to suppress
bars globally in CI or batch logs.
Displays are quiet by default and close on
success, exceptions, and handled cancellation. The exception is
`materialize`, which shows download, copy and hash progress unless you pass
`show_progress=False` in its download options.

DataCache uses [tqdm.auto](https://tqdm.github.io/docs/shortcuts/), which
selects a terminal or notebook display. Terminal bars use stderr; stdout remains
available for application output. `tqdm` is a required dependency, installed by
`python -m pip install datacache`.

Downloads display bytes and a total when the server provides a usable size.
Compressed HTTP content encoding can make the wire size differ from the
decoded data; in that case the total is unknown. With
`http_representation="encoded", raw=True`, counts use the encoded body and
`Content-Length` supplies the total unless chunked transfer overrides it.
gzip decompression also uses
an unknown total rather than guessing from its compressed size. ZIP entries
use their declared uncompressed size. SHA-256 verification displays bytes read.

Each retry starts a fresh download bar. A finished transfer is followed by any
decompression and hash-verification work before publication. HTML parsing and
arbitrary user transformations do not expose incremental progress. Ordinary
cache reuse shows no bar; an explicit `validate_file(..., show_progress=True)`
can show a checksum pass over an already cached file.

## Application callbacks

The existing `progress_callback(completed, total)` API remains supported and
can be used with or without built-in progress bars. `completed` is cumulative
for the current download attempt; `total` may be `None`. Retries restart from
zero, so counts may decrease. Callbacks cover transfer bytes only, not transformation
work. Empty downloads do not invoke the callback.

```python
from datacache import fetch_file

def report(completed, total):
    # Replace with your UI's progress update.
    print(f"Downloaded {completed} bytes; expected total: {total}")

path = fetch_file(
    "https://example.org/data.tsv",
    destination="references/data.tsv",
    progress_callback=report,
    chunk_size=1024 * 1024,
)
```

Callback exceptions abort the operation, clean up partial downloads, and are
not retried. Keep callbacks inexpensive. Treat `fetch_file` returning
successfully as the publication signal, rather than relying on the byte count.

## Logging

DataCache uses Python logging without adding handlers or changing global
configuration. Applications can enable informational messages:

```python
import logging

logging.basicConfig(level=logging.INFO)
logging.getLogger("datacache").setLevel(logging.INFO)
```

Retry warnings include attempt counts, failure category, and delay. HTTP
errors retain their original Requests exception and response. See the
[retry reference](downloads.md#transient-http-failures) for precise behavior.
