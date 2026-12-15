# Custom single-file transformations

This page builds a cached file from a custom transformation of a single
download. For versioned dependencies, multiple outputs, resumable compressed
inputs or automatic post-publication source cleanup, use the
[derived-artifact materialization API](materialization.md).

See the [API reference](api.md) for signatures, defaults, return values, and errors.

## Single-file transformations

```python
from pathlib import Path
from datacache import fetch_and_transform

def uppercase(source_path, output_path):
    text = Path(source_path).read_text().upper()
    Path(output_path).write_text(text)
    return text

text = fetch_and_transform(
    transformed_filename="uppercase.txt",
    transformer=uppercase,
    loader=lambda path: Path(path).read_text(),
    source_filename="source.txt",
    source_url="https://example.org/source.txt",
    subdir="my-library",
    decompress=False,
)
```

Pass `decompress=True` to request the decompressed contents of a `.gz` or
`.zip` source for the transformer, or `decompress=False` to keep the source as
downloaded; [`fetch_file`'s naming rules](downloads.md) apply to `source_filename`.

The transformer receives an absent output path inside a private temporary
directory on the destination filesystem. Its basename and extension match the
final output. It must write and close one regular file at that path. A no-op
transformer raises an error; an intentionally written empty file is valid.
Only successful output is published. Failures remove partial files and leave
any previous transformed output intact.

On a cache hit, only the loader runs. `force=True` reruns the transformation;
it does not implicitly redownload its source. Use
`download_options={"force": True}` to refresh the source as well. New source
downloads and transformed outputs honor `subdir` and `cache_root`. Other settings can be
passed through `download_options` without changing parser/transformer code.

Older versions accidentally stored the source in the default cache when a
`subdir` was supplied. Without an explicit `cache_root`, the helper reuses that
exact legacy source if the requested directory has no source of its own.
It validates supplied integrity expectations and does not move or chmod the
old file. New downloads go into the requested directory.

Return in-memory results from the transformer and loader. A transformer that
returns its output path directly receives the final path back; embedded paths
inside arbitrary objects cannot be rewritten. This contract covers one file,
not directory trees or multiple sidecar files.
