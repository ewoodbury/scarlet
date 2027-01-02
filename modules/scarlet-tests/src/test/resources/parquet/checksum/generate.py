"""Writes the pyarrow page-checksum fixtures used by TestParquetPageChecksum2196.

Run from this directory with pyarrow installed: python3 generate.py
The tested corruption offsets live in the test; re-derive them if fixtures change.
"""
import pyarrow as pa
import pyarrow.parquet as pq

ids = list(range(64))
strs = [None if i % 5 == 0 else f"s{i}" for i in ids]
table = pa.table({"id": pa.array(ids, type=pa.int32()), "s": pa.array(strs, type=pa.string())})

for codec in ["NONE", "SNAPPY", "GZIP", "ZSTD"]:
    for version in ["1.0", "2.0"]:
        for dictionary in [True, False]:
            name = (
                f"checksum-v{version[0]}-{codec.lower()}-"
                + ("dict" if dictionary else "plain")
                + ".parquet"
            )
            pq.write_table(
                table,
                name,
                compression=codec,
                data_page_version=version,
                write_page_checksum=True,
                use_dictionary=dictionary,
                row_group_size=64,
                data_page_size=1024,
            )
