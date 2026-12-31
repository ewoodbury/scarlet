# Writes the pyarrow-*.parquet files of this folder: uv run --with pyarrow pyarrow.py .
# Small pages make the lists of one row span pages. Some fields cannot be null.
import sys, random, datetime as d, pyarrow as pa, pyarrow.parquet as pq
out = sys.argv[1]
r = random.Random(11)
n = 300


def some(make, chance=0.15):
    return None if r.random() < chance else make()


def items(make, most=9):
    return [make() for _ in range(r.choice((0, 0, 1, 2, 3, most)))]


point = pa.struct([pa.field('x', pa.int64(), nullable=False), pa.field('y', pa.string())])
schema = pa.schema([
    pa.field('id', pa.int64(), nullable=False),
    pa.field('solid', pa.struct([pa.field('a', pa.int32(), nullable=False)]), nullable=False),
    pa.field('point', point),
    pa.field('points', pa.list_(point)),
    pa.field('must', pa.list_(pa.field('element', pa.int32(), nullable=False)), nullable=False),
    pa.field('times', pa.list_(pa.timestamp('ms'))),
    pa.field('fine', pa.list_(pa.timestamp('ns'))),
    pa.field('counts', pa.list_(pa.uint32())),
    pa.field('floats', pa.list_(pa.float64())),
    pa.field('flags', pa.list_(pa.bool_())),
    pa.field('price', pa.list_(pa.decimal128(12, 2))),
    pa.field('attrs', pa.map_(pa.string(), pa.list_(pa.int64()))),
    pa.field('deep', pa.list_(pa.struct([pa.field('m', pa.map_(pa.int32(), point)),
                                         pa.field('l', pa.list_(pa.list_(pa.string())))]))),
])


def a_point():
    return {'x': r.randrange(1000), 'y': some(lambda: 'y%d' % r.randrange(50))}


def moment(step):
    return d.datetime(2020, 1, 1) + d.timedelta(microseconds=r.randrange(10**9) * step)


rows = [{
    'id': i,
    'solid': {'a': i % 91},
    'point': some(a_point),
    'points': some(lambda: items(lambda: some(a_point))),
    'must': items(lambda: r.randrange(-5, 5), 40),
    'times': some(lambda: items(lambda: some(lambda: moment(1000)))),
    'fine': some(lambda: items(lambda: some(lambda: moment(1)))),
    'counts': some(lambda: items(lambda: some(lambda: r.randrange(2**32)))),
    'floats': some(lambda: items(lambda: some(lambda: r.randrange(1000) / 8))),
    'flags': some(lambda: items(lambda: some(lambda: r.random() < .5))),
    'price': some(lambda: items(lambda: some(lambda: __import__('decimal').Decimal(r.randrange(10**6)) / 100))),
    'attrs': some(lambda: [('k%d' % k, some(lambda: items(lambda: some(lambda: r.randrange(99))))) for k in range(r.randrange(4))]),
    'deep': some(lambda: items(lambda: some(lambda: {
        'm': some(lambda: [(k, some(a_point)) for k in range(r.randrange(3))]),
        'l': some(lambda: items(lambda: some(lambda: items(lambda: some(lambda: 'z%d' % r.randrange(9)), 3)), 3))}), 3)),
} for i in range(n)]
table = pa.Table.from_pylist(rows, schema=schema)
for version in ('1.0', '2.0'):
    pq.write_table(table, out + '/pyarrow-v%s.parquet' % version[0], data_page_version=version,
                   row_group_size=130, data_page_size=256, write_batch_size=16, compression='zstd')
pq.write_table(table, out + '/pyarrow-encodings.parquet', data_page_version='2.0', use_dictionary=False,
               row_group_size=130, data_page_size=512, write_batch_size=16, compression='zstd',
               use_compliant_nested_type=False,
               column_encoding={'must.list.item': 'DELTA_BINARY_PACKED', 'floats.list.item': 'BYTE_STREAM_SPLIT',
                                'point.y': 'DELTA_BYTE_ARRAY', 'attrs.key_value.key': 'DELTA_LENGTH_BYTE_ARRAY',
                                'flags.list.item': 'RLE'})
