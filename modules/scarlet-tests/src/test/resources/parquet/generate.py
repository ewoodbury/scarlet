# Writes the Parquet files of this folder: uv run --with pyarrow --with pandas generate.py .
import sys, datetime as d, pyarrow as pa, pyarrow.parquet as pq, pandas as pd
out=sys.argv[1]
t=[d.datetime(2024,1,2,3,4,5,678901),None,d.datetime(1969,12,31,23,59,59,999999)]
ms=[d.datetime(2024,1,2,3,4,5,678000),None,d.datetime(1969,12,31,23,59,59,999000)]
tab=pa.table({
 'id':pa.array([1,2,3],pa.int64()),
 'us':pa.array(t,pa.timestamp('us')),'ms':pa.array(ms,pa.timestamp('ms')),
 'ns':pa.array(t,pa.timestamp('ns')),
 'us_utc':pa.array(t,pa.timestamp('us',tz='UTC')),
 'u8':pa.array([1,None,255],pa.uint8()),'u16':pa.array([1,None,65535],pa.uint16()),
 'u32':pa.array([1,None,2**32-1],pa.uint32()),'u64':pa.array([1,None,2**64-1],pa.uint64()),
 'i8':pa.array([1,None,-128],pa.int8()),
 's':pa.array([{'a':1,'b':'x'},None,{'a':None,'b':'y'}]),
 'l':pa.array([[1,2],None,[]],pa.list_(pa.int32())),
 'name':pa.array(['a',None,'c'])})
pq.write_table(tab,out+'/pyarrow-types.parquet')
pq.write_table(tab.select(['id','us']),out+'/pyarrow-int96.parquet',use_deprecated_int96_timestamps=True)
df=pd.DataFrame({'id':[1,2],'moment':pd.to_datetime(['2024-01-02 03:04:05.678901','1999-12-31'],format='ISO8601')}); print(df.dtypes)
df.to_parquet(out+'/pandas.parquet')
for f in ('pyarrow-types','pyarrow-int96','pandas'): print(pq.ParquetFile(out+f'/{f}.parquet').schema)
import random
r=random.Random(7)
n=2000
rows=pa.table({'id':pa.array(range(n),pa.int64()),'n':pa.array([None if r.random()<.1 else r.randrange(40) for _ in range(n)],pa.int32()),
 'name':pa.array([None if r.random()<.1 else 'name-%d'%r.randrange(30) for _ in range(n)]),
 'moment':pa.array([None if r.random()<.1 else d.datetime(2020,1,1)+d.timedelta(microseconds=r.randrange(10**15)) for _ in range(n)],pa.timestamp('us'))})
for v in ('1.0','2.0'):
    for plain in (False,True):
        pq.write_table(rows,out+'/pages-v%s%s.parquet'%(v[0],'-plain' if plain else ''),data_page_version=v,use_dictionary=not plain,row_group_size=700,data_page_size=1024)
m=pa.table({'id':rows['id'],'n':rows['n'],'big':pa.array([None if r.random()<.1 else r.choice((-2**63,2**63-1,r.randrange(-10**12,10**12))) for _ in range(n)],pa.int64()),
 'name':rows['name'],'path':pa.array(['/data/2024/%05d/%s'%(i//7,'x'*(i%5)) for i in range(n)]),
 'f':pa.array([None if r.random()<.1 else r.random() for _ in range(n)]),'g':pa.array([r.randrange(1,1000)/8 for _ in range(n)],pa.float32()),
 'flag':pa.array([None if r.random()<.1 else r.random()<.5 for _ in range(n)]),'solid':pa.array([i%3==0 for i in range(n)])})
D,L,B,S='DELTA_BINARY_PACKED','DELTA_LENGTH_BYTE_ARRAY','DELTA_BYTE_ARRAY','BYTE_STREAM_SPLIT'
for v in ('1.0','2.0'):
    pq.write_table(m,out+'/encodings-v%s.parquet'%v[0],data_page_version=v,use_dictionary=False,row_group_size=900,data_page_size=2048,
      column_encoding={'id':D,'n':D,'big':D,'name':L,'path':B,'f':S,'g':S,'flag':'RLE' if v=='2.0' else 'PLAIN','solid':'RLE' if v=='2.0' else 'PLAIN'})
fine=[None if r.random()<.1 else d.datetime(1900,1,1)+d.timedelta(microseconds=r.randrange(8*10**15)) for _ in range(n)]
k=pa.table({'id':rows['id'],'ns':pa.array(fine,pa.timestamp('ns')),'u8':pa.array([i%256 for i in range(n)],pa.uint8()),'u16':pa.array([i*32 for i in range(n)],pa.uint16()),
 'u32':pa.array([None if i%9==0 else 2**32-1-i*7 for i in range(n)],pa.uint32()),'u64':pa.array([None if i%9==0 else 2**62+i for i in range(n)],pa.uint64())})
for plain in (False,True):
    name='-plain' if plain else ''
    pq.write_table(k,out+'/stored%s.parquet'%name,use_dictionary=not plain,row_group_size=700,data_page_size=1024)
    pq.write_table(pa.table({'id':rows['id'],'moment':pa.array(fine,pa.timestamp('us'))}),out+'/int96%s.parquet'%name,use_deprecated_int96_timestamps=True,use_dictionary=not plain,row_group_size=700,data_page_size=1024)
pq.write_table(pa.table({'id':[1,2],'ns':pa.array([1000,1001],pa.timestamp('ns')),'u64':pa.array([1,2**63],pa.uint64())}),out+'/inexact.parquet')
