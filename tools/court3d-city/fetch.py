# usage: fetch.py key lon0 lat0 lon1 lat1
import duckdb,sys,time,os
key=sys.argv[1]; x0,y0,x1,y1=map(float,sys.argv[2:6])
d=f'/tmp/city/raw/{key}'; os.makedirs(d,exist_ok=True)
R='s3://overturemaps-us-west-2/release/2026-12-16.0'
con=duckdb.connect()
con.execute("LOAD httpfs; LOAD spatial; SET s3_region='us-west-2'; SET s3_access_key_id=''; SET s3_secret_access_key=''; SET s3_session_token=''; SET threads=16; SET http_timeout=60000; SET enable_progress_bar=false")
box=f"bbox.xmin<{x1} AND bbox.xmax>{x0} AND bbox.ymin<{y1} AND bbox.ymax>{y0}"
Q={
'building':("buildings/type=building","id,names.primary as name,class,subtype,height,min_height,num_floors,roof_shape,roof_height,roof_direction,roof_orientation,facade_color,facade_material,roof_color,roof_material,has_parts,is_underground"),
'building_part':("buildings/type=building_part","id,building_id,names.primary as name,height,min_height,num_floors,min_floor,roof_shape,roof_height,roof_direction,roof_orientation,facade_color,facade_material,roof_color,roof_material,is_underground"),
'water':("base/type=water","id,names.primary as name,class,subtype"),
'land_use':("base/type=land_use","id,names.primary as name,class,subtype"),
'land':("base/type=land","id,names.primary as name,class,subtype"),
'infrastructure':("base/type=infrastructure","id,names.primary as name,class,subtype,height"),
'segment':("transportation/type=segment","id,names.primary as name,class,subtype,cast(road_flags as varchar) as flags,cast(level_rules as varchar) as lv"),
}
want=sys.argv[6].split(',') if len(sys.argv)>6 else Q
for k in want:
    p,c=Q[k]; t=time.time(); out=f'{d}/{k}.parquet'
    if os.path.exists(out): continue
    for a in range(3):
        try:
            con.execute(f"COPY (SELECT {c}, ST_AsWKB(geometry) AS g FROM read_parquet('{R}/theme={p}/*',hive_partitioning=0) WHERE {box}) TO '{out}' (FORMAT parquet)")
            break
        except Exception as e: print(k,str(e)[:300]); 
    print(key,k,round(time.time()-t,1), con.execute(f"select count(*) from '{out}'").fetchone(),flush=True)
