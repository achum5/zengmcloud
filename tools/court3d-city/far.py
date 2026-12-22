import sys,os,time,duckdb,math
key,lat,lon,km=sys.argv[1],*map(float,sys.argv[2:5])
d=f'/tmp/city/raw/{key}-far'; os.makedirs(d,exist_ok=True)
dy=km/111; dx=dy/math.cos(math.radians(lat))
con=duckdb.connect(); con.execute("LOAD httpfs; LOAD spatial; SET s3_region='us-west-2'; SET s3_access_key_id=''; SET s3_secret_access_key=''; SET s3_session_token=''; SET threads=16; SET enable_progress_bar=false")
R='s3://overturemaps-us-west-2/release/2026-12-16.0/theme=base'
box=f"bbox.xmin<{lon+dx} AND bbox.xmax>{lon-dx} AND bbox.ymin<{lat+dy} AND bbox.ymax>{lat-dy}"
big="(bbox.xmax-bbox.xmin)>0.008"
for k,sel,w in (('water','names.primary as name,class,subtype',big),('land_cover','subtype',"(bbox.xmax-bbox.xmin)>0.01 and cartography.min_zoom<=8")):
    t=time.time(); o=f'{d}/{k}.parquet'
    if os.path.exists(o): continue
    con.execute(f"COPY (SELECT {sel}, ST_AsWKB(ST_SimplifyPreserveTopology(geometry,0.0008)) g FROM read_parquet('{R}/type={k}/*',hive_partitioning=0) WHERE {box} AND {w} AND st_geometrytype(geometry) in ('POLYGON','MULTIPOLYGON')) TO '{o}' (FORMAT parquet)")
    print(key,k,con.execute(f"select count(*) from '{o}'").fetchone(),round(time.time()-t))
