"""Planar lon/lat display cells. Not H3 and not equal-area."""
import math

SIZES = (0.25, 0.5, 1.0, 2.0, 5.0)
def indices_sql(shape, size):
    if shape not in ("square", "hex") or size not in SIZES:
        raise ValueError("Invalid grid")
    if shape == "square":
        return f"CAST(floor(longitude/{size}) AS BIGINT)", f"CAST(floor(latitude/{size}) AS BIGINT)"
    q=f"(2.0*longitude/3.0/{size})"
    r=f"((-longitude/3.0+sqrt(3.0)*latitude/3.0)/{size})"
    y=f"(-{q}-{r})"
    xdiff=f"abs(round({q})-{q})"
    ydiff=f"abs(round({y})-{y})"
    zdiff=f"abs(round({r})-{r})"
    qi=f"CASE WHEN {xdiff}>{ydiff} AND {xdiff}>{zdiff} THEN -round({y})-round({r}) ELSE round({q}) END"
    ri=f"CASE WHEN {zdiff}>{ydiff} AND NOT ({xdiff}>{ydiff} AND {xdiff}>{zdiff}) THEN -round({q})-round({y}) ELSE round({r}) END"
    return f"CAST(({qi}) AS BIGINT)", f"CAST(({ri}) AS BIGINT)"

def geometry(shape,size,q,r):
    if shape=="square":
        lon,lat=(q+.5)*size,(r+.5)*size
        polygon=[[q*size,r*size],[(q+1)*size,r*size],[(q+1)*size,(r+1)*size],[q*size,(r+1)*size]]
    else:
        lon=1.5*size*q
        lat=math.sqrt(3)*size*(r+q/2)
        polygon=[[lon+size*math.cos(math.radians(i*60)),lat+size*math.sin(math.radians(i*60))] for i in range(6)]
    polygon.append(polygon[0])
    return lon,lat,polygon
