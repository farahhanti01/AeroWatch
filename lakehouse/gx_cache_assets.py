"""Cache the static dependencies referenced by the native GX 1.1 templates.
Run explicitly once; serving and DAG generation require no network.
"""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import subprocess
from pathlib import Path

from gx_docs import GX_ROOT, atomic_json

VENDOR=GX_ROOT/"vendor"
ASSETS={
 "https://unpkg.com/bootstrap-table@1.19.1/dist/bootstrap-table.min.css":"bootstrap-table.min.css",
 "https://maxcdn.bootstrapcdn.com/bootstrap/4.3.1/css/bootstrap.min.css":"bootstrap.min.css",
 "https://unpkg.com/bootstrap-table@1.19.0/dist/extensions/filter-control/bootstrap-table-filter-control.min.css":"bootstrap-table-filter-control.min.css",
 "https://unpkg.com/bootstrap-table@1.19.0/dist/extensions/filter-control/bootstrap-table-filter-control.css":"bootstrap-table-filter-control.css",
 "https://cdnjs.cloudflare.com/ajax/libs/bootstrap-datepicker/1.9.0/css/bootstrap-datepicker.min.css":"bootstrap-datepicker.min.css",
 "https://cdn.jsdelivr.net/npm/@forevolve/bootstrap-dark@1.1.0/dist/css/bootstrap-prefers-dark.css":"bootstrap-prefers-dark.css",
 "https://cdn.jsdelivr.net/npm/vega@5":"vega.js",
 "https://cdn.jsdelivr.net/npm/vega-lite@4":"vega-lite.js",
 "https://cdn.jsdelivr.net/npm/vega-embed@6":"vega-embed.js",
 "https://code.jquery.com/jquery-3.4.1.min.js":"jquery-3.4.1.min.js",
 "https://cdnjs.cloudflare.com/ajax/libs/popper.js/1.12.9/umd/popper.min.js":"popper.min.js",
 "https://stackpath.bootstrapcdn.com/bootstrap/4.3.1/js/bootstrap.min.js":"bootstrap.min.js",
 "https://unpkg.com/bootstrap-table@1.19.1/dist/bootstrap-table.min.js":"bootstrap-table.min.js",
 "https://unpkg.com/bootstrap-table@1.19.1/dist/extensions/filter-control/bootstrap-table-filter-control.min.js":"bootstrap-table-filter-control.min.js",
 "https://cdnjs.cloudflare.com/ajax/libs/bootstrap-datepicker/1.9.0/js/bootstrap-datepicker.min.js":"bootstrap-datepicker.min.js",
 "https://great-expectations-web-assets.s3.us-east-2.amazonaws.com/full_logo_dark.png":"gx-logo-dark.png",
 "https://great-expectations-web-assets.s3.us-east-2.amazonaws.com/logo-long.png":"gx-logo.png",
 "https://cdnjs.cloudflare.com/ajax/libs/font-awesome/5.15.4/css/all.min.css":"fontawesome/css/all.min.css",
}
for font in ("fa-brands-400","fa-regular-400","fa-solid-900"):
    for ext in ("woff2","woff","ttf","eot","svg"):
        ASSETS[f"https://cdnjs.cloudflare.com/ajax/libs/font-awesome/5.15.4/webfonts/{font}.{ext}"]=f"fontawesome/webfonts/{font}.{ext}"


def fetch(item):
    url,name=item
    target=VENDOR/name
    if name in ("gx-logo.png", "gx-logo-dark.png"):
        body=(GX_ROOT/"gx/uncommitted/data_docs/local_site/static/images/logo-long.png").read_bytes()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
    elif target.exists():
        body=target.read_bytes()
    else:
        # curl uses the platform certificate store (Schannel on Windows).
        target.parent.mkdir(parents=True,exist_ok=True)
        temporary=target.with_suffix(target.suffix+".download")
        subprocess.run(["curl","--fail","--location","--silent","--show-error","--retry","2",
                        "--max-time","45","--output",str(temporary),url],check=True)
        body=temporary.read_bytes()
        if not body:
            raise RuntimeError("Empty resource "+name)
        temporary.replace(target)
    return url,{"file":name,"sha256":sha256(body).hexdigest(),"bytes":len(body)}


if __name__=="__main__":
    with ThreadPoolExecutor(max_workers=6) as pool:
        result=dict(pool.map(fetch,ASSETS.items()))
    atomic_json(VENDOR/"manifest.json",result)
    print("GX cached resources",len(result))
