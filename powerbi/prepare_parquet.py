"""Create typed, local Parquet imports from the validated Gold and supplemental CSV exports."""
from pathlib import Path
import json
import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data/delta/exports/bi"
OUTPUT = SOURCE / "powerbi_parquet"
MODEL = ROOT / "powerbi/AeroWatch.SemanticModel/model.bim"
OUTPUT.mkdir(exist_ok=True)
model = json.loads(MODEL.read_text(encoding="utf-8-sig"))
types = {"string":pa.string(), "int64":pa.int64(), "double":pa.float64(),
         "boolean":pa.bool_(), "dateTime":pa.timestamp("us",tz="UTC")}
for entry in model["model"]["tables"]:
    name = entry["name"]
    columns = {c["name"]: (pa.date32() if c.get("formatString")=="yyyy-MM-dd" else types[c["dataType"]])
               for c in entry["columns"]}
    table = csv.read_csv(SOURCE / (name+".csv"), convert_options=csv.ConvertOptions(
        column_types=columns, strings_can_be_null=True, null_values=[""]))
    for i, field in enumerate(table.schema):
        if pa.types.is_timestamp(field.type):
            table = table.set_column(i, field.name, table.column(i).cast(pa.timestamp("us")))
    path=OUTPUT/(name+".parquet")
    pq.write_table(table,path,compression="snappy")
    # Local, typed import. The CSV transform has already been applied reproducibly above.
    entry["partitions"][0]["source"]["expression"] = [
        "let", f'    Source = Parquet.Document(File.Contents("{path}"))', "in Source"]
    print(name, table.num_rows)
if __name__=="__main__":
    import sys
    if "--update-model" in sys.argv:
        MODEL.write_text(json.dumps(model,ensure_ascii=False,indent=2),encoding="utf-8")
