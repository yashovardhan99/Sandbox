import requests
import json
import datetime
import polars as pl
import sys


def download_index_data(
    index_name: str,
    start_date: datetime.date,
    end_date: datetime.date = datetime.date.today(),
):
    URL = "https://www.niftyindices.com/Backpage.aspx/getHistoricaldatatabletoString"
    raw_data = "{{\"cinfo\":\"{{'name':'{index_name}','startDate':'{start_date}','endDate':'{end_date}','indexName':'{index_name}'}}\"}}".format(
        index_name=index_name,
        start_date=start_date.strftime("%d-%b-%Y"),
        end_date=end_date.strftime("%d-%b-%Y"),
    )

    headers = {
        "Content-Type": "application/json; charset=utf-8",
        "User-Agent": "Mozilla/5.0",
    }
    response = requests.post(URL, data=raw_data, headers=headers)
    response.raise_for_status()

    data = response.json()["d"]
    return json.loads(data)


if __name__ == "__main__":
    index_name = "NIFTY 50" if len(sys.argv) < 2 else sys.argv[1]
    data = download_index_data(index_name, datetime.date(2005, 1, 1))
    df = pl.from_dicts(data).select(
        pl.col("INDEX_NAME")
        .str.extract_all("[a-zA-Z]+|[0-9]+")
        .list.join(" ")
        .str.to_titlecase()
        .alias("Index Name"),
        pl.col("HistoricalDate").str.to_date("%d %b %Y").alias("Date"),
        pl.col("OPEN").cast(pl.Decimal(None, 2), strict=False).alias("Open"),
        pl.col("HIGH").cast(pl.Decimal(None, 2), strict=False).alias("High"),
        pl.col("LOW").cast(pl.Decimal(None, 2), strict=False).alias("Low"),
        pl.col("CLOSE").cast(pl.Decimal(None, 2), strict=False).alias("Close"),
    )
    df.write_parquet(f"data/indices/{index_name.replace(' ', '_')}.parquet")
