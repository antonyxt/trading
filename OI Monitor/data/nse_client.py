
import pandas as pd
from nsepython import nsefetch


class NSEClient:

    def fetch_option_chain(self, symbol, expiry_date):

        base_url = (
            "https://www.nseindia.in/api/option-chain-v3"
            "?type=Indices&symbol={0}&expiry={1}"
        )

        oi_url = base_url.format(symbol, expiry_date)

        print(oi_url)

        oidata = nsefetch(oi_url)
        records = oidata["records"]["data"]

        rows = []

        for item in records:
            ce = item.get("CE", {})
            pe = item.get("PE", {})

            rows.append({
                "Expiry": item.get("expiryDates"),
                "Underlying": ce.get("underlyingValue") or pe.get("underlyingValue"),

                # Call (CE) columns
                "CE_OI": ce.get("openInterest", 0),
                "CE_Chng_OI": ce.get("changeinOpenInterest", 0),
                "CE_Volume": ce.get("totalTradedVolume", 0),
                "CE_IV": ce.get("impliedVolatility", 0),
                "CE_LTP": ce.get("lastPrice", 0),
                "CE_Chng": ce.get("change", 0),
                "CE_BidQty": ce.get("buyQuantity1", 0),
                "CE_Bid": ce.get("buyPrice1", 0),
                "CE_Ask": ce.get("sellPrice1", 0),
                "CE_AskQty": ce.get("sellQuantity1", 0),

                # Strike Price
                "Strike": item.get("strikePrice"),

                # Put (PE) columns
                "PE_BidQty": pe.get("buyQuantity1", 0),
                "PE_Bid": pe.get("buyPrice1", 0),
                "PE_Ask": pe.get("sellPrice1", 0),
                "PE_AskQty": pe.get("sellQuantity1", 0),
                "PE_Chng": pe.get("change", 0),
                "PE_LTP": pe.get("lastPrice", 0),
                "PE_IV": pe.get("impliedVolatility", 0),
                "PE_Volume": pe.get("totalTradedVolume", 0),
                "PE_Chng_OI": pe.get("changeinOpenInterest", 0),
                "PE_OI": pe.get("openInterest", 0),
            })

        return pd.DataFrame(rows)
