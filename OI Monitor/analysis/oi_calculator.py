
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np


class OICalculator:

    def calculate_unitprice(self, option_list):

        option_list["unitprice"] = (
            (option_list["LTP"] - option_list["intrinsic"]) /
            option_list["distance"].replace(0, np.nan)
        )

        option_list["weighted_unitprice"] = (
            option_list["unitprice"] * option_list["OI"]
        )

        total_oi = option_list["OI"].sum()

        return (
            round(option_list["weighted_unitprice"].sum() / total_oi, 4)
            if total_oi > 0 else 0
        )

    def calculate_ce_unit_premium(self, spot, ce_list):

        ce_list = ce_list.rename(columns={
            "CE_OI": "OI",
            "CE_LTP": "LTP"
        })

        # equivalent to intrinsic = max(spot - strike, 0)
        ce_list["intrinsic"] = (spot - ce_list["Strike"]).clip(lower=0)

        ce_list["distance"] = (ce_list["Strike"] - spot).abs().replace(0, 1)

        return self.calculate_unitprice(ce_list)
    
    def calculate_pe_unit_premium(self, spot, pe_list):

        pe_list = pe_list.rename(columns={
            "PE_OI": "OI",
            "PE_LTP": "LTP"
        })
        # equivalent to intrinsic = max(strike - spot, 0)
        pe_list["intrinsic"] = (pe_list["Strike"] - spot).clip(lower=0)

        pe_list["distance"] = (pe_list["Strike"] - spot).abs().replace(0, 1)

        return self.calculate_unitprice(pe_list)

    def calculate_oi_ranges(self, spot, strike_step=50):
        """
        Calculate dynamic CE and PE strike ranges.

        L1:
            Nearest OTM + 2 ITM strikes

        L2:
            Next 2 additional ITM strikes

        ATM excluded.
        """

        # Find lower and upper strikes surrounding spot
        lower = int(spot // strike_step) * strike_step
        upper = lower + strike_step

        # CE: nearest OTM is above spot
        ce_l1 = [upper, lower, lower - strike_step]

        ce_l2 = [
            lower - 2 * strike_step,
            lower - 3 * strike_step
        ]

        # PE: nearest OTM is below spot
        pe_l1 = [lower, upper, upper + strike_step]

        pe_l2 = [
            upper + 2 * strike_step,
            upper + 3 * strike_step
        ]

        return {
            "CE_L1": ce_l1,
            "CE_L2": ce_l2,
            "PE_L1": pe_l1,
            "PE_L2": pe_l2
        }

    def calculate(self, df):

        if df is None or df.empty:
            return None

        spot = float(df["Underlying"].iloc[0])

        # ATM strike (for reference)
        atm = min(df["Strike"], key=lambda x: abs(x - spot))

        # Dynamic strike ranges
        ranges = self.calculate_oi_ranges(spot)

        # Filter CE and PE strikes
        ce_l1_data = df[df["Strike"].isin(ranges["CE_L1"])]
        ce_l2_data = df[df["Strike"].isin(ranges["CE_L2"])]

        pe_l1_data = df[df["Strike"].isin(ranges["PE_L1"])]
        pe_l2_data = df[df["Strike"].isin(ranges["PE_L2"])]

        # Check missing strikes
        for key, data in [
            ("CE_L1", ce_l1_data),
            ("CE_L2", ce_l2_data),
            ("PE_L1", pe_l1_data),
            ("PE_L2", pe_l2_data)
        ]:
            if len(data) != len(ranges[key]):
                print(f"Warning: Missing strikes in {key}")

        # Aggregate OI
        ce_oi_sum_l1 = ce_l1_data["CE_OI"].sum()
        pe_oi_sum_l1 = pe_l1_data["PE_OI"].sum()

        ce_oi_sum_l2 = ce_l2_data["CE_OI"].sum()
        pe_oi_sum_l2 = pe_l2_data["PE_OI"].sum()

        # Average L1 option premiums
        ce_l1_avg_price = ce_l1_data["CE_LTP"].mean()
        pe_l1_avg_price = pe_l1_data["PE_LTP"].mean()

        # Expected movement boundaries
        range_width = ce_l1_avg_price + pe_l1_avg_price

        snapshot = {
            'timestamp': datetime.now(ZoneInfo("Asia/Kolkata")),
            'spot': spot,
            'atm': atm,

            # Premium-derived price boundaries
            'p_l1': spot - pe_l1_avg_price,
            'c_l1': spot + ce_l1_avg_price,
            'p_l2': spot - range_width,
            'c_l2': spot + range_width,

            # Premium metrics
            'ce_pr_l1': self.calculate_ce_unit_premium(spot, ce_l1_data),
            'pe_pr_l1': self.calculate_pe_unit_premium(spot, pe_l1_data),
            'ce_pr_l2': self.calculate_ce_unit_premium(spot, ce_l2_data),
            'pe_pr_l2': self.calculate_pe_unit_premium(spot, pe_l2_data),

            # Cumulative OI
            'ce_oi_l1': ce_oi_sum_l1,
            'pe_oi_l1': pe_oi_sum_l1,
            'ce_oi_l2': ce_oi_sum_l2,
            'pe_oi_l2': pe_oi_sum_l2,
        }

        return snapshot
