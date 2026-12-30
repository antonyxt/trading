
from datetime import datetime
from zoneinfo import ZoneInfo


class OICalculator:

    def calculate_ce_unit_premium(self, spot, ce_list):
        unit_prices = []

        for option in ce_list:
            strike = option["strike"]
            premium = option["premium"]

            distance = abs(strike - spot)

            if distance == 0:
                continue

            intrinsic = max(spot - strike, 0)
            time_value = premium - intrinsic

            unit_prices.append(time_value / distance)

        return round(sum(unit_prices) / len(unit_prices), 4) if unit_prices else 0

    def calculate_pe_unit_premium(self, spot, pe_list):
        unit_prices = []

        for option in pe_list:
            strike = option["strike"]
            premium = option["premium"]

            distance = abs(strike - spot)

            if distance == 0:
                continue

            intrinsic = max(strike - spot, 0)
            time_value = premium - intrinsic

            unit_prices.append(time_value / distance)

        return round(sum(unit_prices) / len(unit_prices), 4) if unit_prices else 0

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
            'Premium': ce_l1_avg_price - pe_l1_avg_price,

            # Cumulative OI
            'ce_oi_l1': ce_oi_sum_l1,
            'pe_oi_l1': pe_oi_sum_l1,
            'ce_oi_l2': ce_oi_sum_l2,
            'pe_oi_l2': pe_oi_sum_l2,
        }

        return snapshot
