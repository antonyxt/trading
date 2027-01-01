
from pathlib import Path
from datetime import datetime

import pandas as pd


class DataStorage:

    def __init__(self, storage_path, history_file):

        self.storage_path = Path(storage_path)
        self.history_file = Path(history_file)

    def getOptionChainFiles(self, symbol):
        """
        Get all option chain files for a specific symbol.
        """
        files = [f for f in self.storage_path.glob(f"*_{self.get_opchain_chain_postfix(symbol)}") if f.is_file()]
        sorted_files = sorted(files, key=lambda f: f.name)
        print("\n".join(f.name for f in sorted_files))
        return sorted_files

    def load_history(self):

        history = pd.DataFrame()

        if self.history_file.exists():

            history = pd.read_csv(
                self.history_file,
                parse_dates=["timestamp"]
            )

            history["timestamp"] = pd.to_datetime(
                history["timestamp"]
            )

            if history["timestamp"].dt.tz is None:
                history["timestamp"] = (
                    history["timestamp"].dt.tz_localize(
                        "Asia/Kolkata"
                    )
                )
            else:
                history["timestamp"] = (
                    history["timestamp"].dt.tz_convert(
                        "Asia/Kolkata"
                    )
                )

            print(
                f"Loaded {len(history)} historical snapshots"
            )

        return history

    def save_history(self, history):

        self.history_file.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        history.to_csv(
            self.history_file,
            index=False
        )

    def get_opchain_chain_postfix(self, symbol):
        return f"{symbol.lower()}_option_chain.csv"
    
    def save_option_chain(self, df, symbol):

        self.storage_path.mkdir(
            parents=True,
            exist_ok=True
        )

        timestamp = datetime.now().strftime("%y%m%d_%H%M")

        output_file = (
            self.storage_path /
            f"{timestamp}_{self.get_opchain_chain_postfix(symbol)}"
        )

        df.to_csv(output_file, index=False)

        print(
            f"Saved {len(df)} strikes to {output_file}"
        )

        return output_file
