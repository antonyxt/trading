
import numpy as np
import pandas as pd

from PyQt6.QtWidgets import (
    QTableWidget,
    QTableWidgetItem,
    QHeaderView
)


class HistoryTable(QTableWidget):

    def __init__(self, parent=None):
        super().__init__(parent)

        self.setEditTriggers(
            QTableWidget.EditTrigger.NoEditTriggers
        )

        self.setAlternatingRowColors(True)
        self.setSortingEnabled(False)

        self.verticalHeader().setVisible(False)

        # Avoid repeated column-width calculations
        self.horizontalHeader().setSectionResizeMode(
            QHeaderView.ResizeMode.Interactive
        )

    def update_data(self, history, limit=100):

        if history is None or history.empty:
            return

        # Display latest snapshots
        df = history.tail(limit)

        # Format timestamp
        df = df.copy()

        df["timestamp"] = pd.to_datetime(
            df["timestamp"]
        ).dt.strftime("%H:%M:%S")

        # Prepare data before updating UI
        rows = df.itertuples(index=False, name=None)

        self.setUpdatesEnabled(False)

        try:

            self.setSortingEnabled(False)

            self.setRowCount(len(df))
            self.setColumnCount(len(df.columns))

            self.setHorizontalHeaderLabels(
                df.columns.tolist()
            )

            for row_idx, row in enumerate(rows):

                for col_idx, value in enumerate(row):

                    if isinstance(value, (float, np.floating)):
                        value = f"{value:.2f}"

                    item = QTableWidgetItem(str(value))

                    self.setItem(
                        row_idx,
                        col_idx,
                        item
                    )

            # Calculate column widths only once
            self.resizeColumnsToContents()

            self.scrollToBottom()

        finally:
            self.setUpdatesEnabled(True)
            self.viewport().update()
