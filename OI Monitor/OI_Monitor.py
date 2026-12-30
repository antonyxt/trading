import sys
import os

# Get the absolute path of the root directory
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..')) # Adjust '..' based on nesting
sys.path.insert(0, project_root)

from zoneinfo import ZoneInfo
import numpy as np
import pandas as pd
from nsepython import nse_optionchain_scrapper, nsefetch
from config import Config
from pathlib import Path

from datetime import datetime, timedelta

from PyQt6.QtWidgets import (
    QApplication, QMainWindow, QWidget,
    QVBoxLayout, QHBoxLayout, QGridLayout,
    QPushButton, QLabel, QSizePolicy, QComboBox,
    QTableWidget, QTableWidgetItem, QHeaderView
)

from PyQt6.QtCore import (
    Qt, QTimer, pyqtSignal, QObject, 
    QThread, pyqtSlot
)
import pyqtgraph as pg

from ui.charts import ChartManager
from ui.table import HistoryTable
from analysis.oi_calculator import OICalculator
from data.nse_client import NSEClient
from data.storage import DataStorage
from data.worker import OptionChainWorker

class IOFetchWorker(QObject):

    finished = pyqtSignal()
    error = pyqtSignal(str)

    def __init__(self, fetch_function):
        super().__init__()
        self.fetch_function = fetch_function
        

    @pyqtSlot()
    def fetch(self):
        try:
            self.fetch_function()
            self.finished.emit()

        except Exception as e:
            self.error.emit(str(e))

class OI_Monitor(QMainWindow):

    fetch_request = pyqtSignal()
    def __init__(self):

        super().__init__()
        self.symbol = "NIFTY"
        
        # Persistent worker thread
        self.fetch_thread = QThread(self)
        self.oi_calculator = OICalculator()
        self.nse_client = NSEClient()

        self.fetch_worker = OptionChainWorker(
            self.nse_client,
            self.storage,
            self.symbol,
            self.expiryDate
        )
        self.fetch_worker.moveToThread(self.fetch_thread)

        # Connect signals
        self.fetch_request.connect(self.fetch_worker.fetch)

        self.fetch_worker.finished.connect(self.on_fetch_complete)
        self.fetch_worker.error.connect(self.on_fetch_error)

        # Start thread once
        self.fetch_thread.start()

        


        payload = nse_optionchain_scrapper(self.symbol)
        self.expiryDate = payload['expiryDates'][0]
        self.setWindowTitle(f"{self.symbol} Option Chain - OI Monitor(Expiry: {self.expiryDate})")
        self.resize(1400, 900)

        # You will initialize your data here
        self.storagePath = Path(Config.OC_DIR) / "now"
        self.history_file = self.storagePath / f"{self.symbol.lower()}_oi_history.csv"

        self.storage = DataStorage(
            storage_path=self.storagePath,
            history_file=self.history_file
        )

        self.history = self.storage.load_history()
        self.init()

    def init(self):

        # -----------------------------
        # Main UI
        # -----------------------------

        central = QWidget()
        self.setCentralWidget(central)

        layout = QVBoxLayout(central)

        # Top toolbar
        toolbar = QHBoxLayout()

        title = QLabel(f"{self.symbol} OI MONITOR({self.expiryDate})")

        title.setStyleSheet(
            "font-size:18px;font-weight:bold;"
        )

        self.status_label = QLabel("Waiting for data")

        self.refresh_btn = QPushButton("↻ Refresh")
        self.refresh_btn.setFixedWidth(120)
        self.refresh_btn.clicked.connect(self.refresh)

        toolbar.addWidget(title)
        toolbar.addStretch()
        toolbar.addWidget(self.status_label)

        # Refresh interval selector
        self.interval_combo = QComboBox()
        self.interval_combo.addItems(
            ["1", "2", "3", "4", "5"]
        )
        self.interval_combo.setCurrentText("1")
        self.interval_combo.setFixedWidth(65)
        self.interval_combo.setToolTip("Refresh interval in minutes")

        self.interval_combo.currentTextChanged.connect(
            self.change_refresh_interval
        )

        toolbar.addWidget(self.interval_combo)


        toolbar.addWidget(self.refresh_btn)

        layout.addLayout(toolbar)

        # -----------------------------
        # 2 x 2 Dashboard
        # -----------------------------

        grid = QGridLayout()
        grid.setSpacing(6)

        # (0, 0) Historical DataFrame
        self.history_table = HistoryTable()

        self.chart_manager = ChartManager(
                                history_table=self.history_table,
                                parent=self
                            )


        layout.addWidget(self.chart_manager.widget, stretch=1)




        # -----------------------------
        # Auto refresh timer
        # -----------------------------

        self.timer = QTimer(self)
        self.timer.setSingleShot(True)
        self.timer.timeout.connect(self.on_timer_timeout)

        self.schedule_next_refresh()

        if not self.history.empty:
            self.chart_manager.update_charts(self.history)
            self.history_table.update_data(self.history)

    def closeEvent(self, event):
        print("Close event triggered")
        self.timer.stop()

        self.fetch_thread.quit()
        self.fetch_thread.wait()

        event.accept()
        print("Application closed.")

    def schedule_next_refresh(self):
        now = datetime.now()

        # Next 5-minute clock boundary
        interval = int(self.interval_combo.currentText())

        # Find next NSE clock boundary
        next_minute = ((now.minute // interval) + 1) * interval

        next_time = now.replace(second=0, microsecond=0)

        if next_minute >= 60:
            next_time = next_time.replace(minute=0) + timedelta(hours=1)
        else:
            next_time = next_time.replace(minute=next_minute)

        delay_ms = int((next_time - now).total_seconds() * 1000)

        self.timer.start(max(1, delay_ms))

    def change_refresh_interval(self, value):

        # Restart timer immediately with new interval
        self.timer.stop()

        self.schedule_next_refresh()

        self.status_label.setText(
            f"Refresh interval: {value} min"
        )

    def on_timer_timeout(self):
        self.refresh()
        self.schedule_next_refresh()

    # =================================
    # Your data collection function
    # =================================

    def pullIO_Data(self):

        self.df = self.nse_client.fetch_option_chain(
            self.symbol,
            self.expiryDate
        )

        self.storage.save_option_chain(
            self.df,
            self.symbol
        )
           
    def on_fetch_error(self, error):

        self.status_label.setText(f"Refresh failed: {error}")
        print("Refresh error:", error)

        self.refresh_btn.setEnabled(True)

    def on_fetch_complete(self):

        try:
            snapshot = self.oi_calculator.calculate(self.df)
            if snapshot is not None:
                self.history = pd.concat(
                    [self.history, pd.DataFrame([snapshot])],
                    ignore_index=True
                )

            if not self.history.empty:
                self.storage.save_history(self.history)
                self.chart_manager.update_charts(self.history)
                self.history_table.update_data(self.history)

            self.status_label.setText(
                "Last updated: " +
                datetime.now().strftime("%H:%M:%S")
            )

        except Exception as e:

            self.status_label.setText(f"Refresh failed: {e}")
            print("Refresh error:", e)

        finally:
            self.refresh_btn.setEnabled(True)


    # =================================
    # Refresh function
    # =================================

    def refresh(self):

        if not self.fetch_thread.isRunning():
            print("Fetch thread not running. Restarting...")
            self.fetch_thread.start()

        self.refresh_btn.setEnabled(False)
        self.status_label.setText("Fetching data...")

        self.fetch_request.emit()

    
    # =================================
    # Plot both charts
    # =================================

        

def main():

    app = QApplication(sys.argv)

    pg.setConfigOptions(
        antialias=True
    )

    window = OI_Monitor()

    window.show()

    sys.exit(app.exec())


if __name__ == "__main__":
    main()
