
from zoneinfo import ZoneInfo

import pandas as pd

import time as pytime

from datetime import datetime,  timedelta
from pathlib import Path

from nsepython import nse_optionchain_scrapper

from PyQt6.QtWidgets import (
    QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QPushButton, QLabel, QComboBox
)

from PyQt6.QtCore import (
    Qt, QTimer, pyqtSignal, QThread
)

from config import Config

from ui.charts import ChartManager
from ui.table import HistoryTable

from analysis.oi_calculator import OICalculator

from data.nse_client import NSEClient
from data.storage import DataStorage

from data.worker import OptionChainWorker


class OI_Monitor(QMainWindow):

    fetch_request = pyqtSignal()

    def __init__(self, expiryDate=None):

        super().__init__()

        self.symbol = "NIFTY"

        # -----------------------------
        # NSE Configuration
        # -----------------------------

        payload = nse_optionchain_scrapper(self.symbol)

        if expiryDate is None:
            self.expiryDate = payload['expiryDates'][0]
            self.storagePath = Path(Config.OC_DIR) / "now"
        else:
            self.expiryDate = expiryDate
            self.storagePath = Path(Config.OC_DIR) / expiryDate


        self.setWindowTitle(
            f"{self.symbol} Option Chain - OI Monitor "
            f"(Expiry: {self.expiryDate})"
        )

        self.resize(1400, 900)

        # -----------------------------
        # Data Initialization
        # -----------------------------

        self.nse_client = NSEClient()
        self.oi_calculator = OICalculator()

        self.storage = DataStorage(
            storage_path=self.storagePath,
            history_file=self.getHistoryFilePath()
        )

        if expiryDate is None:
            self.history = self.storage.load_history()
        else:
            self.history = self.regenerateHistoryFile()

        # -----------------------------
        # Worker Thread
        # -----------------------------

        self._fetch_in_progress = False

        self.fetch_thread = QThread(self)

        self.fetch_worker = OptionChainWorker(
            self.nse_client,
            self.storage,
            self.symbol,
            self.expiryDate
        )

        self.fetch_worker.moveToThread(self.fetch_thread)

        self.fetch_request.connect(
            self.fetch_worker.fetch
        )

        self.fetch_worker.finished.connect(
            self.on_fetch_complete
        )

        self.fetch_worker.error.connect(
            self.on_fetch_error
        )

        self.fetch_thread.start()

        # -----------------------------
        # Initialize UI
        # -----------------------------

        self.init(expiryDate is None)

    def regenerateHistoryFile(self):
        """
        Regenerate the history file for the current expiry date.
        """
        history = pd.DataFrame()
        list_of_files = self.storage.getOptionChainFiles(self.symbol)
        for file in list_of_files:
            try:
                df = pd.read_csv(file)
                timestamp = datetime.strptime(
                    file.stem[:11], "%y%m%d_%H%M"
                ).replace(tzinfo=ZoneInfo("Asia/Kolkata"))
                snapshot = self.oi_calculator.calculate(df, timestamp)
                if snapshot is not None:
                    history = pd.concat(
                        [history, pd.DataFrame([snapshot])],
                        ignore_index=True
                    )
            except Exception as e:
                print(f"Error processing file {file}: {e}")
        return history
    
    def getHistoryFilePath(self):
        return self.storagePath / f"{self.symbol.lower()}_oi_history.csv"
    # =================================
    # UI Initialization
    # =================================

    def init(self, addTimer=True):

        central = QWidget()
        self.setCentralWidget(central)

        layout = QVBoxLayout(central)

        # -----------------------------
        # Toolbar
        # -----------------------------

        toolbar = QHBoxLayout()

        title = QLabel(
            f"{self.symbol} OI MONITOR({self.expiryDate})"
        )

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
            ["1", "2", "3", "4", "5", "-1"]
        )

        self.interval_combo.setCurrentText("1")
        self.interval_combo.setFixedWidth(65)

        self.interval_combo.setToolTip(
            "Refresh interval in minutes"
        )

        self.interval_combo.currentTextChanged.connect(
            self.change_refresh_interval
        )

        toolbar.addWidget(self.interval_combo)
        toolbar.addWidget(self.refresh_btn)

        layout.addLayout(toolbar)

        # -----------------------------
        # Charts and History Table
        # -----------------------------

        self.history_table = HistoryTable()

        self.chart_manager = ChartManager(
            history_table=self.history_table,
            parent=self
        )

        layout.addWidget(
            self.chart_manager.widget,
            stretch=1
        )

        # -----------------------------
        # Auto Refresh Timer
        # -----------------------------

        self.timer = QTimer(self)
        self.timer.setSingleShot(True)

        self.timer.timeout.connect(
            self.on_timer_timeout
        )
        if addTimer:
            self.schedule_next_refresh()

        # -----------------------------
        # Load Existing History
        # -----------------------------

        if not self.history.empty:

            self.chart_manager.update_charts(
                self.history
            )

            self.history_table.update_data(
                self.history
            )

    # =================================
    # Refresh Scheduling
    # =================================

    def schedule_next_refresh(self):

        now = datetime.now()

        interval = int(
            self.interval_combo.currentText()
        )

        if interval == -1:
            return
        
        next_minute = (
            (now.minute // interval) + 1
        ) * interval

        next_time = now.replace(
            second=0,
            microsecond=0
        )

        if next_minute >= 60:

            next_time = (
                next_time.replace(minute=0)
                + timedelta(hours=1)
            )

        else:

            next_time = next_time.replace(
                minute=next_minute
            )

        delay_ms = int(
            (next_time - now).total_seconds() * 1000
        )

        self.timer.start(max(1, delay_ms))

    def change_refresh_interval(self, value):

        self.timer.stop()

        self.schedule_next_refresh()

        self.status_label.setText(
            f"Refresh interval: {value} min"
        )

    def on_timer_timeout(self):

        self.refresh()

        self.schedule_next_refresh()

    # =================================
    # Refresh
    # =================================

    def refresh(self):

        if self._fetch_in_progress:
            return

        self._fetch_in_progress = True

        self.refresh_btn.setEnabled(False)

        self.status_label.setText(
            "Fetching data..."
        )

        self.fetch_request.emit()

    # =================================
    # Fetch Error
    # =================================

    def on_fetch_error(self, error):

        self._fetch_in_progress = False

        self.status_label.setText(
            f"Refresh failed: {error}"
        )

        print("Refresh error:", error)

        self.refresh_btn.setEnabled(True)

    # =================================
    # Fetch Complete
    # =================================

    def on_fetch_complete(self, df):


        self._fetch_in_progress = False
        
        try:
            start = pytime.perf_counter()
            
            timestamp = datetime.now(ZoneInfo("Asia/Kolkata"))
            snapshot = self.oi_calculator.calculate(df, timestamp)
            print(f"oi_calculator: {pytime.perf_counter() - start:.3f}")
            if snapshot is not None:

                self.history = pd.concat(
                    [
                        self.history,
                        pd.DataFrame([snapshot])
                    ],
                    ignore_index=True
                )
            print(f"pd.concat: {pytime.perf_counter() - start:.3f}")
            if not self.history.empty:

                self.storage.save_history(
                    self.history
                )
                print(f"save_history: {pytime.perf_counter() - start:.3f}")
                self.chart_manager.update_charts(
                    self.history
                )
                print(f"update_charts: {pytime.perf_counter() - start:.3f}")
                self.history_table.update_data(
                    self.history
                )
                print(f"history_table.update_data: {pytime.perf_counter() - start:.3f}")

            self.status_label.setText(
                "Last updated: " +
                datetime.now().strftime("%H:%M:%S")
            )
            

        except Exception as e:

            self.status_label.setText(
                f"Refresh failed: {e}"
            )

            print("Refresh error:", e)

        finally:

            self.refresh_btn.setEnabled(True)

    # =================================
    # Application Shutdown
    # =================================

    def closeEvent(self, event):

        print("Close event triggered")

        self.timer.stop()

        # Disconnect pending refresh requests
        try:
            self.fetch_request.disconnect(
                self.fetch_worker.fetch
            )
        except TypeError:
            pass

        # Wait for an active fetch to finish
        self.fetch_thread.quit()
        self.fetch_thread.wait()

        print("Application closed.")

        event.accept()
