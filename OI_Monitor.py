import sys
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

class TimeAxisItem(pg.AxisItem):

    def tickStrings(self, values, scale, spacing):
        ist = ZoneInfo("Asia/Kolkata")

        return [
            datetime.fromtimestamp(value, tz=ist).strftime("%H:%M")
            for value in values
        ]


class CrosshairPlot(pg.PlotWidget):

    mouseMoved = pyqtSignal(float, float)

    def __init__(self, title, y_label, parent=None):
        super().__init__()

        self.base_title = title
        self.parent_window = parent

        self.setBackground('#151922')
        self.setTitle(title, color='w', size='12pt')
        self.setLabel('left', y_label)
        self.setLabel('bottom', 'Time')
        self.showGrid(x=True, y=True, alpha=0.25)
        self.addLegend()

        self.setMouseEnabled(x=True, y=True)

        self.setSizePolicy(
            QSizePolicy.Policy.Expanding,
            QSizePolicy.Policy.Expanding
        )

        self.v_line = pg.InfiniteLine(
            angle=90,
            movable=False,
            pen=pg.mkPen('#AAAAAA', style=Qt.PenStyle.DashLine)
        )

        self.h_line = pg.InfiniteLine(
            angle=0,
            movable=False,
            pen=pg.mkPen('#AAAAAA', style=Qt.PenStyle.DashLine)
        )

        self.addItem(self.v_line, ignoreBounds=True)
        self.addItem(self.h_line, ignoreBounds=True)

        self.proxy = pg.SignalProxy(
            self.scene().sigMouseMoved,
            rateLimit=30,
            slot=self.mouse_moved
        )

    def leaveEvent(self, event):

        self.setTitle(
            self.base_title,
            color='w',
            size='12pt'
        )

        super().leaveEvent(event)

    def mouse_moved(self, event):

        pos = event[0]

        if self.plotItem.vb.sceneBoundingRect().contains(pos):

            point = self.plotItem.vb.mapSceneToView(pos)

            x = point.x()
            y = point.y()

            # Local horizontal crosshair
            self.h_line.setPos(y)

            timestamp = datetime.fromtimestamp(
                x, tz=ZoneInfo("Asia/Kolkata")
            )

            time_text = timestamp.strftime("%d-%m-%Y %H:%M:%S")

            self.setTitle(
                f"{self.base_title} | Time: {time_text} | Y: {y:,.2f}",
                color='w',
                size='12pt'
            )

            # Notify main window to synchronize vertical lines
            if self.parent_window:
                self.parent_window.sync_crosshair(x)

    def set_vertical_position(self, x):
        self.v_line.setPos(x)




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

        # Persistent worker thread
        self.fetch_thread = QThread(self)

        self.fetch_worker = IOFetchWorker(self.pullIO_Data)
        self.fetch_worker.moveToThread(self.fetch_thread)

        # Connect signals
        self.fetch_request.connect(self.fetch_worker.fetch)

        self.fetch_worker.finished.connect(self.on_fetch_complete)
        self.fetch_worker.error.connect(self.on_fetch_error)

        # Start thread once
        self.fetch_thread.start()

        self.symbol = "NIFTY"


        payload = nse_optionchain_scrapper(self.symbol)
        self.expiryDate = payload['expiryDates'][0]
        self.setWindowTitle(f"{self.symbol} Option Chain - OI Monitor(Expiry: {self.expiryDate})")
        self.resize(1400, 900)

        # You will initialize your data here
        self.storagePath = Path(Config.OC_DIR) / "now"
        self.history_file = self.storagePath / f"{self.symbol.lower()}_oi_history.csv"

        self.history = pd.DataFrame()

        if self.history_file.exists():
            self.history = pd.read_csv(
                self.history_file,
                parse_dates=['timestamp']
            )
            self.history['timestamp'] = pd.to_datetime(
                self.history['timestamp']
            )

            if self.history['timestamp'].dt.tz is None:
                self.history['timestamp'] = self.history['timestamp'].dt.tz_localize(
                    'Asia/Kolkata'
                )
            else:
                self.history['timestamp'] = self.history['timestamp'].dt.tz_convert(
                    'Asia/Kolkata'
                )
            print(f"Loaded {len(self.history)} historical snapshots")

        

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
        self.history_table = QTableWidget()

        self.history_table.setEditTriggers(
            QTableWidget.EditTrigger.NoEditTriggers
        )

        self.history_table.setAlternatingRowColors(True)
        self.history_table.setSortingEnabled(False)

        self.history_table.horizontalHeader().setSectionResizeMode(
            QHeaderView.ResizeMode.ResizeToContents
        )

        self.history_table.horizontalHeader().setSectionResizeMode(
            QHeaderView.ResizeMode.ResizeToContents
        )

        # (0, 1) Market Structure
        self.structure_chart = CrosshairPlot(
            "Market Structure",
            "Price Boundaries",
            self
        )

        # (1, 0) OI Momentum
        self.momentum_chart = CrosshairPlot(
            "OI Momentum",
            "OI Change (%)",
            self
        )

        # (1, 1) Cumulative OI
        self.oi_chart = CrosshairPlot(
            "Cumulative OI",
            "OI (Contracts)",
            self
        )

        # Add widgets to grid
        grid.addWidget(self.history_table, 0, 0)
        grid.addWidget(self.structure_chart, 0, 1)
        grid.addWidget(self.momentum_chart, 1, 0)
        grid.addWidget(self.oi_chart, 1, 1)

        # Equal row and column proportions
        grid.setColumnStretch(0, 1)
        grid.setColumnStretch(1, 1)

        grid.setRowStretch(0, 1)
        grid.setRowStretch(1, 1)

        layout.addLayout(grid, stretch=1)


        # Date axes: configure once, not on every refresh
        self.structure_chart.setAxisItems({
            'bottom': TimeAxisItem(orientation='bottom')
        })

        self.oi_chart.setAxisItems({
            'bottom': TimeAxisItem(orientation='bottom')
        })

        self.momentum_chart.setAxisItems({
            'bottom': TimeAxisItem(orientation='bottom')
        })

        # Shared time axis, independent Y axes
        self.oi_chart.setXLink(self.structure_chart)
        self.momentum_chart.setXLink(self.structure_chart)

        # Zero reference line for momentum
        self.momentum_chart.addLine(
            y=0,
            pen=pg.mkPen('#888888', style=Qt.PenStyle.DashLine)
        )
        # -----------------------------
        # Auto refresh timer
        # -----------------------------

        self.timer = QTimer(self)
        self.timer.setSingleShot(True)
        self.timer.timeout.connect(self.on_timer_timeout)

        self.schedule_next_refresh()

        if not self.history.empty:
            self.plot_charts()
            self.update_history_table()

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

        # Integrate your existing API code here
        baseOI='https://www.nseindia.in/api/option-chain-v3?type=Indices&symbol={0}&expiry={1}'
        oiURL = baseOI.format(self.symbol, self.expiryDate)
        print(oiURL)
        oidata = nsefetch(oiURL)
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
                # Strike Price (Center)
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

        self.df = pd.DataFrame(rows)
        self.storagePath.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%y%m%d_%H%M")
        output_file = self.storagePath / f"{timestamp}_{self.symbol.lower()}_option_chain.csv"

        self.df.to_csv(output_file, index=False)
        print(f"Saved {len(self.df)} strikes to {output_file}")
        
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

    # =================================
    # Your OI processing function
    # =================================

    
    def process_OI_Data(self):

        spot = float(self.df["Underlying"].iloc[0])

        # ATM strike (for reference)
        atm = min(self.df["Strike"], key=lambda x: abs(x - spot))

        # Dynamic strike ranges
        ranges = self.calculate_oi_ranges(spot)

        # Filter CE and PE strikes
        ce_l1_data = self.df[self.df["Strike"].isin(ranges["CE_L1"])]
        ce_l2_data = self.df[self.df["Strike"].isin(ranges["CE_L2"])]

        pe_l1_data = self.df[self.df["Strike"].isin(ranges["PE_L1"])]
        pe_l2_data = self.df[self.df["Strike"].isin(ranges["PE_L2"])]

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

        self.history = pd.concat(
            [self.history, pd.DataFrame([snapshot])],
            ignore_index=True
        )


    def save_history(self):

        self.history_file.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.history.to_csv(
            self.history_file,
            index=False
        )

    def on_fetch_error(self, error):

        self.status_label.setText(f"Refresh failed: {error}")
        print("Refresh error:", error)

        self.refresh_btn.setEnabled(True)

    def on_fetch_complete(self):

        try:
            self.process_OI_Data()

            if not self.history.empty:
                self.save_history()
                self.plot_charts()
                self.update_history_table()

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

    def update_history_table(self):

        if self.history.empty:
            return

        # Show latest 100 snapshots
        df = self.history.tail(100).copy()

        # Format timestamp for display
        df['timestamp'] = pd.to_datetime(
            df['timestamp']
        ).dt.strftime('%H:%M:%S')

        self.history_table.setSortingEnabled(False)
        self.history_table.verticalHeader().setVisible(False)

        self.history_table.setRowCount(len(df))
        self.history_table.setColumnCount(len(df.columns))

        self.history_table.setHorizontalHeaderLabels(
            df.columns.tolist()
        )

        for row_idx, row in enumerate(df.itertuples(index=False)):

            for col_idx, value in enumerate(row):
                if isinstance(value, (float, np.floating)):
                    value = f"{value:.2f}"
                item = QTableWidgetItem(str(value))

                self.history_table.setItem(
                    row_idx,
                    col_idx,
                    item
                )

        self.history_table.scrollToBottom()

    # =================================
    # Plot both charts
    # =================================

    def plot_charts(self):

        history = self.history.copy()

        if len(history) < 2:
            return

        history = (
            history.sort_values('timestamp')
            .reset_index(drop=True)
        )

        timestamps = history['timestamp'].apply(lambda x: x.timestamp())

        # -----------------------------
        # 1. Price boundaries
        # -----------------------------

        price_cols = [
            'p_l1', 'c_l1',
            'p_l2', 'c_l2',
            'spot'
        ]

        price_data = history[price_cols].astype(float)

        price_styles = {
            'c_l1': ('#3987E8', Qt.PenStyle.SolidLine),
            'c_l2': ('#3987E8', Qt.PenStyle.DashLine),
            'p_l1': ('#F39C38', Qt.PenStyle.SolidLine),
            'p_l2': ('#F39C38', Qt.PenStyle.DashLine),
            'spot': ("#FFFFFF", Qt.PenStyle.SolidLine)
        }

        self.plot_series(
            chart=self.structure_chart,
            timestamps=timestamps,
            data=price_data,
            styles=price_styles
        )

        # -----------------------------
        # 2. Cumulative OI
        # -----------------------------

        oi_cols = [
            'ce_oi_l1', 'pe_oi_l1',
            'ce_oi_l2', 'pe_oi_l2'
        ]

        oi_data = history[oi_cols].astype(float)

        oi_styles = {
            'ce_oi_l1': ('#3987E8', Qt.PenStyle.SolidLine),
            'ce_oi_l2': ('#3987E8', Qt.PenStyle.DashLine),
            'pe_oi_l1': ('#F39C38', Qt.PenStyle.SolidLine),
            'pe_oi_l2': ('#F39C38', Qt.PenStyle.DashLine),
        }

        self.plot_series(
            chart=self.oi_chart,
            timestamps=timestamps,
            data=oi_data,
            styles=oi_styles
        )

        # -----------------------------
        # 3. OI Momentum
        # -----------------------------

        
        oi_change = (
            history[oi_cols]
            .astype(float)
            .pct_change(fill_method=None) * 100
        )

        momentum_styles = {
            'ce_oi_l1': ('#3987E8', Qt.PenStyle.SolidLine),
            'ce_oi_l2': ('#3987E8', Qt.PenStyle.DashLine),
            'pe_oi_l1': ('#F39C38', Qt.PenStyle.SolidLine),
            'pe_oi_l2': ('#F39C38', Qt.PenStyle.DashLine),
        }
        

        self.plot_series(
            chart=self.momentum_chart,
            timestamps=timestamps,
            data=oi_change,
            styles=momentum_styles
        )


    
    def plot_series(self, chart, timestamps, data, styles):

        # Remove previous data curves and their legend entries
        plot_item = chart.getPlotItem()

        for item in plot_item.listDataItems():

            if plot_item.legend is not None:
                plot_item.legend.removeItem(item)

            plot_item.removeItem(item)

        # Draw updated curves
        for col in data.columns:

            color, line_style = styles[col]

            chart.plot(
                timestamps,
                data[col].to_numpy(),
                pen=pg.mkPen(
                    color,
                    width=2,
                    style=line_style
                ),
                name=col.upper()
            )

    # =================================
    # Crosshair interaction
    # =================================

    def sync_crosshair(self, x):

        self.structure_chart.set_vertical_position(x)
        self.momentum_chart.set_vertical_position(x)
        self.oi_chart.set_vertical_position(x)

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
