
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import pyqtgraph as pg

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QWidget,
    QGridLayout,
    QSizePolicy,
)


IST = ZoneInfo("Asia/Kolkata")


class TimeAxisItem(pg.AxisItem):
    """Display Unix timestamps as Indian market time."""

    def tickStrings(self, values, scale, spacing):
        return [
            datetime.fromtimestamp(value, tz=IST).strftime("%H:%M")
            for value in values
        ]


class CrosshairPlot(pg.PlotWidget):
    """Plot widget with local horizontal and synchronized vertical crosshairs."""

    mouseMoved = pyqtSignal(float, float)

    def __init__(self, title, y_label, parent=None):
        super().__init__(parent=parent)

        self.base_title = title

        self.setBackground("#151922")
        self.setTitle(title, color="w", size="12pt")
        self.setLabel("left", y_label)
        self.setLabel("bottom", "Time")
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
            pen=pg.mkPen(
                "#AAAAAA",
                style=Qt.PenStyle.DashLine
            )
        )

        self.h_line = pg.InfiniteLine(
            angle=0,
            movable=False,
            pen=pg.mkPen(
                "#AAAAAA",
                style=Qt.PenStyle.DashLine
            )
        )

        self.addItem(self.v_line, ignoreBounds=True)
        self.addItem(self.h_line, ignoreBounds=True)

        self.proxy = pg.SignalProxy(
            self.scene().sigMouseMoved,
            rateLimit=30,
            slot=self.mouse_moved
        )

    def mouse_moved(self, event):
        pos = event[0]

        if not self.plotItem.vb.sceneBoundingRect().contains(pos):
            return

        point = self.plotItem.vb.mapSceneToView(pos)

        x = point.x()
        y = point.y()

        # Horizontal crosshair remains local to this chart.
        self.h_line.setPos(y)

        timestamp = datetime.fromtimestamp(x, tz=IST)
        time_text = timestamp.strftime("%d-%m-%Y %H:%M:%S")

        self.setTitle(
            f"{self.base_title} | Time: {time_text} | Y: {y:,.2f}",
            color="w",
            size="12pt"
        )

        # Notify ChartManager.
        self.mouseMoved.emit(x, y)

    def leaveEvent(self, event):
        self.setTitle(
            self.base_title,
            color="w",
            size="12pt"
        )

        super().leaveEvent(event)

    def set_vertical_position(self, x):
        self.v_line.setPos(x)


class ChartManager:
    """
    Owns the three OI charts and their interactions.

    Does not perform OI calculations or fetch market data.
    """

    PRICE_STYLES = {
        "c_l1": ("#3987E8", Qt.PenStyle.SolidLine),
        "c_l2": ("#3987E8", Qt.PenStyle.DashLine),
        "p_l1": ("#F39C38", Qt.PenStyle.SolidLine),
        "p_l2": ("#F39C38", Qt.PenStyle.DashLine),
        "spot": ("#FFFFFF", Qt.PenStyle.SolidLine),
    }

    OI_STYLES_MOMENTUM = {
        "ce_oi_l1": ("#3987E8", Qt.PenStyle.SolidLine),
        "ce_oi_l2": ("#3987E8", Qt.PenStyle.DashLine),
        "pe_oi_l1": ("#F39C38", Qt.PenStyle.SolidLine),
        "pe_oi_l2": ("#F39C38", Qt.PenStyle.DashLine),
    }

    OI_STYLES = {
        "ce_oi_l1": ("#3987E8", Qt.PenStyle.SolidLine),
        "ce_oi_l2": ("#3987E8", Qt.PenStyle.DashLine),
        "pe_oi_l1": ("#F39C38", Qt.PenStyle.SolidLine),
        "pe_oi_l2": ("#F39C38", Qt.PenStyle.DashLine),
    }

    PR_OI_STYLES = {
        "ce_pr_l1": ("#3987E8", Qt.PenStyle.SolidLine),
        "ce_pr_l2": ("#3987E8", Qt.PenStyle.DashLine),
        "pe_pr_l1": ("#F39C38", Qt.PenStyle.SolidLine),
        "pe_pr_l2": ("#F39C38", Qt.PenStyle.DashLine),
    }
    PRICE_COLUMNS = [
        "p_l1", "c_l1",
        "p_l2", "c_l2",
        "spot"
    ]

    OI_COLUMNS = [
        "ce_oi_l1", "pe_oi_l1",
        "ce_oi_l2", "pe_oi_l2"
    ]

    PR_OI_COLUMNS = [
        "ce_pr_l1", "pe_pr_l1",
        "ce_pr_l2", "pe_pr_l2"
    ]

    def __init__(self, history_table, parent=None):

        self.widget = QWidget(parent)

        self._create_charts()
        self._create_layout(history_table)
        self._configure_axes()
        self._connect_crosshairs()

    # --------------------------------------------------
    # Chart creation
    # --------------------------------------------------

    def _create_charts(self):

        self.structure_chart = CrosshairPlot(
            "Market Structure",
            "Price Boundaries"
        )

        self.momentum_chart = CrosshairPlot(
            "OI Momentum",
            "OI Change (%)"
        )

        self.oi_chart = CrosshairPlot(
            "Cumulative OI",
            "OI (Contracts)"
        )

    # --------------------------------------------------
    # Dashboard layout
    # --------------------------------------------------

    def _create_layout(self, history_table):

        grid = QGridLayout(self.widget)
        grid.setSpacing(6)

        # (0, 0) Historical DataFrame
        grid.addWidget(history_table, 0, 0)

        # (0, 1) Market Structure
        grid.addWidget(self.structure_chart, 0, 1)

        # (1, 0) OI Momentum
        grid.addWidget(self.momentum_chart, 1, 0)

        # (1, 1) Cumulative OI
        grid.addWidget(self.oi_chart, 1, 1)

        grid.setColumnStretch(0, 1)
        grid.setColumnStretch(1, 1)

        grid.setRowStretch(0, 1)
        grid.setRowStretch(1, 1)

    # --------------------------------------------------
    # Axis configuration
    # --------------------------------------------------

    def _configure_axes(self):

        charts = [
            self.structure_chart,
            self.momentum_chart,
            self.oi_chart
        ]

        for chart in charts:
            chart.setAxisItems({
                "bottom": TimeAxisItem(orientation="bottom")
            })

        # All charts share the same time axis.
        self.oi_chart.setXLink(self.structure_chart)
        self.momentum_chart.setXLink(self.structure_chart)

        # Zero reference line for OI momentum.
        self.momentum_chart.addLine(
            y=0,
            pen=pg.mkPen(
                "#888888",
                style=Qt.PenStyle.DashLine
            )
        )

    # --------------------------------------------------
    # Crosshair synchronization
    # --------------------------------------------------

    def _connect_crosshairs(self):

        charts = [
            self.structure_chart,
            self.momentum_chart,
            self.oi_chart
        ]

        for chart in charts:
            chart.mouseMoved.connect(self.sync_crosshair)

    def sync_crosshair(self, x, y):

        for chart in [
            self.structure_chart,
            self.momentum_chart,
            self.oi_chart
        ]:
            chart.set_vertical_position(x)

    # --------------------------------------------------
    # Chart update entry point
    # --------------------------------------------------

    def update_charts(self, history):

        if history is None or len(history) < 2:
            return

        history = history.copy()

        history["timestamp"] = pd.to_datetime(
            history["timestamp"]
        )

        history = (
            history.sort_values("timestamp")
            .reset_index(drop=True)
        )

        timestamps = history["timestamp"].apply(
            lambda value: value.timestamp()
        ).to_numpy()

        self._plot_market_structure(
            history,
            timestamps
        )

        self._plot_cumulative_oi(
            history,
            timestamps
        )

        self._plot_oi_momentum(
            history,
            timestamps
        )

    # --------------------------------------------------
    # Market structure
    # --------------------------------------------------

    def _plot_market_structure(self, history, timestamps):

        data = history[self.PRICE_COLUMNS].astype(float)

        self.plot_series(
            chart=self.structure_chart,
            timestamps=timestamps,
            data=data,
            styles=self.PRICE_STYLES
        )

    # --------------------------------------------------
    # Cumulative OI
    # --------------------------------------------------

    def _plot_cumulative_oi(self, history, timestamps):

        data = history[self.OI_COLUMNS].astype(float)

        self.plot_series(
            chart=self.oi_chart,
            timestamps=timestamps,
            data=data,
            styles=self.OI_STYLES
        )

    # --------------------------------------------------
    # OI momentum
    # --------------------------------------------------

    def _plot_oi_momentum(self, history, timestamps):

        data = (
            history[self.PR_OI_COLUMNS]
            .astype(float)
        )

        self.plot_series(
            chart=self.momentum_chart,
            timestamps=timestamps,
            data=data,
            styles=self.PR_OI_STYLES
        )

    # --------------------------------------------------
    # Common plotting function
    # --------------------------------------------------

    def plot_series(self, chart, timestamps, data, styles):

        plot_item = chart.getPlotItem()

        # Remove previous data curves and legend entries.
        for item in plot_item.listDataItems():

            if plot_item.legend is not None:
                plot_item.legend.removeItem(item.name())

            plot_item.removeItem(item)

        # Draw updated curves.
        for column in data.columns:

            color, line_style = styles[column]

            chart.plot(
                timestamps,
                data[column].to_numpy(),
                pen=pg.mkPen(
                    color,
                    width=2,
                    style=line_style
                ),
                name=column.upper()
            )
