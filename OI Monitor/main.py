
import os
import sys
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..')) # Adjust '..' based on nesting
sys.path.insert(0, project_root)

import pyqtgraph as pg
import argparse
from PyQt6.QtWidgets import QApplication

from ui.main_window import OI_Monitor


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "-hd", "--historyDate",
        type=str,
        default=None
    )

    args = parser.parse_args()
    historyDate = args.historyDate
    app = QApplication(sys.argv)

    pg.setConfigOptions(
        antialias=True
    )

    window = OI_Monitor(expiryDate=historyDate)
    window.show()

    sys.exit(app.exec())


if __name__ == "__main__":
    main()
