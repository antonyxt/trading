
from PyQt6.QtCore import QObject, pyqtSignal, pyqtSlot


class OptionChainWorker(QObject):

    finished = pyqtSignal(object)
    error = pyqtSignal(str)

    def __init__(self, nse_client, storage, symbol, expiry_date):
        super().__init__()

        self.nse_client = nse_client
        self.storage = storage
        self.symbol = symbol
        self.expiry_date = expiry_date

    @pyqtSlot()
    def fetch(self):

        try:
            df = self.nse_client.fetch_option_chain(
                self.symbol,
                self.expiry_date
            )

            self.storage.save_option_chain(
                df,
                self.symbol
            )

            self.finished.emit(df)

        except Exception as e:
            self.error.emit(str(e))
