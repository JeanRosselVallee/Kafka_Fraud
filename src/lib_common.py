import pandas
import time
import logging
import colorlog
import json
import os
import sys
from dataclasses import dataclass, fields, field, asdict
from kafka.admin import KafkaAdminClient
from kafka.consumer.fetcher import ConsumerRecord


# Configuration
path_servers_list = "./config/broker_servers.txt"
path_log_dir = "./log/"

app_log_level = logging.INFO  # DEBUG shows more messages than INFO


@dataclass
class Transaction:
    """Single bank transaction record & mirrors Kafka message fields."""
    step: int
    type: str
    amount: float
    nameOrig: str
    oldbalanceOrg: float
    newbalanceOrig: float
    nameDest: str
    oldbalanceDest: float
    newbalanceDest: float
    isFraud: int
    predIsFraud: int = 0


@dataclass
class Counters:
    """Per-cycle counters; zero-initialized.
    Derived fields (non_fraud_amount, fraud_ratio_pct) are computed later."""

    cycle_ref: int = field(default=0, init=False)
    tx_count: int = field(default=0, init=True)
    fraud_count: int = field(default=0, init=True)
    total_amount: float = field(default=0.0, init=True)
    fraud_amount: float = field(default=0.0, init=True)
    non_fraud_amount: float = field(default=float('nan'), init=False)
    fraud_ratio_pct: float = field(default=float('nan'), init=False)
    nb_cycles: int = field(default=1, init=False)
    time_elapsed: float = field(default=0.0, init=False)
    FP: int = field(default=0, init=False)
    TN: int = field(default=0, init=False)
    FN: int = field(default=0, init=False)
    TP: int = field(default=0, init=False)
    FP_pct: float = field(default=0.0, init=False)
    FN_pct: float = field(default=0.0, init=False)
    FN_amount: float = field(default=0.0, init=False)


@dataclass
class Cycle:
    """Handles per-cycle counters & historizes cycle & window aggregates."""

    idx: int = field(default=0, init=False)
    logger: object = field(init=True)  # init: required arg at instantiation
    duration: int = field(default=1, init=True)
    start: float = field(default=0.0, init=False)
    df_history: pandas.DataFrame = field(init=False)
    df_transactions: pandas.DataFrame = field(default_factory=pandas.DataFrame,
                                              init=False)

    # "default_factory" calls Class' constructor
    counters: Counters = field(default_factory=Counters, init=False)
    counter_fieldnames: list[str] = field(
        default_factory=lambda: [f.name for f in fields(Counters)], init=False)

    def __post_init__(self) -> None:
        """Initializes empty cycle-history DF
        & set pandas float display format."""

        self.df_history = pandas.DataFrame(columns=self.counter_fieldnames)
        pandas.set_option("display.float_format", "{:,.2f}".format)

        self.reset_counters()

    def reset_counters(self) -> None:
        """Zeroes all counters & reset the cycle start time."""

        self.counters = Counters()
        self.df_transactions = pandas.DataFrame()
        self.start = time.time()

    def update_counters(self) -> None:
        """Adds counts and amounts of all transaction in current cycle."""
        df_tx = self.df_transactions
        self.counters.tx_count = len(df_tx)
        self.counters.total_amount = df_tx["amount"].sum()

        df_is_fraud = (df_tx["isFraud"] == 1)
        df_pred_is_fraud = (df_tx["predIsFraud"] == 1)
        self.counters.fraud_count = df_is_fraud.sum()
        self.counters.fraud_amount = df_tx[df_is_fraud]["amount"].sum()

        self.counters.FP = ((~ df_is_fraud) & df_pred_is_fraud).sum()
        self.counters.TN = ((~ df_is_fraud) & (~ df_pred_is_fraud)).sum()
        self.counters.FN = (df_is_fraud & (~ df_pred_is_fraud)).sum()
        self.counters.TP = (df_is_fraud & df_pred_is_fraud).sum()

        # Missed Fraud FN percentage = FN / P * 100 
        P = df_is_fraud.sum()
        self.counters.FN_pct = self.counters.FN / P * 100 if P > 0 else 0.0

        # False Alerts FP percentage = FP / N * 100
        N = (~ df_is_fraud).sum()
        self.counters.FP_pct = self.counters.FP / N * 100 if N > 0 else 0.0

        # Missed Fraud FN amount
        self.counters.FN_amount = \
            df_tx[df_is_fraud & (~ df_pred_is_fraud)]["amount"].sum()

    def historize_cycle(self) -> None:
        """Appends current cycle's counters as a new row;
        truncates history to window_duration."""

        # Increment cycle index and set cycle referencewindow_duration
        self.idx += 1

        # Append current cycle's counters to DF history of cycles
        cycle_counters_dict = asdict(self.counters)
        self.df_history.loc[self.idx, self.counter_fieldnames] = \
            [cycle_counters_dict[col] for col in self.counter_fieldnames]

        # Set "cycle_ref" = current cycle's index
        self.df_history.loc[self.idx, "cycle_ref"] = self.idx

        # Truncate DF history to window duration
        self.df_history = self.df_history[-1:]

        # Log cycles' stats of current window for Debugging
        # self.logger.debug(f"cycle.df_history:\n{self.df_history}")

    def check_1st_record(self, record: ConsumerRecord) -> None:
        """Debug-log the first consumed record's fields."""

        dict_record = record._asdict()
        str_record = "\n".join(f"{k:>40}: {v}" for k, v in dict_record.items())
        self.logger.debug("Transaction is found in record's field 'Value':\n" +
                          str_record)


@dataclass
class RollingWindow:
    """Holds rolling history of window aggregates &
    requested window duration (in seconds)."""

    duration: int = field(default=30, init=True)
    df_history: pandas.DataFrame = field(init=False)
    csv_file_path: str = field(default="consumer_results.csv", init=False)

    def get_and_historize_window(self, cycle: Cycle) -> None:
        """Aggregates current cycle history into a window totals row;
        appends it to window's history."""

        # Get totals of cycles in current window
        df_current_window = cycle.df_history.fillna(0).sum().to_frame().T

        # Set window's reference = last cycle's reference
        df_current_window.loc[0, "cycle_ref"] = cycle.idx

        # Append derived fields to DF current window
        total_amount = df_current_window["total_amount"].values[0]
        fraud_amount = df_current_window["fraud_amount"].values[0]
        # 1. Non-fraud amount
        df_current_window.loc[0, "non_fraud_amount"] = \
            total_amount - fraud_amount
        # 2. Fraud ratio
        if total_amount != 0:
            df_current_window.loc[0, "fraud_ratio_pct"] = \
                fraud_amount / total_amount * 100

        # Append current window to DF history
        self.df_history = pandas.concat([self.df_history,
                                         df_current_window])

    def append_to_csv(self, df_row: pandas.DataFrame) -> None:
        header_required = not os.path.exists(self.csv_file_path)
        df_row.to_csv(self.csv_file_path,
                      mode="a",
                      header=header_required,
                      index=False,
                      float_format="%.2f")

    def log_window(self, cycle: Cycle) -> None:
        "Logs cycle detail and window totals;"
        "DEBUG shows detail, INFO shows totals only."

        # Detail of window's cycles
        str_detail = f"{cycle.df_history.fillna('').to_string(index=False)}"
        # Totals of window's cycles
        df_current_window = self.df_history.iloc[-1:]

        # Copy dtypes from Counters fields
        df_current_window = df_current_window.astype(
             {f.name: f.type for f in fields(Counters)})
        str_totals = f"{df_current_window.to_string(index=False)}"

        if cycle.logger.isEnabledFor(logging.DEBUG):
            cycle.logger.debug(
                f"\n{'=' * 49} Rolling Window #{cycle.idx:>5} {'=' * 41}" +
                f"\n{str_detail}" +
                f"\n{'_' * 65} Totals {'_' * 42}" +
                f"\n{str_totals}"
            )
        else:
            cycle.logger.info(
                f"\n{str_totals}"
            )

        # Append window's totals to CSV file
        self.append_to_csv(df_current_window)

    def log_windows_summary(self, logger: logging.Logger) -> None:
        """Log full window history & global totals across all windows."""

        # 1. Log-print DF history of windows
        str_windows = f"{self.df_history.to_string(index=False)}"
        logger.info(f"\n{'=' * 46} Summary of Rolling Windows {'=' * 41}" +
                    f"\n{str_windows}")

        # 2. Log-print Totals out of all windows
        df_totals = self.df_history.sum().to_frame().T
        # Remove unused "cycle_ref" kept only for alignment with previous table
        df_totals.loc[df_totals.index[-1], "cycle_ref"] = None
        # Get global fraud ratio
        if df_totals["total_amount"].values[0] != 0:
            df_totals["fraud_ratio_pct"] = \
                df_totals["fraud_amount"] / df_totals["total_amount"] * 100

        # Get global Prediction Errors ratios: FP/N and FN/P
        P = df_totals["FN"].values[0] + df_totals["TP"].values[0]
        df_totals["FN_pct"] = df_totals["FN"] / P * 100 if P != 0 else 0.0
        N = df_totals["FP"].values[0] + df_totals["TN"].values[0]
        df_totals["FP_pct"] = df_totals["FP"] / N * 100 if N != 0 else 0.0

        str_totals = f"{df_totals.to_string(index=False)}"
        logger.info(f"\n{'=' * 46} Totals of Rolling Windows {'=' * 41}" +
                    f"\n{str_totals}")


def get_servers_list() -> list:
    """Read the Kafka broker list file, skipping blank lines."""

    with open(path_servers_list) as f:
        # Remove newline chars from  non-empty lines
        servers = [line.strip() for line in f if line.strip()]
        return servers


def get_nb_partitions(client: KafkaAdminClient, topic_name: str) -> int:
    """Return the current number of partitions for topic_name."""

    topic_metadata = client.describe_topics([topic_name])[0]
    current_nb = len(topic_metadata["partitions"])
    return current_nb


def convert_dict_to_bytes(dict_record: dict) -> bytes:
    """Producer value_serializer: dict -> JSON string -> UTF-8 bytes."""

    str_record = json.dumps(dict_record)
    bytes_record = str_record.encode()
    return bytes_record


def setup_logging(logfile_name: str) -> logging.Logger:
    """Configures logging:
    - root logger for other modules: colored output with gray background
    - fraud_detection logger: colored output with no background
    Returns the app logger.
    """

    custom_colors = {
        "DEBUG": "cyan",
        "INFO": "green",
        "WARNING": "yellow",
        "ERROR": "red"
    }

    plain_format = "%(asctime)s %(levelname)s %(message)s"
    global_format = "%(log_color)s%(asctime)s %(message)s"

    # Other Apps" logs with a gray background
    gray_bg = "bg_light_black"
    other_apps_colors = {k: f"{v},{gray_bg}" for k, v in custom_colors.items()}

    # 1. Root logger for other modules
    # Colored handler with gray background
    other_apps_handler = logging.StreamHandler()
    # Case run on a TTY: colored format
    is_on_tty = sys.stderr.isatty()
    if is_on_tty:
        other_apps_handler.setFormatter(
            colorlog.ColoredFormatter(
                global_format,
                log_colors=other_apps_colors
            )
        )
    # Case run in Cloud: plain format
    else:
        other_apps_handler.setFormatter(
            logging.Formatter(plain_format)
        )

    logging.getLogger().addHandler(other_apps_handler)
    logging.getLogger().setLevel(logging.INFO)

    # 2. App logger
    custom_logger = logging.getLogger("fraud_detection")
    custom_logger.setLevel(app_log_level)
    custom_logger.propagate = False  # Prevent duplicate output to root logger

    # 2.1 Console colored handler
    # Case run on a TTY: colored format
    if is_on_tty:
        custom_handler = colorlog.StreamHandler()
        custom_handler.setFormatter(
            colorlog.ColoredFormatter(
                global_format,
                log_colors=custom_colors
            )
        )
    # Case run in Cloud: plain format
    else:
        custom_handler = logging.StreamHandler()
        custom_handler.setFormatter(
            logging.Formatter(plain_format)
        )
    custom_logger.addHandler(custom_handler)

    # 2.2 File non-colored handler
    os.makedirs(path_log_dir, exist_ok=True)
    logfile_path = os.path.join(path_log_dir, logfile_name)
    file_handler = logging.FileHandler(logfile_path, mode="a")
    file_handler.setFormatter(logging.Formatter(plain_format))
    file_handler.setLevel(logging.DEBUG)
    custom_logger.addHandler(file_handler)
    print(f"Cf. {logfile_path} for logs")

    return custom_logger


# Multi model consumer


def get_band_info(bands, edges, i):
    print(f"\nBand N° {i}: [{edges[i]:>10,.0f}, {edges[i+1]:>10,.0f}>:" + \
          f" {len(bands[i]):>10,} records")


def split_df_X_in_bands(df_X, bands_edges, verbose=False):
    bands_X = []
    for a, b in zip(bands_edges[:-1], bands_edges[1:]):
        mask = df_X["amount"].between(a, b, inclusive='left')
        df_band_X_i = df_X[mask]
        bands_X.append(df_band_X_i)
        if verbose:
            get_band_info(bands_X, bands_edges, len(bands_X)-1)
    return bands_X


def predict_by_band(bands_X, model_pipelines):
    bands_pred = []
    for df_band_X_i, model_pipeline_i in zip(bands_X, model_pipelines):
        nb_records = len(df_band_X_i)
        if nb_records > 0:
            np_y_pred_i = model_pipeline_i.predict(df_band_X_i)
            ser_y_pred_i = pandas.Series(np_y_pred_i, index=df_band_X_i.index)
            bands_pred.append(ser_y_pred_i)
    return bands_pred


def align_by_X_label(df_X, bands_pred):
    ser_y_pred_aligned = pandas.concat(bands_pred).loc[df_X.index]
    return ser_y_pred_aligned