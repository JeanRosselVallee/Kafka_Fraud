# Syntax: python src/consumer.py

# Goals:
# 1. Predict fraud in a Kafka flow of bank transactions' data
# 2. Display flow's stats.
# 2.1. aggregation per cycle (1 second):
#   - counts of all transactions & frauds
#   - amounts of all transactions, fraud
# 2.2. aggregation per rolling window (30 cycles)
#   - same as above, plus,
#   - amounts of non_frauds
#   - ratio of amounts of frauds vs. total
# 2.3. A summary with totals of all windows is shown after user interruption.

import time
import os
import lib_common as cmn
import pandas
from kafka import KafkaConsumer
from kafka.serializer import JsonSerializer
from kafka.consumer.fetcher import ConsumerRecord
from logging import Logger
import joblib
import signal
from sklearn.pipeline import Pipeline
from pathlib import Path
import numpy as np


# Configuration
cycle_duration = 1  # Cycle length in seconds (requirement: 1s)
window_duration = 30  # Rolling window length in seconds (requirement: 30s)
topic_name = "transactions"
group_id = "CG_fraud_detection"
process_records_from = "latest"  # latest or earliest
file_prefix = "consumer"
output_dir = "./data/"
current_path = os.getcwd()


def create_consumer(topic_name: str, process_records_from: str,
                    group_id: int) -> KafkaConsumer:
    """Create a KafkaConsumer subscribed to topic_name; exit on failure."""

    # Get Kafka Brokers' list
    SERVERS = cmn.get_servers_list()

    try:
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=SERVERS,
            value_deserializer=JsonSerializer(),
            auto_offset_reset=process_records_from,
            group_id=group_id
        )
        print('INFO: Consumer created')
        return consumer

    except Exception as e:
        print(f"ERROR: Consumer creation failed:\n{e}")
        exit(1)


def init_logger() -> Logger:
    """Initialize Logger: 1 logfile per consumer; return logger"""
    consumer_pid = os.getpid()
    logfile_name = f"{file_prefix}_{consumer_pid}.log"
    logger = cmn.setup_logging(logfile_name)
    return logger


def init_cycle_and_window(
        cycle_duration: int, consumer_record_i: ConsumerRecord,
        process_records_from: str, window: cmn.RollingWindow,
        logger: Logger
        ) -> cmn.Cycle:
    """Initialize Cycle, Window, logger; return cycle & logger."""

    process_pid = os.getpid()

    # Initialize Output: 1 CSV file per consumer
    window.csv_file_path = \
        f"{output_dir}{file_prefix}_results_{process_pid}.csv"

    # Initialize Cycle
    cycle = cmn.Cycle(logger, cycle_duration)
    cycle.start = time.time()
    logger.info(f"Counters from a Kafka flow on topic '{topic_name}' in " +
                f"rolling windows of {window_duration} cycles that process " +
                f"records from the {process_records_from} one on.")

    # Initialize Window: window's df_history mirrors empty cycle's df_history
    window.df_history = cycle.df_history.copy()

    # Initialize Testing: check 1st record's format & contents
    if "test" in topic_name:
        cycle.check_1st_record(consumer_record_i)

    return cycle


def _sigterm_to_interrupt(signum, frame):
    raise KeyboardInterrupt


def apply_model(df_X: pandas.DataFrame,
                bands_edges: list[int],
                model_pipelines: list[Pipeline]) -> np.ndarray:
    """Apply Fraud Prediction model to cycle's transactions"""
    bands_X = cmn.split_df_X_in_bands(df_X, bands_edges)
    bands_pred = cmn.predict_by_band(bands_X, model_pipelines)
    np_y_pred = cmn.align_by_X_label(df_X, bands_pred)
    return np_y_pred


def process_records_in_cycles(consumer: KafkaConsumer, cycle_duration: int,
                              process_records_from: str,
                              window: cmn.RollingWindow,
                              model_pipelines: list[Pipeline],
                              bands_edges: list[float],
                              features: list[str]
                              ) -> pandas:
    """
    - Process records, updating cycle & window counters;
    - log summary and return window history:
      - on KeyboardInterrupt
      - on SIGTERM (when worker-pool instance is removed).
        - gcloud run worker-pools update ... --instances=0 --region=...
    """

    # Flag on existence of cycle & window instances
    cycle_and_window_created = False

    # Initialize Logger
    logger = init_logger()

    # Set service shutdown via SIGTERM at worker pool in GCloud
    signal.signal(signal.SIGTERM, _sigterm_to_interrupt)

    try:
        # Get stats of each window except the last one
        for consumer_record_i in consumer:

            # Creates cycle, window & logger when record reception starts
            if not cycle_and_window_created:
                cycle = init_cycle_and_window(
                    cycle_duration, consumer_record_i,
                    process_records_from, window, logger)
                cycle_and_window_created = True

            # Extract transaction from Record's field 'Value'
            transaction_i = cmn.Transaction(**consumer_record_i.value)

            # Append transaction to cycle.df_transactions
            df_transaction_i = convert_tx_to_df(transaction_i, features)
            if cycle.df_transactions.empty:
                cycle.df_transactions = df_transaction_i.copy()
            else:
                cycle.df_transactions = pandas.concat([cycle.df_transactions,
                                                       df_transaction_i],
                                                      ignore_index=True)

            # Cycle ends when its expected duration is exceeded
            current_time = time.time()
            cycle.counters.time_elapsed = current_time - cycle.start
            cycle_ended = (cycle.counters.time_elapsed > cycle.duration)
            if cycle_ended:

                # Apply Fraud Prediction multi-model
                cycle.df_transactions["predIsFraud"] = apply_model(
                    cycle.df_transactions[features],
                    bands_edges,
                    model_pipelines)

                cycle.update_counters()

                aggregate_window_cycles(cycle, window)

                # Reset cycle counters
                cycle.reset_counters()

    except KeyboardInterrupt:
        # Get stats of last-window & log windows' summary on user interruption
        logger.debug("User Interruption")

        if not cycle_and_window_created:
            exit(1)

        # Flush last (partial) cycle into window

        # Apply Fraud Prediction multi-model
        cycle.df_transactions["predIsFraud"] = apply_model(
            cycle.df_transactions[features],
            bands_edges,
            model_pipelines)

        cycle.update_counters()
    
        aggregate_window_cycles(cycle, window)

        # Print a summary of all windows
        window.log_windows_summary(cycle.logger)

        # Return window totals table for pytest
        return window.df_history


def aggregate_window_cycles(cycle: cmn.Cycle, window: cmn.RollingWindow) \
                           -> None:
    """Historize & print cycles & totals of current window"""

    # Historize current cycle counters
    cycle.historize_cycle()

    # Get current window counters & historize it
    window.get_and_historize_window(cycle)

    # Log-print window counters
    window.log_window(cycle)


def convert_tx_to_df(t: cmn.Transaction, features: list[str]
                     ) -> pandas.DataFrame:
    """Convert Transaction to DataFrame for prediction model"""

    # Convert Transaction to DataFrame
    df_tx = pandas.DataFrame([{
        "cash_out":        int(t.type == "CASH_OUT"),
        "transfer":        int(t.type == "TRANSFER"),
        "amount":          t.amount,
        "newbalanceOrig":  t.newbalanceOrig,
        "oldbalanceDest":  t.oldbalanceDest,
        "nameDest_C":      int(t.nameDest.startswith("C")),
        "nameDest_7":      int(len(t.nameDest) >= 7),
        "nameOrig_7":      int(len(t.nameOrig) >= 7)
    }], columns=features)

    df_tx["isFraud"] = t.isFraud

    return df_tx

# ___________________________ Main Process ___________________________


def main() -> pandas:
    """Create consumer, process records in cycles, close consumer,
    return window history."""

    window = cmn.RollingWindow(duration=window_duration)

    # 1. Prepare Prediction Models
    
    # Get model file names
    files_mask = "fraud_model_*.joblib"
    filenames = [file.name for file in Path(output_dir).glob(files_mask)]
    sorted_filenames = sorted(filenames)
    no_files_found = (len(sorted_filenames) == 0)
    if no_files_found:
        print(f"ERROR: No model files found: {output_dir}{files_mask}")
        exit(1)

    # Load model pipelines
    model_pipelines = []
    for filename in sorted_filenames:
        model_pipeline_i = joblib.load(f"{output_dir}{filename}")
        model_pipelines.append(model_pipeline_i)

    # Set data bands edges
    bands_edges_in_millions = [0, 0.2, 0.5, 1.5, 3, 10, np.inf]
    bands_edges = [edge * 1000000 for edge in bands_edges_in_millions]

    # Get features
    model_pipeline_0 = model_pipelines[0]
    scaler = model_pipeline_0[:-1]
    features = scaler.get_feature_names_out()

    # 2. Create Consumer
    consumer = create_consumer(topic_name, process_records_from, group_id)

    # 3. Process records received from Broker
    df_totals = process_records_in_cycles(consumer,
                                          cycle_duration,
                                          process_records_from,
                                          window,
                                          model_pipelines,
                                          bands_edges,
                                          features)

    # 4. Stop all activity linked to the consumer
    consumer.close()

    # 5. Return the totals table for pytest
    return df_totals


# Execute main() only if the script is called directly
# not on import, where __name__ = module's name
script_is_called_directly = (__name__ == "__main__")
if script_is_called_directly:
    main()
