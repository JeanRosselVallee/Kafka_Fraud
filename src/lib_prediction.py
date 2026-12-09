import pandas as pandas
from sklearn.model_selection import train_test_split, \
    StratifiedKFold, GridSearchCV
from matplotlib import pyplot as plt
import seaborn as sns
import numpy as np
import time



def get_partitions(df_X, df_y, train_ratio):
    df_X_train, df_X_test, df_y_train, df_y_test = train_test_split( \
        df_X, df_y,
        train_size=train_ratio,
        stratify=df_y,
        random_state=0
    )
    return df_X_train, df_X_test, df_y_train, df_y_test


def get_grid_fit(model_pipeline, param_grid, metric, df_X, df_y):

    start = time.time()

    # Define Grid Search
    grid_search = GridSearchCV(
        estimator=model_pipeline,
        param_grid=param_grid,
        scoring=metric,
        cv=StratifiedKFold(n_splits=5, shuffle=True, random_state=0),
        error_score="raise",
        verbose=2
    )

    # Run Grid Search
    grid_fit = grid_search.fit(df_X, df_y.squeeze())

    end = time.time()
    duration = int(end - start)

    return grid_fit, duration


def get_df_results(grid_fit):

    # Get Grid Search results as a DF
    dict_cv_results = grid_fit.cv_results_
    df_results = pandas.DataFrame(dict_cv_results)

    # Transform 3-hyperparameters single column into 3 columns
    df_hyper = pandas.json_normalize(df_results['params'])
    df_hyper.columns = df_hyper.columns.str.replace("model__", "")

    # Get mean_test_score column
    df_scores = df_results[['mean_test_score']]

    # Concatenate all columns
    df_results = pandas.concat([df_hyper, df_scores], axis=1) \
                       .sort_values('mean_test_score', ascending=False)
                  

    # Show Top Results
    print(f"Top Results: \n{df_results.head()}")

    return df_results


def plot_confusion_matrix(np_matrix):
    class_names = ["Non-Fraud", "Fraud"]
    labels = np.array([[f"TN={np_matrix[0,0]}", f"FP={np_matrix[0,1]}"],
                       [f"FN={np_matrix[1,0]}", f"TP={np_matrix[1,1]}"]])
    plt.figure(figsize=(7,2))
    sns.heatmap(np_matrix, fmt='', cmap='YlGn',
                annot=labels,
                xticklabels=class_names, yticklabels=class_names)
    plt.title('Confusion Matrix')
    plt.xlabel('Predicted')
    plt.ylabel('Observed')
    plt.show()


def get_F_ratios(np_matrix):
    N = np_matrix[0,:].sum()
    P = np_matrix[1,:].sum()
    FP = np_matrix[0,1]
    FN = np_matrix[1,0]
    print(f"missed frauds: FN = {100 * FN / P:.0f}% of P")
    print(f" false alerts: FP = {100 * FP / N:.0f}% of N")