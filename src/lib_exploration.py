import numpy as np
import matplotlib.pyplot as plt



def get_correlation_table(df, fields, target=[]): 
    return df[fields] \
        .corr()[target if target else fields] \
        .style.background_gradient(cmap='coolwarm') \
        .format("{:.3f}")


def plot_distribution(df_single_column):
    y_rand = np.random.rand(len(df_single_column))
    plt.figure(figsize=(17, 1))
    plt.scatter(df_single_column, y_rand, alpha=0.1)
    plt.xlabel("Amount")
    plt.show()


