import pandas as pd

def convert_dates_to_string(dataframe):
    """
    Converts the dates in a DataFrame to a string in the format "YYYY-MM-DD", "YYYY-MM-DD HH:MM:SS", or "HH:MM:SS" if only time is present, to facilitate the upload to Snowflake.
    """    
    
    # Get the data types of each column
    dtypes = dataframe.dtypes
    
    # Loop through each column
    for column in dataframe.columns:
        try:
            # Check if the column contains dates
            if dtypes[column] == 'datetime64[ns]':
                # Check if the column contains date information
                if (dataframe[column].dt.date != pd.Timestamp('1970-01-01')).any():
                    # Check if the column contains time information
                    if (dataframe[column].dt.hour != 0).any() or (dataframe[column].dt.minute != 0).any() or (dataframe[column].dt.second != 0).any():
                        # Convert the dates to a string in the format "YYYY-MM-DD HH:MM:SS"
                        dataframe[column] = dataframe[column].dt.strftime('%Y-%m-%d %H:%M:%S')
                    else:
                        # Convert the dates to a string in the format "YYYY-MM-DD"
                        dataframe[column] = dataframe[column].dt.strftime('%Y-%m-%d')
                else:
                    # Convert the times to a string in the format "HH:MM:SS"
                    dataframe[column] = dataframe[column].dt.strftime('%H:%M:%S')
                
            elif dtypes[column] == 'object':
                # Skip boolean columns (they appear as object type but contain bool values)
                unique_types = set(type(x).__name__ for x in dataframe[column].dropna().unique())
                if 'bool' in unique_types:
                    print(f"Skipping boolean column: {column}")
                    continue
                
                # Try to convert the column to a datetime object and then format it as a string
                try:
                    # Test with a small sample first to avoid processing large columns unnecessarily
                    sample = dataframe[column].dropna().head(5)
                    if len(sample) == 0:
                        continue  # Skip empty columns
                    
                    # Try to convert sample first
                    pd.to_datetime(sample, errors='raise')
                    
                    # If sample conversion succeeds, convert the whole column
                    datetime_series = pd.to_datetime(dataframe[column])
                    if (datetime_series.dt.date != pd.Timestamp('1970-01-01')).any():
                        if (datetime_series.dt.hour != 0).any() or (datetime_series.dt.minute != 0).any() or (datetime_series.dt.second != 0).any():
                            dataframe[column] = datetime_series.dt.strftime('%Y-%m-%d %H:%M:%S')
                        else:
                            dataframe[column] = datetime_series.dt.strftime('%Y-%m-%d')
                    else:
                        dataframe[column] = datetime_series.dt.strftime('%H:%M:%S')
                        
                except (ValueError, TypeError):
                    # Not a datetime column, skip it
                    print(f"Column {column} is not a datetime column, skipping")
                    continue
                    
        except Exception as e:
            print(f"❌ ERROR in column '{column}': {e}")
            print(f"Column type: {dtypes[column]}")
            print(f"Column values: {dataframe[column].unique()}")
            raise Exception(f"Column '{column}' failed: {e}")

    dataframe = dataframe.where(pd.notnull(dataframe), None)
    
    return dataframe