from airflow.exceptions import AirflowException
from googleapiclient.discovery import build
from google.oauth2 import service_account
from admin.connections.aws_connections_credentials import get_secret
from admin.utils.transformations import convert_dates_to_string

import json

# Use this code snippet in your app.
# If you need more information about configurations
# or implementing the sample code, visit the AWS docs:
# https://aws.amazon.com/developer/language/python/

def create_google_service(source='airflow', secret_type='variables', secret_name=''):
    """
    Authenticates the user and sets up the Sheets API service.
    Returns the authenticated service, and an alert if an error occurs.
    """    
    
    try:
        # Gsheets Creds Values
        credentials = json.loads(get_secret(source, secret_type, secret_name))
        
        
        # Create Token
        creds = service_account.Credentials.from_service_account_info(credentials)
        
        return creds

    except Exception as e:
        raise AirflowException('Init failed due to exception: {}'.format(e))
        
def get_spreadsheet(spreadsheet_id, sheet_name, range, creds):
    """
    Get values from a spreadsheet on a specified range
    """
    try:
        # Join sheet_name and range to form range_name
        range_name = f'{sheet_name}!{range}'
        
        # Create the Google Sheets API service
        service = build('sheets', 'v4', credentials=creds)
        result = service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id, range=range_name).execute()
        rows = result.get('values', [])
        
        print(f"{len(rows)} rows retrieved")
        return result
    
    except Exception as e:
        raise AirflowException('Failed to get spreadsheet due to exception: {}'.format(e))
    
def clean_spreadsheet(spreadsheet_id, sheet_name, creds, range=None):
    """
    Clear values inside a given spreadsheet range or the entire sheet if no range is provided
    """
    
    try:
        # Create the Google Sheets API service
        service = build('sheets', 'v4', credentials=creds)
        
        # Determine the range to clear
        range_name = f'{sheet_name}!{range}' if range else sheet_name
        
        # Clear the specified range or the entire sheet
        service.spreadsheets().values().clear(
            spreadsheetId=spreadsheet_id,
            range=range_name,
            body={}
        ).execute()
        
        print(f"{range_name} cleared.")
        
    except Exception as e:
        raise AirflowException('Failed to clean spreadsheet due to exception: {}'.format(e))
    
def post_spreadsheet(spreadsheet_id, sheet_name, dataframe, creds, range=None,  include_columns=True):
    """
    Replace all values inside a given spreadsheet
    """
    
    try:
        
        # Transform dates or objects to Strings
        dataframe = convert_dates_to_string(dataframe)
        # print(dataframe.dtypes)

        # Transform NaN values
        dataframe = dataframe.fillna('')
        
    except Exception as e:
        raise AirflowException('Failed to transform dates to string: {}'.format(e))
    
    try:
        # Create the Google Sheets API service
        service = build('sheets', 'v4', credentials=creds)
        
        # Convert DataFrame to values (list of lists)
        
        if include_columns:
            values = [dataframe.columns.tolist()] + dataframe.values.tolist()
        else:
            values = dataframe.values.tolist()
        
        # If data_range is provided, update the values in that range
        if range is not None:
            range_name = f'{sheet_name}!{range}'
            
            # Update the values in Google Sheets
            body = {
                'values': values
            }
            
            result = service.spreadsheets().values().update(
                spreadsheetId=spreadsheet_id,
                range=range_name,
                valueInputOption='USER_ENTERED',
                body=body
            ).execute()
            
            print(f"{range_name} updated.")
            print(f"{result.get('updatedCells')} cells updated.")
            
        # If range is not provided, clear the entire sheet and update with new values
        else:
            range_name = f'{sheet_name}'
            
            # Clear the entire sheet
            service.spreadsheets().values().clear(
                spreadsheetId=spreadsheet_id,
                range=range_name,
                body={}
            ).execute()
            
            print(f"{range_name} cleared.")
            
            # Update the values in Google Sheets
            body = {
                'values': values
            }
            
            result = service.spreadsheets().values().update(
                spreadsheetId=spreadsheet_id,
                range=range_name,
                valueInputOption='USER_ENTERED',
                body=body
            ).execute()
            
            print(f"{range_name} updated.")
            print(f"{result.get('updatedCells')} cells updated.")
        
        return result
    
    except Exception as e:
        raise AirflowException('Failed to post spreadsheet due to exception: {}'.format(e))

def write_url(creds, urls, start_row, column, spreadsheet_id, sheet_name):
    try:
        # Create the Google Sheets API service
        service = build('sheets', 'v4', credentials=creds)
        end_row = start_row + len(urls) - 1
        
        range_name = f'{sheet_name}!{column}{start_row}:{column}{end_row}'
        # Value to be written
        values = [[url] for url in urls]
        # Update the values in Google Sheets
        body = {
            'values': values
        }
        
        # Update the values in Google Sheets
        request = service.spreadsheets().values().update(
            spreadsheetId=spreadsheet_id,
            range=range_name,
            valueInputOption='RAW',
            body={
                'values': values
            },
            includeValuesInResponse=True,
            responseValueRenderOption='FORMATTED_VALUE',
            responseDateTimeRenderOption='FORMATTED_STRING'
        )
        response = request.execute()

        return response
    
    except Exception as e:
        raise AirflowException('Failed to write URL due to exception: {}'.format(e))

def append_df(creds, dataframe, spreadsheet_id, sheet_name, range):
    """
    Append a DataFrame to a Google Sheets table
    """
    
    try:
        
        # Create the Google Sheets API service
        service = build('sheets', 'v4', credentials=creds)
        range_name = f'{sheet_name}!{range}'
        
        result = service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id, range=range_name).execute()
        rows = result.get('values', [])

        # Determine where the current table ends, to use it as start of new rows
        start_row = len(rows) + 1
        range_name = f'{sheet_name}!A{start_row}'

        # Add new table to the sheet
        values = dataframe.values.tolist()
        body = {
            'values': values
        }
        
        result = service.spreadsheets().values().append(
            spreadsheetId=spreadsheet_id,
            range=range_name,
            valueInputOption='RAW',
            body=body
        ).execute()
        
        print(f"{result.get('updatedCells')} cells updated.")
        
        return result
    
    except Exception as e:
        raise AirflowException('Failed to append dataframe due to exception: {}'.format(e))