import boto3
from botocore.exceptions import ClientError
from airflow.models import Variable

def get_secret(source='airflow', secret_type='variables', secret_name='', output_dict=False):
    
    """
    This function will allow us to retrieve the variables of our choice from Airflow Variables or AWS Secrets Manager.

    Parameters:
        - source: It can be either 'airflow' or 'aws'. Default is 'airflow', and it will retrieve the variable from the Airflow
                    Variables or the Secrets Manager from AWS.
        - secret_type: It can be either 'variables' or 'connections'. Default is 'variables'. It only changes if we consumes a
                        connection from the Secrets Manager.
        - secret_name: The name of the variable or connection that we want to retrieve.
        - output_dict: If True, it will return the variable as a dictionary. Default is False.
    
    """
    if source == 'aws':
        
        region_name = "eu-west-1"
        
        secret_name = f"airflow/airflow-tribe-latam/{secret_type}/{secret_name}"

        # Create a Secrets Manager client
        session = boto3.session.Session()
        client = session.client(
            service_name = 'secretsmanager',
            region_name = region_name
        )

        try:
            get_secret_value_response = client.get_secret_value(
                SecretId = secret_name
            )
        except ClientError as e:
            # For a list of exceptions thrown, see
            # https://docs.aws.amazon.com/secretsmanager/latest/apireference/API_GetSecretValue.html
            raise e

        # Decrypts secret using the associated KMS key.
        secret = get_secret_value_response['SecretString']
        
    else: 
        # Assumes we are working with Airflow Variables
        
        if output_dict:
            secret = Variable.get(secret_name, deserialize_json=output_dict)
            
        else:
            secret = Variable.get(secret_name)

    return secret