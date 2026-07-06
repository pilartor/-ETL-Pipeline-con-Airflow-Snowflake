"""
*************************************************************
Date = '02/07/2026'                                         
Description = Extracting Data from Multiple Football League 
*************************************************************
"""


import json
from datetime import datetime, timedelta
import os
import logging
import airflow
from airflow.models import Variable
from airflow import models
from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.snowflake.operators.snowflake import SQLExecuteQueryOperator  
import snowflake.connector as sf
import pandas as pd
import time
import random
import os
from utils import get_data,data_processing
from datetime import datetime




default_arguments = {
    'owner': 'Pili2025',
    # 'email': 'torres.pilar2021@gmail.com',  # ✅ comentar o sacar
    # 'email_on_failure': False,               # ✅ agregar esto
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}


with DAG('FOOTBAL_LEAGUES',
         default_args=default_arguments,
         description='Extracting Data Footbal League' ,
         start_date = datetime(2026, 7, 5),
         schedule = None,
         tags=['tabla_espn'],
         catchup=False) as dag :


         params_info = Variable.get("feature_info", deserialize_json=True)


         def extract_info(**kwargs):
            df = pd.read_csv('/usr/local/airflow/df_ligas.csv')        
            df_team = pd.read_csv('/usr/local/airflow/team_table.csv')  


            df_data = data_processing(df)

            df_final = pd.merge(df_data,df_team,how='inner',on='EQUIPO')
            df_final = df_final[['ID_TEAM','EQUIPO', 'J', 'G', 'E', 'P', 'GF', 'GC', 'DIF', 'PTS', 'LIGA',
                'CREATED_AT']]

            df_final.to_csv('./premier_positions.csv',index=False)


         extract_data = PythonOperator(task_id='EXTRACT_FOTBALL_DATA',
                                    python_callable=extract_info)

         upload_stage = SQLExecuteQueryOperator(

                    task_id='upload_data_stage',
                    sql='./queries/upload_stage.sql',
                    conn_id='demo_snowflake',
                    params=params_info 
                    )
         ingest_table = SQLExecuteQueryOperator(

                    task_id='ingest_table',
                    sql='./queries/upload_table.sql',
                    conn_id='demo_snowflake',
                    params=params_info
                    )

         extract_data >>  upload_stage >> ingest_table