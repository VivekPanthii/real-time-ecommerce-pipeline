import sys, os
from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
# Absolute path to your project root
project_root = "/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing"
sys.path.append(project_root)


# -----------------------------------
# Function Wrappers for Airflow Tasks
# -----------------------------------
def run_click_producer():
    from kafka_stream.producer.click_stream_producer import stream_click_events
    from kafka_stream.data_generator.clickstream import generate_click_event
    click_events = generate_click_event()
    stream_click_events(click_events)

def run_purchase_producer():
    from kafka_stream.producer.purchase_stream_producer import stream_purchase_events
    from kafka_stream.data_generator.purchase_events import generate_purchase_events
    from kafka_stream.data_generator.clickstream import generate_click_event
    click_events = generate_click_event()
    purchase_events = generate_purchase_events(click_events)
    stream_purchase_events(purchase_events)

def run_payment_producer():
    from kafka_stream.producer.payment_stream_producer import stream_payment_events
    from kafka_stream.data_generator.payment_events import generate_payment_events
    from kafka_stream.data_generator.purchase_events import generate_purchase_events
    from kafka_stream.data_generator.clickstream import generate_click_event
    click_events = generate_click_event()
    purchase_events = generate_purchase_events(click_events)
    payment_events = generate_payment_events(purchase_events)
    stream_payment_events(purchase_events,payment_events)

def run_shipment_producer():
    from kafka_stream.producer.shipment_stream_producer import stream_shipment_events
    from kafka_stream.data_generator.shipment_events import generate_shipment_events
    from kafka_stream.data_generator.payment_events import generate_payment_events
    from kafka_stream.data_generator.purchase_events import generate_purchase_events
    from kafka_stream.data_generator.clickstream import generate_click_event
    click_events = generate_click_event()
    purchase_events = generate_purchase_events(click_events)
    payment_events = generate_payment_events(purchase_events)
    shipment_events = generate_shipment_events(payment_events)
    stream_shipment_events(payment_events,shipment_events)




default_args={
    "owner":"data_engineer",
    "start_date": datetime(2025, 11, 6),
    "retries":1
}

with DAG(
    'Real-time_E-Commerce_Pipeline',
    default_args=default_args,
    description='E-commerce Bronze-Silver-Gold Streaming Pipeline',
    schedule=None,
    catchup=False
) as dag:
    
    # click_job=PythonOperator(
    #     task_id='stream_click_event',
    #     python_callable=run_click_producer
    # )
    # purchase_job=PythonOperator(
    #     task_id='stream_purchase_event',
    #     python_callable=run_purchase_producer
    # )
    # payment_job=PythonOperator(
    #     task_id='stream_payment_event',
    #     python_callable=run_payment_producer
    # )
    # shipment_job=PythonOperator(
    #     task_id='stream_shipment_event',
    #     python_callable=run_shipment_producer
    # )
    # click_job=BashOperator(
    #     task_id="Kafka_click_run",
    #     bash_command="python3 -m kafka_stream.producer.click_stream_producer"
    # )
    # purchase_job=BashOperator(
    #     task_id="Kafka_purchase_run",
    #     bash_command="python3 -m kafka_stream.producer.purchase_stream_producer"
    # )
    # payment_job=BashOperator(
    #     task_id="Kafka_payment_run",
    #     bash_command="python3 -m kafka_stream.producer.payment_stream_producer"
    # )
    # shipment_job=BashOperator(
    #     task_id="Kafka_shipment_run",
    #     bash_command="python3 -m kafka_stream.producer.shipment_stream_producer"
    # )



    # stream_run_job=BashOperator(
    #     task_id="Kafka_stream",
    #     bash_command="nohup python3 /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/kafka_stream/producer/run.py"

    # )




    bronze_job=BashOperator(
        task_id="bronze_consumer",
        bash_command="python3 /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/scripts/bronze.py"
    )

    silver_job=BashOperator(
        task_id="silver_layer",
        bash_command="python3 /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/scripts/silver.py"
    )

    gold_job=BashOperator(
        task_id="gold_layer",
        bash_command="python3 /home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/scripts/gold.py"
    )

    visualization_job=BashOperator(
        task_id="Streamlit_visualization",
        bash_command="streamlit run scripts/visualization.py"
    )


# [click_job,purchase_job,payment_job,shipment_job]>> bronze_job>>silver_job>>gold_job>>visualization_job
bronze_job>>silver_job>>gold_job>>visualization_job