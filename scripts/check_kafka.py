from src.config import S3_BUCKET
from src.s3_storage import create_s3_client, S3Storage
from src.kafka_monitoring import calculate_kafka_lag


def main():
    client = create_s3_client()
    try:
        for partition, lag in calculate_kafka_lag(S3Storage(client, S3_BUCKET)).items():
            print(f'partition {partition}: {lag}')
    finally:
        client.close()


if __name__ == '__main__':
    main()
