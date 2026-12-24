from src.config import S3_BUCKET
from src.kafka_monitoring import calculate_kafka_lag
from src.s3_storage import S3Storage, create_s3_client


def main():
    client = create_s3_client()
    try:
        for partition, lag in calculate_kafka_lag(S3Storage(client, S3_BUCKET)).items():
            print(f'partition {partition}: {lag}')
    finally:
        client.close()


if __name__ == '__main__':
    main()
