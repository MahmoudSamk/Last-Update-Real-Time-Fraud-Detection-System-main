# سأجهز نسخة zip جاهزة فيها الثلاثة ملفات:
# Dockerfile.spark + docker-compose.yml + spark_read_kafka_stream_snowflake.py

import zipfile
import os

# تحديد أسماء الملفات
files_to_zip = [
    'Dockerfile.spark',
    'docker-compose.yml',
    'spark_read_kafka_stream_snowflake.py'
]

# اسم ملف ال zip الناتج
zip_filename = '/mnt/data/fraud_streaming_snowflake_docker.zip'

with zipfile.ZipFile(zip_filename, 'w') as zipf:
    for file in files_to_zip:
        if os.path.exists(file):
            zipf.write(file, arcname=os.path.basename(file))
        else:
            print(f'Warning: {file} not found, skipped.')

zip_filename
