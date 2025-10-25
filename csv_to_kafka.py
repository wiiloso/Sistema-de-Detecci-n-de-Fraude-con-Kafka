import csv
import json
from kafka import KafkaProducer
from datetime import datetime

# Configurar productor de Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8') if k else None
)

with open('financial_transactions.csv', 'r') as csvfile:
    reader = csv.DictReader(csvfile)
    
    for row in reader:
        transaction = {
            'transaction_id': row['transaction_id'],
            'account_id': row['account_id'],
            'amount': float(row['amount']) if 'amount' in row else 0.0,
            'timestamp': row.get('timestamp', datetime.now().isoformat()),
            'merchant': row.get('merchant', ''),
            'category': row.get('category', ''),
            'location': row.get('location', ''),
            'status': row.get('status', 'pending')
        }
        
        # Publicar en Kafka
        producer.send(
            'trx-fraud-transactions',
            key=transaction['transaction_id'],
            value=transaction
        )
        
        print(f"Publicada transacción: {transaction['transaction_id']}")

producer.flush()
producer.close()
print("Ingesta completada")
