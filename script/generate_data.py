#!/usr/bin/env python3

# /// script
# dependencies = [
# 'prefect',
# 'minio',
# 'pandas',
# 'pyarrow',
# 'faker',
# 'streamlit',
# 'plotly',
# 'python-dotenv'
# ]
# ///


import csv 
import random
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

def generate_clients(n_clients: int, output_path: str) ->  list[int]:
    countries = ['France', 'Germany', 'Spain', 'Italy', 'Belgium', 'Netherlands', 'Sweden', 'Norway', 'Denmark', 'Finland']
    clients = []
    client_ids = []
    
    for i in range(1, n_clients + 1):
        date_inscription = fake.date_between(start_date='-3y', end_date='today')
        clients.append({
            'id_client': i,
            'name': fake.name(),
            'email': fake.email(),
            'date_inscription': date_inscription.strftime('%Y-%m-%d'),
            'country': random.choice(countries)
        }
        )
        client_ids.append(i)
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, mode='w', newline='', encoding='utf-8') as csvfile:
        fieldnames = ['id_client', 'name', 'email', 'date_inscription', 'country']
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        for client in clients:
            writer.writerow(client)
    return client_ids

def generate_purchases(client_ids: list[int], avg_purchases_per_client: int, output_path: str, client_file: str) -> None:
    products = [
        {'name': 'Laptop','price': 1200.00},
        {'name': 'Smartphone','price': 800.00},
        {'name': 'Tablet','price': 400.00},
        {'name': 'Headphones','price': 150.00},
        {'name': 'Smartwatch','price': 250.00},
        {'name': 'Camera','price': 600.00},
        {'name': 'Printer','price': 200.00},
        {'name': 'Monitor','price': 300.00},
        {'name': 'Keyboard','price': 100.00},
        {'name': 'Mouse','price': 50.00}
    ]
    purchases = []
    open_client_file = open(client_file, mode='r', newline='', encoding='utf-8')
    client_reader = csv.DictReader(open_client_file)
    
    for _ in range(avg_purchases_per_client * len(client_ids)):
        id_client = random.choice(client_ids)
        product = random.choice(products)
        quantity = random.randint(1, 3)
        amount = round(product['price'] * quantity, 2)
        open_client_file.seek(0)
        next(client_reader) 
        client = next((item for item in client_reader if int(item['id_client']) == id_client), None)
        
        if client is None:
            continue
        
        date_inscription = datetime.strptime(client['date_inscription'], '%Y-%m-%d')
        date_puchase = fake.date_between(start_date=date_inscription, end_date='today')
        
        purchases.append({
            'id_purchase': len(purchases) + 1,
            'id_client': id_client,
            'product': product['name'],
            'date_purchase': date_puchase.strftime('%Y-%m-%d'),
            'quantity': quantity,
            'amount': amount,
        })
    
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, mode='w', newline='', encoding='utf-8') as csvfile:
        fieldnames = ['id_purchase','id_client', 'product', 'amount', 'date_purchase', 'quantity']
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        for purchase in purchases:
            writer.writerow(purchase)

if __name__ == "__main__":
    n_clients = 1000
    output_path = './data/sources/test/clients.csv'
    output_path_purchases = './data/sources/test/purchases.csv'
    
    client_ids = generate_clients(n_clients, output_path)
    avg_purchases_per_client = 5
    
    client_file = './data/sources/test/clients.csv'
    
    generate_purchases(client_ids, avg_purchases_per_client, output_path_purchases, client_file)
    