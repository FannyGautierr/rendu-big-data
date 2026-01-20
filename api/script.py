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
# 'python-dotenv',
# 'pyspark',
# 'flask',
# 'pymongo',
# ]
# ///


from flask import Flask, jsonify, request
from pymongo import MongoClient
from config import configure_prefect, get_minio_client
import os

app = Flask(__name__)

MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017/')
client = MongoClient(MONGO_URI)
db = client['analytics'] 

@app.route('/health', methods=['GET'])
def health_check():
    try:
        client.admin.command('ping')
        return jsonify({'status': 'healthy', 'mongodb': 'connected'}), 200
    except Exception as e:
        return jsonify({'status': 'unhealthy', 'error': str(e)}), 500

@app.route('/collections', methods=['GET'])
def list_collections():
    try:
        collections = db.list_collection_names()
        return jsonify({'collections': collections}), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/data/<collection>', methods=['GET'])
def get_data(collection):
    try:
        limit = int(request.args.get('limit', 10))
        data = list(db[collection].find().limit(limit))
        for item in data:
            item['_id'] = str(item['_id'])
        return jsonify({'data': data, 'count': len(data)}), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/total_ca', methods=['GET'])
def get_total_ca():
    try:
        data = list(db['total_ca'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/ca_per_year', methods=['GET'])
def get_ca_per_year():
    try:
        data = list(db['ca_per_year'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/most_sold_products', methods=['GET'])
def get_most_sold_products():
    try:
        data = list(db['most_sold_products'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/top_customers', methods=['GET'])
def get_top_customers():
    try:
        data = list(db['top_customers'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/top_selling_countries', methods=['GET'])
def get_top_selling_countries():
    try:
        data = list(db['top_selling_countries'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/new_clients_per_year', methods=['GET'])
def get_new_clients_per_year():
    try:
        data = list(db['new_clients_per_year'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/new_clients_per_month', methods=['GET'])
def get_new_clients_per_month():
    try:
        data = list(db['new_clients_per_month'].find({}, {'_id': 0}))
        return jsonify(data), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5001, debug=True)
