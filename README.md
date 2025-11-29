# Real-Time Quant Data Engineering Pipeline

![Python](https://img.shields.io/badge/Python-3.13-blue?style=for-the-badge&logo=python)
![Kafka](https://img.shields.io/badge/Apache_Kafka-black?style=for-the-badge&logo=apachekafka)
![Docker](https://img.shields.io/badge/Docker-blue?style=for-the-badge&logo=docker)

This project is a data pipeline that processes real-time financial text streams using **Kafka** and **Docker**.

---

## 🏗 Architecture


1.  **Ingestion:** Python scripts fetch live data from **Yahoo Finance** and **Wikimedia**.
2.  **Streaming:** **Apache Kafka** h the data flow reliably.
3.  **Storage:** **OpenSearch** saves the data without duplicates .

---


## Demo Video crypto_producer.py



https://github.com/user-attachments/assets/1439344f-2863-4588-81d8-fdcb32943186


https://github.com/user-attachments/assets/1525c989-709e-414e-a52e-cf88ded23413



## Demo Video wikimedia_producer.py


https://github.com/user-attachments/assets/5315b41e-9342-4edd-8d3e-43bc0cec6629


https://github.com/user-attachments/assets/731c19bb-f6dd-43cc-9c2f-acf141dd9ea0




---

## Project Structure

- `producers/`
  - `crypto_producer.py`: Fetches BTC prices & calculates Arbitrage opportunities.
  - `wikimedia_producer.py`: Handles high-throughput data with Gzip compression.
- `consumers/`
  - `opensearch_consumer.py`: Saves data to database securely.
- `docker-compose.yml`: Sets up Kafka, Zookeeper, and OpenSearch 

---

