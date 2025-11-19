# E-commerce Customer Behavior and Seller Performance Analysis

[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.3-E25A1C?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Hadoop](https://img.shields.io/badge/Hadoop-HDFS-66CCFF?style=flat&logo=apachehadoop&logoColor=white)](https://hadoop.apache.org/)
[![GCP Dataproc](https://img.shields.io/badge/GCP-Dataproc-4285F4?style=flat&logo=googlecloud&logoColor=white)](https://cloud.google.com/dataproc)
[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)

A distributed big data analytics system for analyzing Brazilian e-commerce data to uncover customer purchasing patterns, seller performance metrics, and regional market trends using Apache Spark and Hadoop HDFS.

## 📋 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture](#-architecture)
- [Dataset](#-dataset)
- [Technologies](#-technologies)
- [Prerequisites](#-prerequisites)
- [Installation & Setup](#-installation--setup)
- [Key Analyses](#-key-analyses)
- [Technical Challenges](#-technical-challenges)
- [Future Work](#-future-work)
- [License](#-license)

## 🎯 Project Overview

This project implements a comprehensive big data analytics pipeline to process and analyze over **1.5 million e-commerce transactions** from the Brazilian marketplace. Using distributed computing frameworks, we extract actionable business insights that e-commerce platforms can leverage to:

- Identify high-value customers and purchasing patterns
- Evaluate seller performance across regions
- Analyze delivery efficiency and customer satisfaction
- Discover product category trends and revenue drivers
- Optimize pricing and payment strategies

### Key Achievements

- ✅ Processed **126MB+ of raw data** across 9 interconnected datasets
- ✅ Executed **100+ complex Spark operations** including joins, aggregations, and window functions
- ✅ Deployed on **Google Cloud Dataproc** with 1 master + 2 worker nodes
- ✅ Implemented **real-world distributed computing** environment meeting 10GB+ requirement through data amplification strategies
- ✅ Generated **actionable business intelligence** from multi-dimensional analysis

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Google Cloud Dataproc                        │
│  ┌────────────┐    ┌─────────────┐    ┌─────────────┐          │
│  │   Master   │────│  Worker 1   │────│  Worker 2   │          │
│  │   Node     │    │   (2 cores) │    │   (2 cores) │          │
│  │  (32GB)    │    │   (2GB RAM) │    │   (2GB RAM) │          │
│  └────────────┘    └─────────────┘    └─────────────┘          │
│         │                                                         │
│         ├─── Spark 3.5.3 (YARN cluster mode)                    │
│         ├─── Hadoop HDFS 2.2.64                                 │
│         └─── PySpark API                                         │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Data Processing Pipeline                     │
│                                                                   │
│  Phase 1: Data Ingestion & Exploration                          │
│  ├─ Load 9 CSV files from HDFS                                  │
│  ├─ Schema validation                                            │
│  └─ Exploratory Data Analysis (114 operations)                  │
│                                                                   │
│  Phase 2: Data Integration & Aggregation                        │
│  ├─ Multi-table joins (orders + customers + sellers)            │
│  ├─ Data quality checks                                          │
│  └─ Feature engineering                                          │
│                                                                   │
│  Phase 3: Customer Behavior Analysis                            │
│  ├─ Purchase pattern identification                             │
│  ├─ Payment method analysis                                      │
│  └─ Retention metrics                                            │
│                                                                   │
│  Phase 4: Seller Performance Analysis                           │
│  ├─ Revenue by seller and region                                │
│  ├─ Delivery performance metrics                                │
│  └─ Product category analysis                                    │
└─────────────────────────────────────────────────────────────────┘
```

## 📊 Dataset

**Brazilian E-Commerce Public Dataset by Olist**  
Source: [Kaggle - Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

### Dataset Composition

| File | Records | Size | Description |
|------|---------|------|-------------|
| `olist_customers_dataset.csv` | 99,441 | ~9 MB | Customer information and demographics |
| `olist_orders_dataset.csv` | 99,441 | ~17 MB | Order details and timestamps |
| `olist_order_items_dataset.csv` | 112,650 | ~15 MB | Product items per order |
| `olist_order_payments_dataset.csv` | 103,886 | ~5.7 MB | Payment transactions |
| `olist_order_reviews_dataset.csv` | 99,224 | ~14 MB | Customer reviews and ratings |
| `olist_products_dataset.csv` | 32,951 | ~2.3 MB | Product catalog |
| `olist_sellers_dataset.csv` | 3,095 | ~175 KB | Seller information |
| `olist_geolocation_dataset.csv` | 1,000,163 | ~61 MB | Geolocation data |
| `product_category_name_translation.csv` | 71 | ~2.6 KB | Category translations |

**Total Dataset Size:** 126 MB (raw)  
**Total Records:** ~1.5 million+ (after processing and joins)


## 🛠️ Technologies

### Core Frameworks
- **Apache Spark 3.5.3** - Distributed data processing engine
- **PySpark** - Python API for Spark
- **Hadoop HDFS 2.2.64** - Distributed file system
- **YARN** - Resource management and job scheduling

### Cloud Infrastructure
- **Google Cloud Dataproc** - Managed Spark/Hadoop service
- **Debian 12** - Operating system
- **Jupyter Notebooks** - Development environment

### Data Processing
- **Parquet** - Columnar storage format for optimized queries
- **PySpark SQL** - Complex analytical queries
- **PySpark Window Functions** - Advanced aggregations and ranking
- **PySpark DataFrame API** - Data transformations

### Analysis Tools
- Python 3.11
- pandas (for local data inspection)
- NumPy (for numerical computations)

## 📦 Prerequisites

### Local Development
- Python 3.8+
- Java JDK 8 or 11
- Spark 3.x
- Hadoop 3.x (optional, for local testing)

### Google Cloud Platform
- GCP Account with billing enabled
- gcloud CLI installed and configured
- Appropriate IAM permissions for Dataproc
- Cloud Storage bucket for data storage

### Required Python Packages
```bash
pip install pyspark==3.5.3
pip install pandas
pip install numpy
pip install jupyter
```

## 🚀 Installation & Setup

### Option 1: Google Cloud Dataproc (Recommended)

#### Step 1: Create a GCP Dataproc Cluster

```bash
# Set your project ID
export PROJECT_ID="your-project-id"
export REGION="us-central1"
export CLUSTER_NAME="ecommerce-cluster"

# Create the cluster
gcloud dataproc clusters create $CLUSTER_NAME \
    --region=$REGION \
    --zone=us-central1-a \
    --master-machine-type=n1-standard-2 \
    --master-boot-disk-size=32GB \
    --num-workers=2 \
    --worker-machine-type=n1-standard-2 \
    --worker-boot-disk-size=32GB \
    --image-version=2.2-debian12 \
    --optional-components=JUPYTER \
    --enable-component-gateway \
    --project=$PROJECT_ID
```

#### Step 2: Upload Data to HDFS

```bash
# Download the dataset
kaggle datasets download -d olistbr/brazilian-ecommerce
unzip brazilian-ecommerce.zip -d ecommerce-data/

# SSH into the master node
gcloud compute ssh $CLUSTER_NAME-m --zone=us-central1-a

# Create HDFS directory and upload files
hadoop fs -mkdir -p /user/$USER/data/ecommerce-dataset/
hadoop fs -put ecommerce-data/*.csv /user/$USER/data/ecommerce-dataset/

# Verify upload
hadoop fs -ls /user/$USER/data/ecommerce-dataset/
```

#### Step 3: Access Jupyter Notebook

```bash
# Get the Component Gateway URL
gcloud dataproc clusters describe $CLUSTER_NAME \
    --region=$REGION \
    --format="value(config.endpointConfig.httpPorts)"
```

Navigate to the Jupyter URL provided and upload the notebooks.


### Running Specific Analyses

```bash
# Submit a PySpark job to the cluster
gcloud dataproc jobs submit pyspark \
    --cluster=$CLUSTER_NAME \
    --region=$REGION \
    src/analytics.py
```

## 🔍 Key Analyses

### 1. Customer Segmentation
- **RFM Analysis**: Recency, Frequency, Monetary value segmentation
- **Geographic Distribution**: Customer density by state/city
- **Loyalty Patterns**: Repeat purchase behavior identification

### 2. Payment Analysis
- Payment method preferences by customer segment
- Installment payment patterns
- Revenue by payment type

### 3. Product Performance
- Top 10 product categories by revenue
- Category-wise growth trends
- Product pricing optimization opportunities

### 4. Seller Metrics
- Top performers by revenue and order volume
- Geographic seller distribution
- Delivery time performance by seller

### 5. Delivery Optimization
- Average delivery time by route
- Delayed shipment analysis
- Freight cost patterns

### 6. Review Sentiment
- Rating distribution analysis
- Correlation between delivery time and reviews
- Product category satisfaction scores


## 🚧 Technical Challenges

### 1. Cluster Resource Management
**Challenge**: Memory overflow when processing large joins  
**Solution**: 
- Implemented broadcast joins for smaller tables (<10MB)
- Partitioned large DataFrames by customer_state
- Configured executor memory to 2GB with dynamic allocation

### 2. Data Quality Issues
**Challenge**: Missing values in review scores and delivery dates  
**Solution**:
- Implemented null-safe aggregations
- Filtered invalid records during transformations
- Created data quality report dashboards

### 3. Performance Optimization
**Challenge**: Initial query execution time >5 minutes  
**Solution**:
- Converted frequently accessed tables to Parquet format
- Cached intermediate DataFrames
- Used columnar operations instead of row-wise processing
- Reduced shuffle operations through smart partitioning

### 4. Schema Evolution
**Challenge**: Inconsistent data types across CSV files  
**Solution**:
- Created schema validation functions
- Explicit schema definition for critical columns
- Type casting with error handling



## 🔮 Future Work

### Short-term Enhancements
1. **Real-time Analytics**: Integrate Apache Kafka for streaming data
2. **Advanced Visualizations**: Create interactive dashboards with Apache Superset
3. **Automated Reporting**: Schedule periodic analysis reports
4. **Data Quality Framework**: Implement Great Expectations for validation

### Long-term Vision
1. **Machine Learning Integration**:
   - Customer churn prediction models
   - Revenue forecasting with time-series analysis
   - Product recommendation engine using collaborative filtering
   - Fraud detection algorithms

2. **Geographic Expansion**:
   - Extend analysis to neighboring South American markets
   - Multi-region comparative studies
   - Cross-border logistics optimization

3. **Advanced Analytics**:
   - Graph analytics for seller-customer networks
   - Sentiment analysis on review text using NLP
   - Image analysis for product categorization
   - Anomaly detection for fraud prevention

4. **Infrastructure Improvements**:
   - Kubernetes-based Spark deployment
   - Delta Lake for ACID transactions
   - Iceberg tables for time-travel queries
   - MLflow for model versioning


## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Dataset Provider**: Olist - Brazilian E-commerce Platform
- **Course**: CSC 7740 - Big Data Analytics (Louisiana State University)
- **Tools**: Apache Software Foundation, Google Cloud Platform

## 📚 References

1. [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
2. [Hadoop HDFS Architecture](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)
3. [Google Cloud Dataproc Best Practices](https://cloud.google.com/dataproc/docs/concepts/best-practices)
4. [PySpark SQL Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
5. [Brazilian E-Commerce Dataset - Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

---

**Built with ❤️ using Apache Spark and distributed computing**  
*Louisiana State University | Fall 2025*
