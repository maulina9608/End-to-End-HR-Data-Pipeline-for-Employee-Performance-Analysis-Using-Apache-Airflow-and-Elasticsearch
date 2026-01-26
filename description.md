# End-to-End HR Data Pipeline for Employee Performance Analysis Using Apache Airflow and Elasticsearch

## Repository Outline
```
File berisi 
1. description.md : deskripsi keseluruhan file dalam repositori
2. P2M3_maulina_aenul_ddl.txt : query SQL dalam membuat tabel dan memuat file csv untuk mengisi tabel yang dibuat
3. P2M3_maulina_aenul_data_raw.csv :  data raw yang diambil oleh pipeline dari PostGreeSQL
4. P2M3_maulina_aenul_data_clean.csv : data yang sudah dibersihkan hasil dari proses end-to-end pipeline menggunakan ApacheAirflow
5. P2M3_maulina_aenul_DAG.py : end-to-end Pipeline dengan proses dari memuat data raw P2M3_maulina_aenul_data_raw.csv dari SQL ke
 elastic search, cleaning, dan menghasilkan data bersih yang sudah disebutkan di atas P2M3_maulina_aenul_data_clean.csv
6. P2M3_maulina_aenul_DAG_graph.jpg.png : skema pipeline di Airflow yang sudah dijadwalkan
7. P2M3_maulina_aenul_conceptual.txt : konsep sederhana mengenai NoSQL, GreatExpectation, Airflow, dan Batch Processing
8. P2M3_maulina_aenul_GX.ipynb : memuat validasi data menggunakan Great Expectations
9. folder images  berisi screenshot visualisasi data analisis dari data yang tadi sudah dibersihkan
```

## Problem Background

```
Perusahaan memiliki data karyawan yang tersimpan dalam database relasional, namun data tersebut belum dimanfaatkan secara optimal
 untuk mendukung pengambilan keputusan, khususnya dalam mengevaluasi performa karyawan. Proses pengolahan data yang masih
  bersifat manual dan tidak terstandarisasi berpotensi menimbulkan inkonsistensi data serta menyulitkan proses analisis yang
   berkelanjutan.

Selain itu, tidak adanya pipeline data yang terotomatisasi menyebabkan proses pengambilan data, pembersihan, validasi, dan
 analisis menjadi kurang efisien serta sulit untuk direplikasi. Hal ini menghambat tim Human Resources (HR) dalam memperoleh
  insight yang cepat dan akurat terkait performa karyawan berdasarkan faktor demografis dan operasional.


Oleh karena itu, diperlukan sebuah end-to-end data pipeline yang terotomatisasi untuk memastikan data karyawan diproses secara
 konsisten, tervalidasi, dan siap dianalisis. Dengan membangun pipeline menggunakan Apache Airflow, PostgreSQL, Great
  Expectations, dan Elasticsearch, perusahaan dapat melakukan analisis performa karyawan secara lebih sistematis dan berbasis
   data, sehingga mendukung pengambilan keputusan strategis di bidang sumber daya manusia.
   

```

## Project Output
`Luaran projek ini adalah (1) scheduler proses pengambilan data dari database, cleaning data, dan me-load data ke database NoSQL (elasticsearch), (2) Dashboard, (3) EDA dan kesimpulan  `

## Data
`data berasal dari kaggle (url: https://www.kaggle.com/datasets/rhuebner/human-resources-data-set?select=HRDataset_v14.csv),  yang memuat 311 data karyawan di salah satu perusahaan di USA dalam 36 kolom tanpa ada missing value atau data duplikat`

## Method

```
Metode yang digunakan dalam project ini adalah sebagai berikut:
- Pengambilan data dari PostgreSQL
- Pembersihan data menggunakan Python (pandas)
- Validasi kualitas data menggunakan Great Expectations
- Pemuatan data ke Elasticsearch
- Analisis data dan visualisasi performa karyawan

```

## Stacks
```
1. Bahasa pemrograman: SQL, Python 
2. Tools: Docker, PostGreeSQL, ApacheAirflow, ElasticSeacrh, Kibana
3. Library: pandas, psycopg2, elasticsearch, airflow, great_expectations
```

## Reference
`Kaggle: https://www.kaggle.com/datasets/rhuebner/human-resources-data-set?select=HRDataset_v14.csv`

---

**Referensi tambahan:**
- [Basic Writing and Syntax on Markdown](https://docs.github.com/en/get-started/writing-on-github/getting-started-with-writing-and-formatting-on-github/basic-writing-and-formatting-syntax)
- [Contoh readme](https://github.com/fahmimnalfrzki/Swift-XRT-Automation)
- [Another example](https://github.com/sanggusti/final_bangkit) (**Must read**)
- [Additional reference](https://www.freecodecamp.org/news/how-to-write-a-good-readme-file/)