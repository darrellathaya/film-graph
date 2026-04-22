import os
import io
import glob
import requests
import uvicorn
import pandas as pd
from contextlib import asynccontextmanager
from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from neo4j import GraphDatabase

# --- 1. KONFIGURASI & KONSTANTA ---
NEO4J_URI = "bolt://127.0.0.1:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = "password123"

WIKIDATA_URL = "https://query.wikidata.org/sparql"
DBPEDIA_URL = "https://dbpedia.org/sparql"
USER_AGENT = "UAS-Neo4j-Collector/1.0"

# --- 2. LIFESPAN MANAGEMENT ---
# Menggantikan cara lama untuk handle startup/shutdown driver
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Inisialisasi Driver
    app.state.driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    try:
        app.state.driver.verify_connectivity()
    except Exception as e:
        print(f"CRITICAL: Gagal koneksi ke Neo4j: {e}")
    yield
    # Shutdown: Tutup Driver
    app.state.driver.close()

app = FastAPI(
    title="Data Science Collector API",
    description="Integrasi Wikidata & DBpedia ke Neo4j untuk Analisis Graf Film",
    version="1.1.0",
    lifespan=lifespan
)

# --- 3. HELPER FUNCTIONS ---

def get_wikidata_query(limit: int, offset: int):
    return f"""
    SELECT ?filmLabel ?directorLabel ?genreLabel
    WHERE {{
      {{
        SELECT DISTINCT ?film ?director ?genre WHERE {{
          ?film wdt:P31 wd:Q11424 .
          ?film wdt:P57 ?director .
          ?film wdt:P136 ?genre .
        }}
        LIMIT {limit} OFFSET {offset}
      }}
      SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
    }}
    """

def get_dbpedia_query(limit: int, offset: int):
    return f"""
    PREFIX dbo: <http://dbpedia.org/ontology/>
    PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
    
    SELECT DISTINCT ?film_title ?director_name ?genre_name
    WHERE {{
      ?film a dbo:Film .
      ?film dbo:director ?director .
      ?film dbo:genre ?genre .
      
      ?film rdfs:label ?film_title .
      ?director rdfs:label ?director_name .
      ?genre rdfs:label ?genre_name .
      
      # Filter bahasa dilakukan di akhir agar lebih ringan
      FILTER (lang(?film_title) = "en")
      FILTER (lang(?director_name) = "en")
      FILTER (lang(?genre_name) = "en")
    }}
    LIMIT {limit}
    OFFSET {offset}
    """


# --- 4. ENDPOINTS ---

@app.get("/", tags=["Health"])
def health_check():
    return {"status": "online", "message": "Collector API is running."}

@app.get("/sync-films", tags=["Neo4j Sync"])
async def sync_films(page: int = Query(1, ge=1)):
    """Sinkronisasi data Wikidata langsung ke database Neo4j lokal."""
    limit = 1000 
    offset = (page - 1) * limit
    
    headers = {'User-Agent': USER_AGENT, 'Accept': 'application/sparql-results+json'}
    params = {'query': get_wikidata_query(limit, offset), 'format': 'json'}

    try:
        resp = requests.get(WIKIDATA_URL, params=params, headers=headers, timeout=120)
        resp.raise_for_status()
        data = resp.json()

        records = [
            {
                "film": item['filmLabel']['value'],
                "director": item['directorLabel']['value'],
                "genre": item['genreLabel']['value']
            }
            for item in data['results']['bindings']
            if all(k in item for k in ['filmLabel', 'directorLabel', 'genreLabel'])
        ]

        if not records:
            return {"status": "empty", "message": "No data found at this offset."}

        # Simpan ke Neo4j
        insert_query = """
        UNWIND $batch AS row
        MERGE (f:Film {name: row.film})
        MERGE (d:Director {name: row.director})
        MERGE (g:Genre {name: row.genre})
        MERGE (f)-[:DIRECTED_BY]->(d)
        MERGE (f)-[:HAS_GENRE]->(g)
        """
        with app.state.driver.session() as session:
            session.execute_write(lambda tx: tx.run(insert_query, batch=records))

        return {"status": "success", "page": page, "synced": len(records)}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/wikidata-fetch", tags=["CSV Export"])
def fetch_wikidata_csv(limit: int = 1000, offset: int = 0):
    """Mengambil data film dari Wikidata dalam format CSV."""
    headers = {'User-Agent': USER_AGENT, 'Accept': 'text/csv'}
    try:
        resp = requests.get(WIKIDATA_URL, params={'query': get_wikidata_query(limit, offset)}, headers=headers, timeout=120)
        resp.raise_for_status()
        return StreamingResponse(
            io.BytesIO(resp.content),
            media_type="text/csv",
            headers={"Content-Disposition": f"attachment; filename=wikidata_o{offset}.csv"}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Wikidata Error: {e}")

@app.get("/dbpedia-fetch", tags=["CSV Export"])  # <--- Pastikan nama path-nya ini
def fetch_dbpedia_csv(limit: int = 1000, offset: int = 0):
    """Mengambil data film dari DBpedia dalam format CSV untuk diunduh."""
    query = get_dbpedia_query(limit, offset)
    params = {
        'query': query,
        'format': 'text/csv'
    }

    try:
        # Gunakan URL DBpedia yang benar
        response = requests.get(DBPEDIA_URL, params=params, timeout=120)
        response.raise_for_status()
        
        return StreamingResponse(
            io.BytesIO(response.content),
            media_type="text/csv",
            headers={"Content-Disposition": f"attachment; filename=dbpedia_films_o{offset}.csv"}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"DBpedia Error: {str(e)}")

@app.post("/merge-and-clean", tags=["Data Processing"])
def merge_and_clean_csv(output_filename: str = "wikidata_final_distinct.csv"):
    files = glob.glob("wikidata_part_*.csv")
    if not files:
        raise HTTPException(status_code=404, detail="No part files found.")

    try:
        df_list = []
        for f in files:
            temp_df = pd.read_csv(f)
            # Pastikan kolom ada sebelum diproses
            if all(col in temp_df.columns for col in ['filmLabel', 'directorLabel', 'genreLabel']):
                df_list.append(temp_df)

        full_df = pd.concat(df_list, axis=0, ignore_index=True)
        initial_rows = len(full_df)

        # --- IMPROVEMENT: NORMALISASI ---
        # 1. Hilangkan spasi berlebih di awal/akhir string (sering terjadi di data SPARQL)
        # 2. Ubah ke string untuk menghindari error tipe data campuran
        for col in ['filmLabel', 'directorLabel', 'genreLabel']:
            full_df[col] = full_df[col].astype(str).str.strip()

        # --- IMPROVEMENT: DISTINCT LOGIC ---
        # Kita hapus duplikat HANYA jika ketiga kolom tersebut IDENTIK.
        # Jika filmnya sama tapi genrenya beda, baris tersebut HARUS tetap ada.
        full_df.drop_duplicates(
            subset=['filmLabel', 'directorLabel', 'genreLabel'], 
            keep='first', 
            inplace=True
        )
        
        final_rows = len(full_df)
        
        # Simpan hasil
        full_df.to_csv(output_filename, index=False)
        
        return {
            "status": "success",
            "files_processed": len(files),
            "original_total": initial_rows,
            "cleaned_total": final_rows,
            "removed_count": initial_rows - final_rows,
            "message": "Normalisasi spasi dilakukan sebelum deduplikasi."
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Merge Error: {str(e)}")

@app.get("/download-final", tags=["Data Processing"])
def download_final(filename: str = "wikidata_final_distinct.csv"):
    if os.path.exists(filename):
        return FileResponse(path=filename, filename=filename, media_type='text/csv')
    raise HTTPException(status_code=404, detail="Final file not found. Run /merge-and-clean first.")

@app.post("/merge-all-sources", tags=["Data Processing"])
def merge_all_sources(output_filename: str = "final_combined_data.csv"):
    """
    Menggabungkan Wikidata dan DBpedia secara vertikal.
    Deduplikasi dilakukan berdasarkan kombinasi Judul, Sutradara, DAN Genre.
    """
    wiki_file = "wikidata_final_distinct.csv"
    dbp_file = "dbpedia_films.csv"

    if not os.path.exists(wiki_file) or not os.path.exists(dbp_file):
        raise HTTPException(status_code=404, detail="File CSV tidak ditemukan.")

    try:
        # 1. Load data
        df_wiki = pd.read_csv(wiki_file)
        df_dbp = pd.read_csv(dbp_file)

        # 2. Standarisasi nama kolom DBpedia
        if "film_title" in df_dbp.columns:
            df_dbp.rename(columns={
                "film_title": "filmLabel", 
                "director_name": "directorLabel", 
                "genre_name": "genreLabel"
            }, inplace=True)

        # 3. Gabungkan secara vertikal
        combined_df = pd.concat([df_wiki, df_dbp], ignore_index=True)

        # 4. Normalisasi teks pada ketiga kolom kunci
        # Penting agar "Action" dan " Action " dianggap sama
        for col in ['filmLabel', 'directorLabel', 'genreLabel']:
            combined_df[col] = combined_df[col].astype(str).str.strip()

        # 5. Hapus duplikat berdasarkan TIGA kolom (Film, Director, Genre)
        initial_rows = len(combined_df)
        combined_df.drop_duplicates(
            subset=['filmLabel', 'directorLabel', 'genreLabel'], 
            keep='first', 
            inplace=True
        )
        
        # 6. Simpan hasil final
        combined_df.to_csv(output_filename, index=False)

        return {
            "status": "success",
            "info": {
                "wiki_rows": len(df_wiki),
                "dbp_rows": len(df_dbp),
                "total_after_distinct": len(combined_df),
                "duplicates_removed": initial_rows - len(combined_df)
            },
            "message": "Data digabung dengan menjaga kelengkapan variasi genre per film."
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Merge Error: {str(e)}")
    
from neo4j import GraphDatabase

# Konfigurasi Koneksi Neo4j
NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = "password123" # Ganti dengan password DBMS kamu

@app.post("/populate-neo4j", tags=["Neo4j Operations"])
def populate_neo4j(csv_file: str = "final_combined_data.csv"):
    """
    1. Truncate (Hapus semua data) di Neo4j.
    2. Import data Film, Sutradara, dan Genre dari CSV.
    3. Membuat Relasi (Edge) antar Node.
    """
    if not os.path.exists(csv_file):
        raise HTTPException(status_code=404, detail=f"File {csv_file} tidak ditemukan.")

    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    
    try:
        # Load data menggunakan pandas
        df = pd.read_csv(csv_file)
        # Mengatasi nilai NaN agar tidak error saat masuk ke Neo4j
        df = df.fillna("Unknown")
        data_records = df.to_dict('records')

        with driver.session() as session:
            # --- LANGKAH 1: TRUNCATE DATABASE ---
            print("Cleaning existing data...")
            session.run("MATCH (n) DETACH DELETE n")

            # --- LANGKAH 2: POPULASI DATA (BATCH) ---
            # Menggunakan UNWIND untuk efisiensi tinggi
            cypher_query = """
            UNWIND $batches AS row
            MERGE (f:Film {title: row.filmLabel})
            MERGE (d:Director {name: row.directorLabel})
            MERGE (g:Genre {name: row.genreLabel})
            
            // Membuat Edge (Relasi)
            MERGE (d)-[:DIRECTED]->(f)
            MERGE (f)-[:HAS_GENRE]->(g)
            """
            
            # Kirim data dalam batch untuk menghindari memory overload
            batch_size = 5000
            for i in range(0, len(data_records), batch_size):
                batch = data_records[i : i + batch_size]
                session.run(cypher_query, batches=batch)
                print(f"Batch {i} - {i + len(batch)} diproses.")

        return {
            "status": "success",
            "message": "Database berhasil di-truncate dan dipopulasi.",
            "total_rows_processed": len(df)
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Neo4j Error: {str(e)}")
    finally:
        driver.close()
    
if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)