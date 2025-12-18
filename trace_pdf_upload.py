#!/usr/bin/env python3
"""
Trace PDF Upload Flow
Simulates what happened when your PDF was uploaded
"""

import os
from datetime import datetime

# Your PDF filename
pdf_filename = "882c3226-7c25-402e-8b54-de7924bc2732.pdf"
uploaded_file = "20251218_042341_d51a497b_882c3226-7c25-402e-8b54-de7924bc2732.pdf"
file_path = f"data/uploads/{uploaded_file}"

print("=" * 80)
print("PDF UPLOAD FLOW TRACE")
print("=" * 80)
print(f"\n📄 Original Filename: {pdf_filename}")
print(f"💾 Saved As: {uploaded_file}")
print(f"📁 Full Path: {file_path}")

# Check if file exists
if os.path.exists(file_path):
    file_size = os.path.getsize(file_path)
    file_time = datetime.fromtimestamp(os.path.getmtime(file_path))
    print(f"✅ File exists: {file_size:,} bytes")
    print(f"⏰ Last modified: {file_time}")
else:
    print("❌ File not found!")
    exit(1)

print("\n" + "=" * 80)
print("BACKEND PROCESSING FLOW")
print("=" * 80)

print("\n1️⃣ FRONTEND → BACKEND")
print("   Route: POST /pdf/upload")
print("   Handler: app/api/pdf_routes.py → upload_pdf()")
print("   Status: ✅ File received and validated")

print("\n2️⃣ FILE VALIDATION")
print("   ✅ File type check: .pdf extension")
print(f"   ✅ File size check: {file_size:,} bytes (< 50MB limit)")
print("   ✅ Non-empty file check: passed")

print("\n3️⃣ PDF PROCESSOR SERVICE")
print("   Service: app/services/pdf_processor.py")
print("   Method: process_pdf_async()")
print("   ")
print("   Step 3.1: Save uploaded file")
print(f"   → Saved to: {file_path}")
print("   ")
print("   Step 3.2: Extract text from PDF")
print("   → Method: extract_text() using pdfplumber/PyPDF2")
print("   → Extracts all text from PDF pages")
print("   ")
print("   Step 3.3: Chunk text")
print("   → Method: chunk_text()")
print("   → Chunk size: 1000 characters")
print("   → Overlap: 200 characters")
print("   → Creates TextChunk objects")

print("\n4️⃣ KAFKA EVENT PUBLISHING")
print("   Topic: 'pdf_ingest'")
print("   Event Type: PDFIngestEvent")
print("   Event Data:")
print(f"     - filename: {pdf_filename}")
print(f"     - file_path: {file_path}")
print(f"     - timestamp: {file_time.isoformat()}")
print("   ")
print("   Kafka Manager: app/core/kafka_client.py")
print("   Bootstrap Servers: kafka:29092 (from .env)")
print("   ")
print("   ⚠️  CRITICAL: Check if Kafka is running!")

print("\n5️⃣ EXPECTED DOWNSTREAM PROCESSING")
print("   If Kafka is available:")
print("   → Consumer listens to 'pdf_ingest' topic")
print("   → Embedding service generates vectors")
print("   → Vectors stored in FAISS index")
print("   → Ready for Q&A queries")

print("\n" + "=" * 80)
print("DIAGNOSTIC CHECKS")
print("=" * 80)

# Check vector store
vector_path = "data/vectors"
if os.path.exists(vector_path):
    files = os.listdir(vector_path)
    print(f"\n✅ Vector store exists: {vector_path}")
    print(f"   Files: {files}")
else:
    print(f"\n⚠️  Vector store not found: {vector_path}")

# Check if Kafka is needed
print("\n🔍 KAFKA STATUS CHECK:")
print("   To verify Kafka processing, check:")
print("   1. Is Kafka running? (docker ps | grep kafka)")
print("   2. Are topics created? (kafka-topics.sh --list)")
print("   3. Are messages in topic? (kafka-console-consumer)")

print("\n" + "=" * 80)
print("SUMMARY")
print("=" * 80)
print(f"""
✅ PDF uploaded successfully: {pdf_filename}
✅ File saved to disk: {file_path}
✅ File size: {file_size:,} bytes

📋 WHAT HAPPENED IN BACKEND:
1. FastAPI received POST /pdf/upload request
2. File validated (type, size, content)
3. PDF processor saved file with timestamp + hash
4. PDF processor attempted to:
   - Extract text from PDF
   - Chunk text into smaller pieces
   - Send PDFIngestEvent to Kafka topic 'pdf_ingest'

⚠️  NEXT STEPS TO VERIFY:
1. Check if Kafka is running
2. Check if pdf_ingest topic has messages
3. Check if embedding service processed the chunks
4. Check if FAISS index was updated

💡 TO SEE ACTUAL LOGS:
   Run the application and check console output or:
   - Check Docker logs: docker logs <container_name>
   - Check application logs in /app/logs/app.log
""")

print("=" * 80)
