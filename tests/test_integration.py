import requests
import time
import sys

API_KEY = "khoj_test_key_123"
INGEST_URL = "http://localhost:8001/internal/batch"
JOB_STATUS_URL = "http://localhost:8001/internal/jobs/{}"
SEARCH_URL = "http://localhost:8000/api/v1/search"

def run_integration_test():
    print("Starting the integration testing sequence...")
    
    # First, let's feed some test documents into the pipeline
    print("\nStep 1: Sending documents to the ingestion pipeline...")
    ingest_payload = {
        "source_type": "integration_test",
        "documents": [
            {
                "external_id": "test-doc-integration-1",
                "title": "Quantum Computing Fundamentals",
                "body": "An introduction to qubits and superposition.",
                "tags": ["quantum", "physics"],
                "metadata": {"difficulty": "hard"}
            },
            {
                "external_id": "test-doc-integration-2",
                "title": "React JS Patterns",
                "body": "Advanced frontend development using hooks and contexts.",
                "tags": ["react", "frontend"],
                "metadata": {"difficulty": "medium"}
            }
        ]
    }
    
    response = requests.post(INGEST_URL, json=ingest_payload)
    if response.status_code != 202:
        print(f"Error: The ingestion request failed with response: {response.text}")
        sys.exit(1)
        
    job_id = response.json()["job_id"]
    print(f"Success: Documents were queued for ingestion under job ID: {job_id}")
    
    # Now we wait and check if the background workers finished their job
    print("\nStep 2: Monitoring the ingestion job status...")
    max_retries = 30
    for i in range(max_retries):
        status_res = requests.get(JOB_STATUS_URL.format(job_id))
        if status_res.status_code != 200:
            print(f"Error: Unable to retrieve the job status. Response was: {status_res.text}")
            sys.exit(1)
            
        data = status_res.json()
        print(f"   Status: {data['status']} | Processed: {data['processed_docs']} / {data['total_docs']}")
        
        if data["status"] == "completed":
            print("Success: The ingestion queue has completed. Now waiting 15 seconds to allow the machine learning embeddings to process through the Kafka pipeline...")
            time.sleep(15)
            break
        elif data["status"] == "completed_with_errors":
            print(f"Error: The pipeline finished processing, but encountered errors. {data['failed_docs']} documents failed.")
            sys.exit(1)
            
        time.sleep(2)
    else:
        print("Error: Timed out while waiting for the ingestion job to complete.")
        sys.exit(1)

    # Time to make sure the API is secure and actually finds our documents
    print("\nStep 3: Evaluating the Search API for authentication and query logic...")
    headers = {"X-API-Key": API_KEY, "Content-Type": "application/json"}
    search_payload = {
        "query": "quantum physics mechanics",
        "mode": "hybrid",
        "top_k": 5
    }
    
    # Let's try to sneak in with a bad API key
    unauth_res = requests.post(SEARCH_URL, json=search_payload, headers={"X-API-Key": "wrong_key"})
    assert unauth_res.status_code == 401, f"Expected 401, got {unauth_res.status_code}"
    print("Success: The authentication middleware successfully blocked the request with an invalid API key.")
    
    # Now let's use the real key and run a search
    search_res = requests.post(SEARCH_URL, json=search_payload, headers=headers)
    if search_res.status_code != 200:
        print(f"Error: The search API request failed. Response was: {search_res.text}")
        sys.exit(1)
        
    results = search_res.json()
    assert results["total_results"] > 0, "No search results returned!"
    
    top_doc = results["results"][0]
    assert top_doc["external_id"] == "test-doc-integration-1", f"Expected quantum doc, got {top_doc['external_id']}"
    
    print(f"Success: The search API returned the correct results. The top match is '{top_doc['title']}' with a score of {top_doc['score']}.")
    
    print("\nTesting complete: All integration tests have passed successfully.")

if __name__ == "__main__":
    run_integration_test()
