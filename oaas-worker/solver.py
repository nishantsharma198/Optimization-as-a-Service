import os
import json
import time
import random
from azure.cosmos import CosmosClient

def run_optimization(task_id, complexity):
    print(f"[INFO] Starting task {task_id} with complexity {complexity}...")
    start_time = time.time()
    
    # Simulate heavy lifting
    time.sleep(complexity * 2) 
    
    score = 1000.0 + (complexity * random.random() * 50)
    execution_time = round(time.time() - start_time, 2)
    print(f"[INFO] Task {task_id} completed in {execution_time} seconds.\n")
    
    return score, execution_time

def save_to_cosmos(result_data):
    endpoint = os.environ.get("COSMOS_ENDPOINT")
    key = os.environ.get("COSMOS_KEY")
    
    if not endpoint or not key:
        print("[WARN] Cosmos DB credentials missing. Skipping database upload.")
        return

    try:
        result_data['id'] = str(result_data['taskId'])
        
        client = CosmosClient(endpoint, key)
        # Using the exact database name we provisioned in Azure
        database = client.get_database_client("OaaSDatabase") 
        container = database.get_container_client("Results")
        
        container.upsert_item(body=result_data)
        print(f"[SUCCESS] Task {result_data['taskId']} successfully saved to Cosmos DB!")
        
    except Exception as e:
        print(f"[ERROR] Failed to upload to Cosmos DB: {str(e)}")

if __name__ == "__main__":
    # 1. Grab task details injected by the Azure Function
    task_id = os.environ.get("TASK_ID", "local-test-001")
    complexity_str = os.environ.get("COMPLEXITY", "3")
    
    try:
        complexity = int(complexity_str)
    except ValueError:
        complexity = 3

    # 2. Run the optimization math
    score, execution_time = run_optimization(task_id, complexity)
    
    # 3. Package the results into a JSON document
    final_result = {
        "taskId": task_id,
        "status": "completed",
        "optimizedScore": score,
        "executionTimeSeconds": execution_time,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    }
    
    print("--- FINAL RESULT ---")
    print(json.dumps(final_result, indent=2))
    print("--------------------")
    
    # 4. Push to Azure
    save_to_cosmos(final_result)