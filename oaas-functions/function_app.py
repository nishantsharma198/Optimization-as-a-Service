import azure.functions as func
import logging
import json
import os
from azure.servicebus import ServiceBusClient, ServiceBusMessage
from azure.identity import DefaultAzureCredential
from azure.mgmt.containerinstance import ContainerInstanceManagementClient
from azure.mgmt.containerinstance.models import (
    ContainerGroup,
    Container,
    ResourceRequests,
    ResourceRequirements,
    ImageRegistryCredential,
    EnvironmentVariable
)

app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)

SERVICE_BUS_CONNECTION_STR = os.environ.get("ServiceBusConnection")
QUEUE_NAME = "task-queue"

@app.route(route="submit_task", methods=["POST"])
def api_gateway(req: func.HttpRequest) -> func.HttpResponse:
    logging.info('API Gateway triggered. Processing incoming optimization request.')

    try:
        req_body = req.get_json()
        task_id = req_body.get('taskId')
        complexity = req_body.get('complexity', 5)

        if not task_id:
            return func.HttpResponse(
                 json.dumps({"error": "Please pass a taskId in the JSON body"}),
                 mimetype="application/json",
                 status_code=400
            )

        message_payload = {"taskId": task_id, "complexity": int(complexity)}

        if not SERVICE_BUS_CONNECTION_STR:
            return func.HttpResponse("Missing Service Bus Connection String", status_code=500)

        client = ServiceBusClient.from_connection_string(SERVICE_BUS_CONNECTION_STR)
        with client:
            sender = client.get_queue_sender(queue_name=QUEUE_NAME)
            with sender:
                message = ServiceBusMessage(json.dumps(message_payload))
                sender.send_messages(message)
                logging.info(f"Task {task_id} successfully added to the queue.")

        return func.HttpResponse(
            json.dumps({"status": "queued", "message": f"Task {task_id} is pending optimization."}),
            mimetype="application/json",
            status_code=202
        )

    except ValueError:
        return func.HttpResponse("Invalid JSON formatting.", status_code=400)
    except Exception as e:
        logging.error(f"Error: {str(e)}")
        return func.HttpResponse(f"Internal Server Error: {str(e)}", status_code=500)


@app.service_bus_queue_trigger(
    arg_name="msg", 
    queue_name=QUEUE_NAME, 
    connection="ServiceBusConnection"
)
def worker_trigger(msg: func.ServiceBusMessage):
    message_body = msg.get_body().decode('utf-8')
    task_data = json.loads(message_body)
    
    task_id = str(task_data.get('taskId')).lower()
    complexity = task_data.get('complexity')
    
    logging.info(f"⚡ WORKER TRIGGER ACTIVATED! Received Task: {task_id} with complexity {complexity}")
    
    # Grab Environment Variables
    SUBSCRIPTION_ID = os.environ.get("AZURE_SUBSCRIPTION_ID")
    RESOURCE_GROUP = "OaaS-Project-RG"
    LOCATION = "centralindia"
    ACR_SERVER = "aryanregistry.azurecr.io"
    ACR_USERNAME = os.environ.get("ACR_USERNAME")
    ACR_PASSWORD = os.environ.get("ACR_PASSWORD")
    COSMOS_ENDPOINT = os.environ.get("COSMOS_ENDPOINT")
    COSMOS_KEY = os.environ.get("COSMOS_KEY")
    
    # CHANGED: Switched to v2 so it successfully pulls the image
    IMAGE_NAME = f"{ACR_SERVER}/oaas-solver-node:v2"

    # ACI names must be lowercase and alphanumeric
    container_group_name = f"worker-{task_id}"[:63].replace("_", "-")

    try:
       # DefaultAzureCredential automatically uses your active 'az login' session locally,
       # or the Managed Identity if running in the cloud.
        credential = DefaultAzureCredential()
        aci_client = ContainerInstanceManagementClient(credential, SUBSCRIPTION_ID)

        logging.info(f"Deploying ACI Container: {container_group_name}...")

        # 1. Define the Hardware (1.5 GB RAM, 1 CPU Core)
        reqs = ResourceRequirements(requests=ResourceRequests(memory_in_gb=1.5, cpu=1.0))

        # 2. Define the Container instance and inject the task variables
        container = Container(
            name=container_group_name,
            image=IMAGE_NAME,
            resources=reqs,
            environment_variables=[
                EnvironmentVariable(name="TASK_ID", value=str(task_id)),
                EnvironmentVariable(name="COMPLEXITY", value=str(complexity)),      
                # Note: Ensure these Cosmos variables are not None, or the ACI creation will fail
                EnvironmentVariable(name="COSMOS_ENDPOINT", value=str(COSMOS_ENDPOINT)), 
                EnvironmentVariable(name="COSMOS_KEY", value=str(COSMOS_KEY))
            ]
        )

        # 3. Group it all together (CRITICAL: RestartPolicy="Never" so it stops when finished!)
        group = ContainerGroup(
            location=LOCATION,
            containers=[container],
            os_type="Linux",
            restart_policy="Never",
            image_registry_credentials=[
                ImageRegistryCredential(server=ACR_SERVER, username=ACR_USERNAME, password=ACR_PASSWORD)
            ]
        )

        # 4. Fire the deployment to Azure!
        aci_client.container_groups.begin_create_or_update(
            RESOURCE_GROUP,
            container_group_name,
            group
        ).result()

        logging.info(f"✅ Container '{container_group_name}' successfully provisioned and launched in Azure!")

    except Exception as e:
        logging.error(f"❌ Failed to launch ACI: {str(e)}")