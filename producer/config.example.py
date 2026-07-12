# Copy this file to config.py and fill in your own values.
# config.py is listed in .gitignore and must never be committed.
#
# In a production system these values would live in Azure Key Vault
# or environment variables rather than a local file.

EVENT_HUB_CONNECTION_STRING = "Endpoint=sb://<your-namespace>.servicebus.windows.net/;SharedAccessKeyName=<policy-name>;SharedAccessKey=<key>"

# The name of the Event Hub itself (not the namespace).
# The Databricks stream subscribes to "bike-events".
EVENT_HUB_NAME = "bike-events"
